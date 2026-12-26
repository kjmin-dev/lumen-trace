//! Model APIs over WebSocket through the proxy: the connection is relayed byte for byte, and each answer in it
//! is recorded as a step of its own.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use http::{HeaderMap, HeaderValue, StatusCode, header};
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use lumen_trace_format::{SpanLink, StepInput, StepKind};
use lumen_trace_proxy::{LiveTap, LiveTurn, TurnEnding, WebSocketReader};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

use crate::mcp::{caller_span, lock};
use crate::pricing::PricingOptions;
use crate::proxy::{
    Ending, PricedStep, Prices, ProxyBody, ProxyState, REQUEST_HEADERS_NOT_FORWARDED,
    RESPONSE_HEADERS_NOT_FORWARDED, RequestBody, ResolvedRoute, Stop, error_response,
    forwarded_headers, prepared, relayed_response, upstream_error,
};
use crate::recorder::{RecorderHandle, now_ms};

/// How long the other side may take to finish once one has closed the connection.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) fn is_websocket(headers: &HeaderMap) -> bool {
    headers
        .get(header::UPGRADE)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"websocket"))
}

/// Opens the same WebSocket upstream and connects the two.
pub(crate) async fn handle(
    state: &Arc<ProxyState>,
    resolved: &ResolvedRoute,
    path: &str,
    url: String,
    mut request: Request<RequestBody>,
) -> Response<ProxyBody> {
    let client = hyper::upgrade::on(&mut request);
    let mut headers = forwarded_headers(request.headers(), REQUEST_HEADERS_NOT_FORWARDED);
    // Without extensions messages are not compressed, and the recorder can read them.
    headers.remove(header::SEC_WEBSOCKET_EXTENSIONS);
    switch_to_websocket(&mut headers);
    let answer = resolved.live_client.get(url).headers(headers).send().await;
    let upstream = match answer {
        Ok(answer) if answer.status() == StatusCode::SWITCHING_PROTOCOLS => answer,
        Ok(refusal) => return relayed_response(refusal, None, &state.stop, None),
        Err(err) => {
            let name = &resolved.route.name;
            let message = format!("upstream `{name}` failed: {}", upstream_error(err));
            return error_response(StatusCode::BAD_GATEWAY, &message);
        }
    };
    let mut response = Response::new(ProxyBody::default());
    *response.status_mut() = StatusCode::SWITCHING_PROTOCOLS;
    *response.headers_mut() = forwarded_headers(upstream.headers(), RESPONSE_HEADERS_NOT_FORWARDED);
    switch_to_websocket(response.headers_mut());

    let limit = state.max_recorded_response_bytes;
    let session = Session(Arc::new(Mutex::new(Recording {
        tap: LiveTap::new(limit),
        client: WebSocketReader::new(limit),
        server: WebSocketReader::new(limit),
        name: format!("WS {path}"),
        route: resolved.route.name.clone(),
        caller: request
            .headers()
            .get("traceparent")
            .and_then(|v| v.to_str().ok())
            .map_or_else(SpanLink::default, caller_span),
        recorder: state.recorder.clone(),
        prices: state.prices.clone(),
        told_lost: false,
    })));
    let stop = state.stop.clone();
    let mut sessions = lock(&state.live_sessions);
    while sessions.try_join_next().is_some() {}
    sessions.spawn(async move {
        // Both sides switch once the client has the response.
        if let (Ok(client), Ok(upstream)) = tokio::join!(client, upstream.upgrade()) {
            relay(TokioIo::new(client), upstream, session, stop).await;
        }
    });
    drop(sessions);
    response
}

fn switch_to_websocket(headers: &mut HeaderMap) {
    headers.insert(header::CONNECTION, HeaderValue::from_static("Upgrade"));
    headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
}

async fn relay(
    client: impl AsyncRead + AsyncWrite,
    upstream: impl AsyncRead + AsyncWrite,
    session: Session,
    stop: Stop,
) {
    let (from_client, to_client) = tokio::io::split(client);
    let (from_upstream, to_upstream) = tokio::io::split(upstream);
    let up = pump(from_client, to_upstream, |bytes| {
        lock(&session.0).client_bytes(bytes);
    });
    let down = pump(from_upstream, to_client, |bytes| {
        lock(&session.0).server_bytes(bytes);
    });
    tokio::pin!(up, down);
    tokio::select! {
        () = &mut up => {
            session.finish(Ending::ClientDisconnected);
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, down).await;
        }
        () = &mut down => {
            session.finish(Ending::UpstreamError("the provider closed the connection".to_owned()));
            let _ = tokio::time::timeout(CLOSE_TIMEOUT, up).await;
        }
        () = idle_after_stop(&session, stop) => session.finish(Ending::ProxyStopped),
    }
}

/// Passes bytes on as they come, and shows them to `observe` only then.
async fn pump(from: impl AsyncRead, to: impl AsyncWrite, observe: impl Fn(&[u8])) {
    tokio::pin!(from, to);
    let mut buffer = vec![0; 16 * 1024];
    while let Ok(read @ 1..) = from.read(&mut buffer).await {
        if to.write_all(&buffer[..read]).await.is_err() || to.flush().await.is_err() {
            return;
        }
        observe(&buffer[..read]);
    }
    let _ = to.shutdown().await;
}

/// Resolves when the proxy is stopping and no answer is under way: a session has no end of its own to wait for.
async fn idle_after_stop(session: &Session, mut stop: Stop) {
    if stop.requested.wait_for(|stopping| *stopping).await.is_err() {
        return;
    }
    while lock(&session.0).tap.is_answering() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A live session's recording. Dropped with an answer under way, it records that the proxy stopped.
struct Session(Arc<Mutex<Recording>>);

impl Session {
    fn finish(&self, ending: Ending) {
        lock(&self.0).finish(ending);
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.finish(Ending::ProxyStopped);
    }
}

struct Recording {
    tap: LiveTap,
    client: WebSocketReader,
    server: WebSocketReader,
    name: String,
    route: String,
    caller: SpanLink,
    recorder: RecorderHandle,
    prices: Prices,
    told_lost: bool,
}

impl Recording {
    fn client_bytes(&mut self, bytes: &[u8]) {
        let (tap, now) = (&mut self.tap, now_ms());
        self.client
            .push(bytes, |message| tap.client_message(message, now));
        self.tell_if_lost();
    }

    fn server_bytes(&mut self, bytes: &[u8]) {
        let (tap, now) = (&mut self.tap, now_ms());
        let mut turns = Vec::new();
        self.server.push(bytes, |message| {
            turns.extend(tap.server_message(message, now));
        });
        for turn in turns {
            self.record(turn, Ending::Complete);
        }
        self.tell_if_lost();
    }

    fn tell_if_lost(&mut self) {
        if !self.told_lost && (self.client.is_lost() || self.server.is_lost()) {
            self.told_lost = true;
            self.recorder.notice(format!(
                "a live session on {} is relayed but no longer recorded: it uses a WebSocket extension",
                self.name
            ));
        }
    }

    /// Records the answer under way, if there is one, as cut short by `ending`.
    fn finish(&mut self, ending: Ending) {
        if let Some(turn) = self.tap.finish(now_ms()) {
            self.record(turn, ending);
        }
    }

    /// Records a turn; `cut_short` says what ended the connection, for a turn that did not end itself.
    fn record(&self, turn: LiveTurn, cut_short: Ending) {
        let (name, route, caller) = (self.name.clone(), self.route.clone(), self.caller.clone());
        let prices = self.prices.clone();
        self.recorder.record_prepared(move || {
            let step = step_of(turn, cut_short, name, route, caller, &prices);
            prepared(Ok(Some(step)), Some(&prices.unpriced))
        });
    }
}

fn step_of(
    turn: LiveTurn,
    cut_short: Ending,
    name: String,
    route: String,
    caller: SpanLink,
    prices: &Prices,
) -> PricedStep {
    let started = turn.started_at_ms;
    let model = turn.model.unwrap_or_else(|| route.clone());
    let request = json!({"model": model, "events": turn.sent});
    let mut response = Map::new();
    response.insert("status".to_owned(), Value::from(101));
    response.insert("route".to_owned(), Value::from(route));
    response.insert("text".to_owned(), Value::from(turn.text));
    let events = turn.received.into_iter();
    let events = events.map(|(data, at)| json!({"data": data, "ms": at - started}));
    response.insert("events".to_owned(), events.collect());
    if turn.truncated {
        response.insert("body_truncated".to_owned(), Value::Bool(true));
    }
    match turn.ending {
        TurnEnding::Complete => {}
        TurnEnding::Failed(error) => {
            response.insert("error".to_owned(), error);
        }
        TurnEnding::Cancelled => {
            response.insert("cancelled".to_owned(), Value::Bool(true));
        }
        TurnEnding::Open => cut_short.note(&mut response),
    }
    let tokens = |count: Option<u64>| u32::try_from(count.unwrap_or(0)).unwrap_or(u32::MAX);
    let options = PricingOptions::of_request(&request);
    let cost = prices
        .table
        .cost_microdollars(&model, &turn.usage, options, started);
    PricedStep {
        priced: cost.is_some(),
        step: StepInput {
            step_index: 0,
            kind: StepKind::LlmCompletion,
            name,
            model_or_server: model,
            started_at_ms: started,
            duration_ms: u32::try_from(turn.finished_at_ms - started).unwrap_or(0),
            ttft_ms: turn.ttft_ms,
            input_tokens: tokens(turn.usage.input_tokens),
            output_tokens: tokens(turn.usage.output_tokens),
            cost_microdollars: cost.unwrap_or(0),
            replayed_from_cassette: false,
            request_json: request,
            response_json: Value::Object(response),
            span: caller,
        },
    }
}
