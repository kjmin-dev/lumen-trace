//! `lumen-trace proxy`: a local HTTP/1.1 reverse proxy for LLM APIs that records every JSON call into a
//! `.trace` archive while streaming responses through unchanged.
//!
//! An application opts in by pointing its SDK's base URL at a route, e.g.
//! `OPENAI_BASE_URL=http://127.0.0.1:8787/openai/v1`; nothing else changes. Request and response bytes are
//! forwarded as they arrive: each upstream read is handed to the client before the SSE tap parses it, so
//! recording never delays a token.
//!
//! Only request and response bodies are recorded. Headers (and so API keys), query strings (where Gemini
//! accepts `key=`) and the upstream host never reach the archive.

use std::convert::Infallible;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, Request, Response, StatusCode, header};
use http_body::{Body, Frame};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use hyper_util::server::graceful::GracefulShutdown;
use lumen_trace_format::{StepInput, StepKind};
use lumen_trace_proxy::{SseStreamTap, TokenUsage};
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;

use crate::recorder::{RecorderHandle, now_ms};

/// One upstream API: requests under `/{name}/` go to `upstream` followed by the rest of the path and query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
    pub name: String,
    pub upstream: String,
}

impl Route {
    pub fn new(name: &str, upstream: &str) -> Result<Self, String> {
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(format!(
                "route name `{name}` must be non-empty ASCII letters, digits, `-` or `_`"
            ));
        }
        let url = reqwest::Url::parse(upstream)
            .map_err(|err| format!("route `{name}`: `{upstream}` is not a URL: {err}"))?;
        if !matches!(url.scheme(), "http" | "https") || url.host_str().is_none() {
            return Err(format!(
                "route `{name}`: `{upstream}` must be an http:// or https:// URL"
            ));
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err(format!(
                "route `{name}`: `{upstream}` must not carry a query or fragment"
            ));
        }
        Ok(Self {
            name: name.to_owned(),
            upstream: upstream.trim_end_matches('/').to_owned(),
        })
    }

    /// Parses `name=url`, the form `--route` takes.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let (name, upstream) = spec
            .split_once('=')
            .ok_or_else(|| format!("route `{spec}` must look like name=https://host"))?;
        Self::new(name, upstream)
    }

    fn is_loopback(&self) -> bool {
        let Ok(url) = reqwest::Url::parse(&self.upstream) else {
            return false;
        };
        let host = url.host_str().unwrap_or_default();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback())
    }
}

/// The routes every proxy starts with; `--route` adds to them or replaces one by name.
pub fn default_routes() -> Vec<Route> {
    [
        ("openai", "https://api.openai.com"),
        ("anthropic", "https://api.anthropic.com"),
        ("openrouter", "https://openrouter.ai/api"),
        ("gemini", "https://generativelanguage.googleapis.com"),
    ]
    .into_iter()
    .map(|(name, upstream)| Route::new(name, upstream).expect("built-in routes are valid"))
    .collect()
}

/// Adds `route` to `routes`, replacing a route of the same name.
pub fn upsert_route(routes: &mut Vec<Route>, route: Route) {
    match routes.iter_mut().find(|r| r.name == route.name) {
        Some(existing) => *existing = route,
        None => routes.push(route),
    }
}

#[derive(Debug, Clone)]
pub struct ProxyConfig {
    pub routes: Vec<Route>,
    /// Largest request body accepted; larger ones get `413` and never reach the upstream.
    pub max_request_bytes: usize,
    /// Largest non-streamed response body kept for the archive. Bigger bodies are still forwarded whole;
    /// the step records the status and that the body was too large.
    pub max_recorded_response_bytes: usize,
    /// How long shutdown waits for in-flight calls (such as a long completion stream) to finish.
    pub drain_timeout: Duration,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        Self {
            routes: default_routes(),
            max_request_bytes: 64 << 20,
            max_recorded_response_bytes: 64 << 20,
            drain_timeout: Duration::from_secs(30),
        }
    }
}

type ProxyBody = BoxBody<Bytes, io::Error>;

struct ResolvedRoute {
    route: Route,
    client: reqwest::Client,
}

struct ProxyState {
    routes: Vec<ResolvedRoute>,
    max_request_bytes: usize,
    max_recorded_response_bytes: usize,
    recorder: RecorderHandle,
}

/// Serves `listener` until `shutdown` resolves, then stops accepting and waits up to the configured drain
/// timeout for open connections to finish their calls. Every call is recorded through `recorder` as it
/// completes.
pub async fn serve(
    listener: TcpListener,
    config: ProxyConfig,
    recorder: RecorderHandle,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let client = |direct: bool| {
        let builder = reqwest::Client::builder()
            .tcp_nodelay(true)
            // Redirects belong to the application, exactly as without the proxy.
            .redirect(reqwest::redirect::Policy::none());
        // A loopback upstream must never be sent through an `HTTPS_PROXY` from the environment.
        let builder = if direct { builder.no_proxy() } else { builder };
        builder.build().map_err(io::Error::other)
    };
    let (direct, default) = (client(true)?, client(false)?);
    let state = Arc::new(ProxyState {
        routes: config
            .routes
            .into_iter()
            .map(|route| ResolvedRoute {
                client: if route.is_loopback() {
                    direct.clone()
                } else {
                    default.clone()
                },
                route,
            })
            .collect(),
        max_request_bytes: config.max_request_bytes,
        max_recorded_response_bytes: config.max_recorded_response_bytes,
        recorder,
    });

    let graceful = GracefulShutdown::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let Ok((stream, _)) = accepted else {
                    // Out of file descriptors and the like: back off instead of spinning.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                // Tokens are small writes; Nagle's algorithm would hold them back for the ACK of the last.
                let _ = stream.set_nodelay(true);
                let state = Arc::clone(&state);
                let service = service_fn(move |request| {
                    let state = Arc::clone(&state);
                    async move { Ok::<_, Infallible>(handle(state, request).await) }
                });
                let connection = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service);
                let connection = graceful.watch(connection);
                tokio::spawn(async move {
                    let _ = connection.await;
                });
            }
            () = &mut shutdown => break,
        }
    }
    drop(listener);
    let _ = tokio::time::timeout(config.drain_timeout, graceful.shutdown()).await;
    Ok(())
}

impl ProxyState {
    /// The route for `path` and the path to request upstream.
    fn route_for<'p>(&self, path: &'p str) -> Option<(&ResolvedRoute, &'p str)> {
        let trimmed = path.strip_prefix('/')?;
        let (name, rest) = trimmed
            .find('/')
            .map_or((trimmed, ""), |at| (&trimmed[..at], &trimmed[at..]));
        self.routes
            .iter()
            .find(|r| r.route.name == name)
            .map(|r| (r, rest))
    }

    fn route_listing(&self) -> Value {
        Value::Object(
            self.routes
                .iter()
                .map(|r| (r.route.name.clone(), Value::from(r.route.upstream.clone())))
                .collect(),
        )
    }
}

/// A call being recorded: what the client asked, and when.
struct CallRecord {
    name: String,
    model: String,
    request: Value,
    started_at_ms: i64,
    clock: Instant,
}

async fn handle(state: Arc<ProxyState>, request: Request<Incoming>) -> Response<ProxyBody> {
    let started_at_ms = now_ms();
    let clock = Instant::now();
    let path = request.uri().path().to_owned();
    if path == "/" {
        return json_response(
            StatusCode::OK,
            &json!({"service": "lumen-trace proxy", "routes": state.route_listing()}),
        );
    }
    let Some((resolved, rest)) = state.route_for(&path) else {
        return error_response(
            StatusCode::NOT_FOUND,
            &format!(
                "no route for `{path}`: prefix the API path with one of {}",
                state.route_listing()
            ),
        );
    };
    let mut url = format!("{}{rest}", resolved.route.upstream);
    if let Some(query) = request.uri().query() {
        url.push('?');
        url.push_str(query);
    }

    let (parts, body) = request.into_parts();
    let body = match Limited::new(body, state.max_request_bytes).collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(err) if err.is::<LengthLimitError>() => {
            return error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                &format!(
                    "request body exceeds {} bytes (lumen-trace proxy limit)",
                    state.max_request_bytes
                ),
            );
        }
        Err(err) => {
            return error_response(
                StatusCode::BAD_REQUEST,
                &format!("could not read the request body: {err}"),
            );
        }
    };

    // Calls with a JSON object body are recorded; anything else (model listings, file uploads) is relayed.
    let call = serde_json::from_slice::<Value>(&body)
        .ok()
        .filter(Value::is_object)
        .map(|request_json| CallRecord {
            name: format!("{} {rest}", parts.method),
            model: model_of(&request_json, rest).unwrap_or_else(|| resolved.route.name.clone()),
            request: request_json,
            started_at_ms,
            clock,
        });

    let upstream = resolved
        .client
        .request(parts.method, url)
        .headers(forwarded_headers(
            &parts.headers,
            REQUEST_HEADERS_NOT_FORWARDED,
        ))
        .body(body)
        .send()
        .await;
    let upstream = match upstream {
        Ok(response) => response,
        Err(err) => {
            let message = format!(
                "upstream `{}` failed: {}",
                resolved.route.name,
                error_chain(&err)
            );
            if let Some(call) = call {
                let mut response = Map::new();
                response.insert("status".to_owned(), Value::from(502));
                response.insert("upstream_error".to_owned(), Value::from(message.clone()));
                state
                    .recorder
                    .record(call.into_step(response, None, TokenUsage::default()));
            }
            return error_response(StatusCode::BAD_GATEWAY, &message);
        }
    };

    let status = upstream.status();
    let is_sse = upstream
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim_start().starts_with("text/event-stream"));
    let mut response = Response::new(ProxyBody::default());
    *response.status_mut() = status;
    *response.headers_mut() = forwarded_headers(upstream.headers(), RESPONSE_HEADERS_NOT_FORWARDED);

    let recording = call.map(|call| Recording {
        capture: Capture {
            body: if is_sse {
                CapturedBody::Stream(SseStreamTap::new(call.started_at_ms))
            } else {
                CapturedBody::Buffered {
                    bytes: Vec::new(),
                    limit: state.max_recorded_response_bytes,
                    truncated: false,
                }
            },
            call,
        },
        status,
        recorder: state.recorder.clone(),
        unparsed: None,
    });
    *response.body_mut() = RecordingBody {
        upstream: reqwest::Body::from(upstream),
        recording,
    }
    .boxed();
    response
}

/// The client's response body. hyper's connection task polls the upstream body through it directly, so a
/// read goes from the upstream socket to the client socket without another task in between; the bytes are
/// parsed for the archive on the following poll, after hyper has written them.
struct RecordingBody {
    upstream: reqwest::Body,
    recording: Option<Recording>,
}

struct Recording {
    capture: Capture,
    status: StatusCode,
    recorder: RecorderHandle,
    /// The last frame forwarded and its arrival time, parsed on the next poll.
    unparsed: Option<(Bytes, i64)>,
}

impl Recording {
    fn parse_pending(&mut self) {
        if let Some((bytes, arrived_ms)) = self.unparsed.take() {
            self.capture.push(&bytes, arrived_ms);
        }
    }
}

impl RecordingBody {
    /// Records the call once, when the body ends, fails or is dropped unfinished.
    fn finish(&mut self, client_disconnected: bool, upstream_error: Option<String>) {
        if let Some(mut recording) = self.recording.take() {
            recording.parse_pending();
            recording.recorder.record(recording.capture.finish(
                recording.status,
                client_disconnected,
                upstream_error,
            ));
        }
    }
}

impl Body for RecordingBody {
    type Data = Bytes;
    type Error = io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        let this = self.get_mut();
        if let Some(recording) = this.recording.as_mut() {
            recording.parse_pending();
        }
        match Pin::new(&mut this.upstream).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let (Some(recording), Some(data)) = (this.recording.as_mut(), frame.data_ref()) {
                    recording.unparsed = Some((data.clone(), now_ms()));
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                let message = error_chain(&err);
                this.finish(false, Some(message.clone()));
                // An error makes hyper abort the response, so the client sees a truncated body rather than
                // a complete-looking one.
                Poll::Ready(Some(Err(io::Error::other(message))))
            }
            Poll::Ready(None) => {
                this.finish(false, None);
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.upstream.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.upstream.size_hint()
    }
}

impl Drop for RecordingBody {
    /// hyper drops the body when the client goes away mid-response. Dropping the upstream body with it
    /// closes that connection, which is what stops a provider generating (and billing) the rest, exactly
    /// as if the client had been connected to the provider directly.
    fn drop(&mut self) {
        self.finish(true, None);
    }
}

struct Capture {
    call: CallRecord,
    body: CapturedBody,
}

enum CapturedBody {
    Stream(SseStreamTap),
    Buffered {
        bytes: Vec<u8>,
        limit: usize,
        truncated: bool,
    },
}

impl Capture {
    fn push(&mut self, bytes: &[u8], now_ms: i64) {
        match &mut self.body {
            // Invalid UTF-8 is decoded with replacements and still recorded.
            CapturedBody::Stream(tap) => {
                let _ = tap.push_chunk(bytes, now_ms);
            }
            CapturedBody::Buffered {
                bytes: kept,
                limit,
                truncated,
            } => {
                if kept.len() + bytes.len() <= *limit {
                    kept.extend_from_slice(bytes);
                } else {
                    *truncated = true;
                }
            }
        }
    }

    fn finish(
        self,
        status: StatusCode,
        client_disconnected: bool,
        upstream_error: Option<String>,
    ) -> StepInput {
        let mut response = Map::new();
        response.insert("status".to_owned(), Value::from(status.as_u16()));
        let (ttft_ms, usage) = match self.body {
            CapturedBody::Stream(tap) => {
                let done = tap.finish(now_ms());
                response.insert("text".to_owned(), Value::from(done.assembled_text));
                let events = done
                    .events
                    .into_iter()
                    .map(|event| {
                        let mut entry = Map::new();
                        if let Some(name) = event.event {
                            entry.insert("event".to_owned(), Value::from(name));
                        }
                        let data = serde_json::from_str::<Value>(&event.data)
                            .unwrap_or(Value::String(event.data));
                        entry.insert("data".to_owned(), data);
                        Value::Object(entry)
                    })
                    .collect();
                response.insert("events".to_owned(), Value::Array(events));
                (done.ttft_ms, done.usage)
            }
            CapturedBody::Buffered {
                bytes,
                truncated: false,
                ..
            } => {
                if let Ok(body) = serde_json::from_slice::<Value>(&bytes) {
                    let usage = TokenUsage::from_json(&body);
                    response.insert("body".to_owned(), body);
                    (None, usage)
                } else {
                    response.insert(
                        "body_text".to_owned(),
                        Value::from(String::from_utf8_lossy(&bytes).into_owned()),
                    );
                    (None, TokenUsage::default())
                }
            }
            CapturedBody::Buffered {
                truncated: true, ..
            } => {
                response.insert("body_truncated".to_owned(), Value::Bool(true));
                (None, TokenUsage::default())
            }
        };
        if client_disconnected {
            response.insert("client_disconnected".to_owned(), Value::Bool(true));
        }
        if let Some(message) = upstream_error {
            response.insert("upstream_error".to_owned(), Value::from(message));
        }
        self.call.into_step(response, ttft_ms, usage)
    }
}

impl CallRecord {
    fn into_step(
        self,
        response: Map<String, Value>,
        ttft_ms: Option<u32>,
        usage: TokenUsage,
    ) -> StepInput {
        let tokens = |count: Option<u64>| u32::try_from(count.unwrap_or(0)).unwrap_or(u32::MAX);
        StepInput {
            step_index: 0,
            kind: StepKind::LlmCompletion,
            name: self.name,
            model_or_server: self.model,
            started_at_ms: self.started_at_ms,
            duration_ms: u32::try_from(self.clock.elapsed().as_millis()).unwrap_or(u32::MAX),
            ttft_ms,
            input_tokens: tokens(usage.input_tokens),
            output_tokens: tokens(usage.output_tokens),
            // Prices change and differ by account; the archive keeps token counts, not guesses.
            cost_microdollars: 0,
            replayed_from_cassette: false,
            request_json: self.request,
            response_json: Value::Object(response),
        }
    }
}

/// The model a call names: the body's `model`, or Gemini's `/models/{model}:method` path segment.
fn model_of(request: &Value, path: &str) -> Option<String> {
    request
        .get("model")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| {
            let (_, rest) = path.split_once("/models/")?;
            let model = rest.split([':', '/']).next()?;
            (!model.is_empty()).then(|| model.to_owned())
        })
}

/// Hop-by-hop headers (RFC 9110 §7.6.1) and those the proxy rewrites. `accept-encoding` is dropped so
/// upstreams answer uncompressed: the proxy must read the body to record it, and loopback needs no gzip.
const REQUEST_HEADERS_NOT_FORWARDED: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "host",
    "content-length",
    "accept-encoding",
];

const RESPONSE_HEADERS_NOT_FORWARDED: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

fn forwarded_headers(headers: &HeaderMap, dropped: &[&str]) -> HeaderMap {
    // Headers a `Connection` header names are hop-by-hop too.
    let named_by_connection: Vec<HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|name| HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();
    let mut forwarded = HeaderMap::with_capacity(headers.len());
    for (name, value) in headers {
        if !dropped.contains(&name.as_str()) && !named_by_connection.contains(name) {
            forwarded.append(name.clone(), value.clone());
        }
    }
    forwarded
}

fn json_response(status: StatusCode, body: &Value) -> Response<ProxyBody> {
    let mut response = Response::new(
        Full::new(Bytes::from(body.to_string()))
            .map_err(|never| match never {})
            .boxed(),
    );
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    response
}

/// An error in the shape `OpenAI` and Anthropic SDKs read (`error.message`), so applications show it.
fn error_response(status: StatusCode, message: &str) -> Response<ProxyBody> {
    json_response(
        status,
        &json!({"error": {"type": "lumen_trace_proxy_error", "message": message}}),
    )
}

/// `err` and its sources, since reqwest's top-level messages ("error sending request") omit the cause.
fn error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut message = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        message.push_str(": ");
        message.push_str(&cause.to_string());
        source = cause.source();
    }
    message
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_split_the_prefix_from_the_upstream_path() {
        let state_routes = default_routes();
        assert_eq!(state_routes.len(), 4);
        let route = Route::parse("local=http://127.0.0.1:9/base/").expect("route");
        assert_eq!(route.upstream, "http://127.0.0.1:9/base");
        assert!(route.is_loopback());
        assert!(!default_routes()[0].is_loopback());
        for bad in [
            "nourl",
            "x=ftp://host",
            "x=https://host/?q=1",
            "bad name=https://h",
            "=https://h",
        ] {
            assert!(Route::parse(bad).is_err(), "{bad}");
        }
        let mut routes = default_routes();
        upsert_route(&mut routes, route.clone());
        upsert_route(
            &mut routes,
            Route::parse("openai=http://localhost:1").expect("override"),
        );
        assert_eq!(routes.len(), 5);
        assert_eq!(routes[0].upstream, "http://localhost:1");
    }

    #[test]
    fn model_comes_from_the_body_or_a_gemini_path() {
        assert_eq!(
            model_of(&json!({"model": "gpt-5.4"}), "/v1/chat/completions").as_deref(),
            Some("gpt-5.4")
        );
        assert_eq!(
            model_of(
                &json!({"contents": []}),
                "/v1beta/models/gemini-2.5-flash:streamGenerateContent"
            )
            .as_deref(),
            Some("gemini-2.5-flash")
        );
        assert_eq!(model_of(&json!({}), "/v1/embeddings"), None);
    }

    #[test]
    fn hop_by_hop_and_connection_named_headers_are_not_forwarded() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer sk-test".parse().expect("v"));
        headers.insert("connection", "keep-alive, x-trace-hop".parse().expect("v"));
        headers.insert("x-trace-hop", "1".parse().expect("v"));
        headers.insert("accept-encoding", "gzip".parse().expect("v"));
        headers.insert("host", "127.0.0.1:8787".parse().expect("v"));
        let forwarded = forwarded_headers(&headers, REQUEST_HEADERS_NOT_FORWARDED);
        assert_eq!(
            forwarded.keys().map(HeaderName::as_str).collect::<Vec<_>>(),
            ["authorization"]
        );
    }
}
