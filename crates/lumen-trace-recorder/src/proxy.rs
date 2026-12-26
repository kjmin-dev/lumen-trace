//! `lumen-trace proxy`: a local HTTP/1.1 reverse proxy for LLM APIs and Streamable HTTP MCP servers that
//! records every call into a `.trace` archive while streaming responses through unchanged, and an
//! OTLP/HTTP receiver (`POST /v1/traces`) that records OpenTelemetry GenAI and MCP spans into the same run.
//!
//! An application opts in by pointing its SDK's base URL at a route, e.g.
//! `OPENAI_BASE_URL=http://127.0.0.1:8787/openai/v1`, its MCP client at an MCP route, and its trace
//! exporter at `/v1/traces`; nothing else changes. Request and response bytes are forwarded as they
//! arrive: each upstream read is handed to the client before it is parsed, so recording never delays a
//! token.
//!
//! Only request and response bodies are recorded. Headers (and so API keys and MCP session ids), query
//! strings (where Gemini accepts `key=`) and the upstream host never reach the archive, not even inside the
//! message of a failed call.

use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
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
use lumen_trace_format::{SpanLink, StepInput, StepKind};
use lumen_trace_proxy::{SseStreamTap, TokenUsage};
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::genai::{self, SpanStep};
use crate::live;
use crate::mcp::{McpSession, caller_span, lock};
use crate::otlp;
use crate::pricing::{PriceTable, PricingOptions};
use crate::recorder::{Prepared, RecorderHandle, now_ms};

/// What a route's upstream speaks, which decides how its calls are recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RouteKind {
    /// An LLM API: each request with a JSON object body is one step.
    Llm,
    /// An MCP server over Streamable HTTP: each JSON-RPC request is one step, as the stdio relay records.
    Mcp,
}

/// One upstream: requests under `/{name}/` go to `upstream` followed by the rest of the path and query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
    pub name: String,
    pub upstream: String,
    pub kind: RouteKind,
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
        if matches!(name, "v1") {
            return Err("route name `v1` is reserved for OTLP (`/v1/traces`)".to_owned());
        }
        Ok(Self {
            name: name.to_owned(),
            upstream: upstream.trim_end_matches('/').to_owned(),
            kind: RouteKind::Llm,
        })
    }

    /// Parses `name=url`, the form `--route` takes.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let (name, upstream) = spec
            .split_once('=')
            .ok_or_else(|| format!("route `{spec}` must look like name=https://host"))?;
        Self::new(name, upstream)
    }

    /// Parses `name=url` as an MCP route, the form `--mcp-route` takes: `url` is the server's MCP
    /// endpoint, e.g. `http://127.0.0.1:3000/mcp`, and steps name the server `mcp://{name}`.
    pub fn parse_mcp(spec: &str) -> Result<Self, String> {
        let mut route = Self::parse(spec)?;
        route.kind = RouteKind::Mcp;
        Ok(route)
    }

    /// The client for this route's upstream: one of `clients`, which [`Clients::new`] makes.
    pub(crate) fn client(&self, clients: &Clients) -> reqwest::Client {
        if self.is_loopback() {
            clients.direct.clone()
        } else {
            clients.default.clone()
        }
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
    /// Prices LLM calls; a call to a model it does not list costs `0`.
    pub prices: Arc<PriceTable>,
    /// How long a step from an OpenTelemetry span waits before it is written, so that the proxy's or an
    /// MCP relay's own record of the same call lands first and the span is recognized as a duplicate.
    pub otlp_grace: Duration,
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
            prices: Arc::new(PriceTable::builtin()),
            otlp_grace: Duration::from_secs(2),
            max_request_bytes: 64 << 20,
            max_recorded_response_bytes: 64 << 20,
            drain_timeout: Duration::from_secs(30),
        }
    }
}

pub(crate) type ProxyBody = BoxBody<Bytes, io::Error>;

pub(crate) struct ResolvedRoute {
    pub(crate) route: Route,
    client: reqwest::Client,
    /// Speaks HTTP/1.1 only, which WebSockets are opened with.
    pub(crate) live_client: reqwest::Client,
}

pub(crate) struct ProxyState {
    routes: Vec<ResolvedRoute>,
    max_request_bytes: usize,
    pub(crate) max_recorded_response_bytes: usize,
    pub(crate) recorder: RecorderHandle,
    pub(crate) prices: Prices,
    pub(crate) stop: Stop,
    otlp_grace: Duration,
    /// Streamable HTTP MCP sessions by route name and `Mcp-Session-Id`.
    mcp_sessions: Mutex<HashMap<(String, String), SharedSession>>,
    spans: Mutex<SpanMemory>,
    pub(crate) live_sessions: Mutex<JoinSet<()>>,
}

type SharedSession = Arc<Mutex<McpSession>>;

/// The price table, and the models a user has been told it lacks.
#[derive(Clone)]
pub(crate) struct Prices {
    pub(crate) table: Arc<PriceTable>,
    pub(crate) unpriced: Arc<Mutex<HashSet<String>>>,
}

/// How far the proxy has got in stopping.
#[derive(Clone)]
pub(crate) struct Stop {
    /// Turns true when the proxy starts to stop: calls in flight may finish, but streams that only wait for
    /// news end now.
    pub(crate) requested: watch::Receiver<bool>,
    /// Set once the proxy cuts off what is still open.
    cut_off: Arc<AtomicBool>,
}

impl Stop {
    /// How a response dropped unfinished ended: hyper drops it when the client goes away, the runtime when
    /// the proxy stops waiting.
    fn dropped(&self) -> Ending {
        if self.cut_off.load(Ordering::Acquire) {
            Ending::ProxyStopped
        } else {
            Ending::ClientDisconnected
        }
    }
}

/// Marks everything still open as cut off by the proxy when `serve` returns or is itself dropped.
struct CutOffOnDrop(Arc<AtomicBool>);

impl Drop for CutOffOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// How a response ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Ending {
    Complete,
    ClientDisconnected,
    /// The proxy stopped before the response was over.
    ProxyStopped,
    UpstreamError(String),
}

impl Ending {
    /// Notes in a recorded response what kept it from completing.
    pub(crate) fn note(self, response: &mut Map<String, Value>) {
        let (key, value) = match self {
            Self::Complete => return,
            Self::ClientDisconnected => ("client_disconnected", Value::Bool(true)),
            Self::ProxyStopped => ("proxy_stopped", Value::Bool(true)),
            Self::UpstreamError(message) => ("upstream_error", Value::from(message)),
        };
        response.insert(key.to_owned(), value);
    }
}

/// What the OTLP receiver remembers about spans it has seen.
#[derive(Default)]
struct SpanMemory {
    /// `trace_id/span_id` of every span seen, so an exporter's retry of a batch records nothing twice.
    seen: HashSet<String>,
    /// MCP spans kept, by span id: their method and whether the client side reported them.
    mcp_spans: HashMap<String, (String, bool)>,
    /// The same, by parent span id.
    mcp_children: HashMap<String, (String, bool)>,
}

impl SpanMemory {
    const LIMIT: usize = 200_000;

    /// Whether `span` should be recorded: not seen before, and not the other side's report of an MCP
    /// request already kept (a server span is the child of the client span whose request it handled).
    fn keep(&mut self, span: &otlp::Span) -> bool {
        if self.seen.len() >= Self::LIMIT {
            self.seen.clear();
            self.mcp_spans.clear();
            self.mcp_children.clear();
        }
        if !self
            .seen
            .insert(format!("{}/{}", span.trace_id, span.span_id))
        {
            return false;
        }
        let Some((method, from_client)) = genai::mcp_side(span) else {
            return true;
        };
        let counterpart = (method.to_owned(), !from_client);
        if self.mcp_spans.get(&span.parent_span_id) == Some(&counterpart)
            || self.mcp_children.get(&span.span_id) == Some(&counterpart)
        {
            return false;
        }
        let side = (method.to_owned(), from_client);
        self.mcp_spans.insert(span.span_id.clone(), side.clone());
        if !span.parent_span_id.is_empty() {
            self.mcp_children.insert(span.parent_span_id.clone(), side);
        }
        true
    }
}

/// HTTP clients for upstreams, with pooled connections.
pub(crate) struct Clients {
    /// For loopback upstreams, which must never be sent through an `HTTPS_PROXY` from the environment.
    direct: reqwest::Client,
    default: reqwest::Client,
}

impl Clients {
    pub(crate) fn new() -> io::Result<Self> {
        Self::build(reqwest::Client::builder)
    }

    fn http1_only() -> io::Result<Self> {
        Self::build(|| reqwest::Client::builder().http1_only())
    }

    fn build(new: impl Fn() -> reqwest::ClientBuilder) -> io::Result<Self> {
        let builder = || {
            new()
                .tcp_nodelay(true)
                // Redirects belong to the application, exactly as without the proxy.
                .redirect(reqwest::redirect::Policy::none())
        };
        Ok(Self {
            direct: builder().no_proxy().build().map_err(io::Error::other)?,
            default: builder().build().map_err(io::Error::other)?,
        })
    }
}

/// Of a request answered before it was read, how much is still read, and for how long.
const DRAIN_BYTES: usize = 1024 * 1024;
const DRAIN_TIME: Duration = Duration::from_secs(2);

/// A request's body. Dropped unread, because the request was refused by its head, it is read to its end (within
/// limits) all the same: closing a connection with unread bytes resets it, and the client may lose the answer
/// that says why.
pub(crate) struct RequestBody(Option<Incoming>);

impl Body for RequestBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        match self.0.as_mut() {
            Some(body) => Pin::new(body).poll_frame(cx),
            None => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.0.as_ref().is_none_or(Body::is_end_stream)
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.0
            .as_ref()
            .map_or_else(http_body::SizeHint::default, Body::size_hint)
    }
}

impl Drop for RequestBody {
    fn drop(&mut self) {
        if let Some(body) = self.0.take().filter(|body| !body.is_end_stream())
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(tokio::time::timeout(
                DRAIN_TIME,
                Limited::new(body, DRAIN_BYTES).collect(),
            ));
        }
    }
}

/// Answers HTTP/1.1 requests on `listener` with `handler` until `shutdown` resolves, then stops accepting
/// and waits up to `drain_timeout` for open connections to finish. A client that hangs up drops the
/// handler's future.
pub(crate) async fn serve_connections<F>(
    listener: TcpListener,
    shutdown: impl Future<Output = ()>,
    drain_timeout: Duration,
    handler: impl Fn(Request<RequestBody>) -> F + Clone + Send + 'static,
) where
    F: Future<Output = Response<ProxyBody>> + Send + 'static,
{
    // Every connection holds a receiver, so the sender also tells when the last one has ended. hyper-util's
    // `GracefulShutdown` does the same, but not for connections that may become WebSockets.
    let (stopping, stop) = watch::channel(false);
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
                let handler = handler.clone();
                let service = service_fn(move |request: Request<Incoming>| {
                    let response = handler(request.map(|body| RequestBody(Some(body))));
                    async move { Ok::<_, Infallible>(response.await) }
                });
                let connection = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .with_upgrades();
                let mut stop = stop.clone();
                tokio::spawn(async move {
                    tokio::pin!(connection);
                    tokio::select! {
                        _ = &mut connection => return,
                        _ = stop.wait_for(|stopping| *stopping) => {}
                    }
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                });
            }
            () = &mut shutdown => break,
        }
    }
    drop((listener, stop));
    let _ = stopping.send(true);
    let _ = tokio::time::timeout(drain_timeout, stopping.closed()).await;
}

/// Serves `listener` until `shutdown` resolves, then stops accepting, ends the streams MCP clients listen on
/// and waits up to the configured drain timeout for open connections to finish their calls. Every call is
/// recorded through `recorder` as it completes. Dropping the future stops waiting: calls still open are
/// recorded as they are when the runtime drops them.
pub async fn serve(
    listener: TcpListener,
    config: ProxyConfig,
    recorder: RecorderHandle,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let clients = Clients::new()?;
    let live_clients = Clients::http1_only()?;
    let (stopping, requested) = watch::channel(false);
    let stop = Stop {
        requested,
        cut_off: Arc::new(AtomicBool::new(false)),
    };
    let _cut_off = CutOffOnDrop(Arc::clone(&stop.cut_off));
    let state = Arc::new(ProxyState {
        routes: config
            .routes
            .into_iter()
            .map(|route| ResolvedRoute {
                client: route.client(&clients),
                live_client: route.client(&live_clients),
                route,
            })
            .collect(),
        max_request_bytes: config.max_request_bytes,
        max_recorded_response_bytes: config.max_recorded_response_bytes,
        recorder,
        prices: Prices {
            table: config.prices,
            unpriced: Arc::default(),
        },
        stop,
        otlp_grace: config.otlp_grace,
        mcp_sessions: Mutex::new(HashMap::new()),
        spans: Mutex::new(SpanMemory::default()),
        live_sessions: Mutex::new(JoinSet::new()),
    });

    let handler = {
        let state = Arc::clone(&state);
        move |request| handle(Arc::clone(&state), request)
    };
    let mut deadline = None;
    let shutdown = async {
        shutdown.await;
        deadline = Some(tokio::time::Instant::now() + config.drain_timeout);
        let _ = stopping.send(true);
    };
    serve_connections(listener, shutdown, config.drain_timeout, handler).await;
    // Connections that became WebSockets are not among those waited for so far.
    let mut live = std::mem::take(&mut *lock(&state.live_sessions));
    if let Some(deadline) = deadline {
        let ended = async { while live.join_next().await.is_some() {} };
        let _ = tokio::time::timeout_at(deadline, ended).await;
    }
    live.shutdown().await;
    // MCP sessions the client never ended: their pending requests go unanswered.
    let sessions: Vec<_> = lock(&state.mcp_sessions).drain().map(|(_, s)| s).collect();
    let ended_at = now_ms();
    for session in sessions {
        lock(&session).finish(ended_at);
    }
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

    /// The recorded MCP session `id` on `route`, started if the proxy has not seen it (it may have been
    /// restarted mid-session).
    fn mcp_session(&self, route: &Route, id: &str) -> Arc<Mutex<McpSession>> {
        Arc::clone(
            lock(&self.mcp_sessions)
                .entry((route.name.clone(), id.to_owned()))
                .or_insert_with(|| Arc::new(Mutex::new(self.new_mcp_session(route)))),
        )
    }

    fn new_mcp_session(&self, route: &Route) -> McpSession {
        McpSession::new(
            Some(route.name.clone()),
            route.name.clone(),
            self.recorder.clone(),
        )
    }

    /// Ends the recorded MCP session `id` on `route`, if there is one.
    fn end_mcp_session(&self, route: &Route, id: &str) {
        let session = lock(&self.mcp_sessions).remove(&(route.name.clone(), id.to_owned()));
        if let Some(session) = session {
            lock(&session).finish(now_ms());
        }
    }

    /// Queues the steps a batch of spans records.
    fn record_spans(&self, spans: &[otlp::Span]) {
        for span in spans {
            let kept = lock(&self.spans).keep(span);
            let step = genai::step_for(span, &self.prices.table).filter(|_| kept);
            if step.is_none() && !span.parent_span_id.is_empty() {
                self.recorder
                    .enclose(span.span_id.clone(), span.parent_span_id.clone());
            }
            if let Some(SpanStep { step, same_call }) = step {
                self.recorder
                    .record_unless_recorded(step, same_call, self.otlp_grace);
            }
        }
    }
}

/// A call being recorded: what the client asked, and when.
pub(crate) struct CallRecord {
    method: http::Method,
    path: String,
    /// The route the call took, recorded with its response so a fork can take it again.
    route: String,
    request: CallRequest,
    /// The span that made the call, if the agent passes its trace context on.
    caller: SpanLink,
    started_at_ms: i64,
    clock: Instant,
}

/// The JSON object a call sent.
pub(crate) enum CallRequest {
    Parsed(Value),
    /// The body as it arrived, parsed only when the call is recorded.
    Sent {
        body: Bytes,
        encoding: Option<String>,
        limit: usize,
    },
}

impl CallRequest {
    /// The object, `None` for JSON of another kind or no JSON at all, or why the body cannot be read.
    pub(crate) fn parse(self) -> Result<Option<Value>, String> {
        let parsed = match self {
            Self::Parsed(request) => return Ok(Some(request)),
            Self::Sent {
                body,
                encoding: None,
                ..
            } => serde_json::from_slice::<Value>(&body),
            Self::Sent {
                body,
                encoding,
                limit,
            } => serde_json::from_slice(&otlp::decode_content_encoding(
                encoding.as_deref(),
                &body,
                limit,
            )?),
        };
        Ok(parsed.ok().filter(Value::is_object))
    }
}

impl CallRecord {
    /// The record of a POST of `request` to `path` on `route` that starts now.
    pub(crate) fn start(route: &str, path: &str, request: Value) -> Self {
        Self {
            method: http::Method::POST,
            path: path.to_owned(),
            route: route.to_owned(),
            request: CallRequest::Parsed(request),
            caller: SpanLink::default(),
            started_at_ms: now_ms(),
            clock: Instant::now(),
        }
    }
}

/// A call waiting for its response to begin. A client that gives up first (an SDK's timeout, usually)
/// drops the handler with this in it, and the call is recorded with what is known of it.
struct PendingCall {
    call: Option<CallRecord>,
    recorder: RecorderHandle,
    prices: Prices,
    stop: Stop,
}

impl PendingCall {
    /// The response has begun: whoever observes it records the call.
    fn answered(mut self) -> Option<CallRecord> {
        self.call.take()
    }

    /// No response will come.
    fn failed(mut self, message: String) {
        self.record(
            Some(StatusCode::BAD_GATEWAY),
            Ending::UpstreamError(message),
        );
    }

    fn record(&mut self, status: Option<StatusCode>, ending: Ending) {
        if let Some(call) = self.call.take() {
            let duration = call.clock.elapsed();
            let prices = Arc::clone(&self.prices.table);
            self.recorder.record_prepared(move || {
                let mut response = status.map_or_else(Map::new, status_of);
                ending.note(&mut response);
                prepared(
                    call.into_step(response, None, TokenUsage::default(), duration, &prices),
                    None,
                )
            });
        }
    }
}

impl Drop for PendingCall {
    fn drop(&mut self) {
        let ending = self.stop.dropped();
        self.record(None, ending);
    }
}

/// Whether a body may be the JSON object a recorded call sends. Anything else (model listings, file
/// uploads) is relayed without being recorded.
fn may_be_recorded(headers: &HeaderMap, body: &[u8]) -> bool {
    !body.is_empty()
        && (headers.contains_key(header::CONTENT_ENCODING)
            || body.iter().find(|b| !b.is_ascii_whitespace()) == Some(&b'{'))
}

/// What a call came to, with a notice if it cannot be recorded, or is recorded without a price `unpriced`
/// has not mentioned yet.
pub(crate) fn prepared(
    recorded: Result<Option<PricedStep>, String>,
    unpriced: Option<&Mutex<HashSet<String>>>,
) -> Prepared {
    match recorded {
        Err(reason) => Prepared {
            step: None,
            notice: Some(reason),
        },
        Ok(None) => Prepared::default(),
        Ok(Some(PricedStep { step, priced })) => {
            let model = &step.model_or_server;
            let news = !priced
                && step.input_tokens + step.output_tokens > 0
                && unpriced.is_some_and(|told| lock(told).insert(model.clone()));
            let notice = news.then(|| {
                format!(
                    "no price for model `{model}`: its calls are recorded with cost 0 (add it with --prices)"
                )
            });
            Prepared {
                step: Some(step),
                notice,
            }
        }
    }
}

async fn handle(state: Arc<ProxyState>, request: Request<RequestBody>) -> Response<ProxyBody> {
    let started_at_ms = now_ms();
    let clock = Instant::now();
    let path = request.uri().path().to_owned();
    if path == "/" {
        return json_response(
            StatusCode::OK,
            &json!({
                "service": "lumen-trace proxy",
                "routes": state.route_listing(),
                "otlp_traces": "/v1/traces"
            }),
        );
    }
    if let Some(signal) = path.strip_prefix("/v1/") {
        return handle_otlp(&state, request, signal).await;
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

    if resolved.route.kind == RouteKind::Llm && live::is_websocket(request.headers()) {
        return live::handle(&state, resolved, rest, url, request).await;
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

    if resolved.route.kind == RouteKind::Mcp {
        return handle_mcp(&state, resolved, parts, body, url, started_at_ms).await;
    }

    let call = PendingCall {
        call: may_be_recorded(&parts.headers, &body).then(|| CallRecord {
            method: parts.method.clone(),
            path: rest.to_owned(),
            route: resolved.route.name.clone(),
            request: CallRequest::Sent {
                // Shares the bytes that are sent; nothing is copied.
                body: body.clone(),
                encoding: parts
                    .headers
                    .get(header::CONTENT_ENCODING)
                    .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned()),
                limit: state.max_request_bytes,
            },
            caller: parts
                .headers
                .get("traceparent")
                .and_then(|v| v.to_str().ok())
                .map_or_else(SpanLink::default, caller_span),
            // The call began when its head arrived, before its body was read.
            started_at_ms,
            clock,
        }),
        recorder: state.recorder.clone(),
        prices: state.prices.clone(),
        stop: state.stop.clone(),
    };

    let upstream = match send_upstream(resolved, &parts, url, body).await {
        Ok(response) => response,
        Err(message) => {
            call.failed(message.clone());
            return error_response(StatusCode::BAD_GATEWAY, &message);
        }
    };

    let status = upstream.status();
    let is_sse = is_event_stream(upstream.headers());
    let observer = call.answered().map(|call| {
        Box::new(LlmObserver {
            capture: Capture::new(call, is_sse, state.max_recorded_response_bytes),
            status,
            recorder: state.recorder.clone(),
            prices: state.prices.clone(),
        }) as Box<dyn FrameObserver>
    });
    relayed_response(upstream, observer, &state.stop, None)
}

/// Forwards a request upstream; the error is a message for the client and the archive.
async fn send_upstream(
    resolved: &ResolvedRoute,
    parts: &http::request::Parts,
    url: String,
    body: Bytes,
) -> Result<reqwest::Response, String> {
    resolved
        .client
        .request(parts.method.clone(), url)
        .headers(forwarded_headers(
            &parts.headers,
            REQUEST_HEADERS_NOT_FORWARDED,
        ))
        .body(body)
        .send()
        .await
        .map_err(|err| {
            format!(
                "upstream `{}` failed: {}",
                resolved.route.name,
                upstream_error(err)
            )
        })
}

/// The client's response: the upstream's status, headers and body, with `observer` seeing the body, which
/// ends early if `until` resolves.
pub(crate) fn relayed_response(
    upstream: reqwest::Response,
    observer: Option<Box<dyn FrameObserver>>,
    stop: &Stop,
    until: Option<Until>,
) -> Response<ProxyBody> {
    let mut response = Response::new(ProxyBody::default());
    *response.status_mut() = upstream.status();
    *response.headers_mut() = forwarded_headers(upstream.headers(), RESPONSE_HEADERS_NOT_FORWARDED);
    *response.body_mut() = RecordingBody {
        upstream: reqwest::Body::from(upstream),
        observer,
        unparsed: None,
        stop: stop.clone(),
        until,
    }
    .boxed();
    response
}

pub(crate) fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim_start().starts_with("text/event-stream"))
}

/// A Streamable HTTP MCP exchange: the client's POSTed messages are observed before they are forwarded,
/// and the server's, whether a JSON body or an SSE stream (on a POST or on the GET listening stream), as
/// they arrive. Requests an exchange fails to answer are recorded when it ends, except where the server may
/// still answer on another stream of the session. Sessions are told apart by `Mcp-Session-Id`; a server
/// without sessions has each exchange recorded on its own.
async fn handle_mcp(
    state: &ProxyState,
    resolved: &ResolvedRoute,
    parts: http::request::Parts,
    body: Bytes,
    url: String,
    started_at_ms: i64,
) -> Response<ProxyBody> {
    let route = &resolved.route;
    let session_id = parts
        .headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let (session, mut standalone) = match &session_id {
        Some(id) => (state.mcp_session(route, id), false),
        None => (Arc::new(Mutex::new(state.new_mcp_session(route))), true),
    };
    let sent = (parts.method == http::Method::POST && std::str::from_utf8(&body).is_ok())
        .then(|| body.clone());
    let mut exchange = McpExchange {
        session: Arc::clone(&session),
        sent,
        stop: state.stop.clone(),
    };
    if let Some(text) = exchange.sent_text() {
        lock(&session).observe(text, true, started_at_ms);
    }
    let is_delete = parts.method == http::Method::DELETE;
    let is_listening = parts.method == http::Method::GET;

    let upstream = match send_upstream(resolved, &parts, url, body).await {
        Ok(response) => response,
        Err(message) => {
            exchange.fail(Map::new(), Ending::UpstreamError(message.clone()));
            return error_response(StatusCode::BAD_GATEWAY, &message);
        }
    };
    let status = upstream.status();
    if status == StatusCode::NOT_FOUND {
        exchange.fail(status_of(status), Ending::Complete);
    }
    if let Some(id) = &session_id
        && ((is_delete && status.is_success()) || status == StatusCode::NOT_FOUND)
    {
        // The client ended the session, or the server no longer knows it.
        state.end_mcp_session(route, id);
    }
    if standalone
        && let Some(id) = upstream
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
    {
        // The server started a session (in answer to `initialize`): later exchanges carry its id.
        lock(&state.mcp_sessions).insert((route.name.clone(), id.to_owned()), Arc::clone(&session));
        standalone = false;
    }
    let is_events = is_event_stream(upstream.headers());
    let body = if is_events {
        McpBody::Events(Box::new(SseStreamTap::new(started_at_ms)))
    } else {
        McpBody::Buffered {
            bytes: Vec::new(),
            limit: state.max_recorded_response_bytes,
            truncated: false,
        }
    };
    let observer: Box<dyn FrameObserver> = Box::new(McpObserver {
        exchange,
        status,
        body,
        standalone,
    });
    // The stream a client listens on carries no answers and never ends by itself.
    let until = (is_listening && is_events).then(|| {
        let mut requested = state.stop.requested.clone();
        Box::pin(async move {
            let _ = requested.wait_for(|stop| *stop).await;
        }) as Until
    });
    relayed_response(upstream, Some(observer), &state.stop, until)
}

/// One HTTP exchange of an MCP session: the message the client POSTed, whose requests it has to answer.
/// Dropped before the server responds, it records them as given up by the client.
struct McpExchange {
    session: SharedSession,
    /// The message, UTF-8, until its requests are settled one way or the other.
    sent: Option<Bytes>,
    stop: Stop,
}

impl McpExchange {
    fn sent_text(&self) -> Option<&str> {
        std::str::from_utf8(self.sent.as_deref()?).ok()
    }

    /// Records the requests of this exchange that are still unanswered, with `response` and why it ended.
    fn fail(&mut self, mut response: Map<String, Value>, ending: Ending) {
        response.insert("unanswered".to_owned(), Value::Bool(true));
        ending.note(&mut response);
        if let Some(text) = self.sent_text() {
            lock(&self.session).fail_requests(text, &Value::Object(response), now_ms());
        }
        self.sent = None;
    }

    /// Leaves requests that are still unanswered to the session: another stream may answer them.
    fn settle(&mut self) {
        self.sent = None;
    }
}

impl Drop for McpExchange {
    fn drop(&mut self) {
        if self.sent.is_some() {
            let ending = self.stop.dropped();
            self.fail(Map::new(), ending);
        }
    }
}

fn status_of(status: StatusCode) -> Map<String, Value> {
    Map::from_iter([("status".to_owned(), Value::from(status.as_u16()))])
}

/// OTLP/HTTP: `/v1/traces` records spans; `/v1/logs` and `/v1/metrics` are accepted and ignored, so an
/// SDK configured with one `OTEL_EXPORTER_OTLP_ENDPOINT` for every signal does not log export errors.
async fn handle_otlp(
    state: &ProxyState,
    request: Request<RequestBody>,
    signal: &str,
) -> Response<ProxyBody> {
    let protobuf = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|v| {
            v.split(';')
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase()
        });
    let protobuf = match protobuf.as_deref() {
        Some("application/x-protobuf") => true,
        Some("application/json") => false,
        _ => {
            return otlp_error(
                false,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "OTLP/HTTP takes application/x-protobuf or application/json",
            );
        }
    };
    if !matches!(signal, "traces" | "logs" | "metrics") {
        return otlp_error(protobuf, StatusCode::NOT_FOUND, "no such OTLP signal");
    }
    if request.method() != http::Method::POST {
        return otlp_error(
            protobuf,
            StatusCode::METHOD_NOT_ALLOWED,
            "OTLP/HTTP exports are POSTed",
        );
    }
    let encoding = request
        .headers()
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let body = match Limited::new(request.into_body(), state.max_request_bytes)
        .collect()
        .await
    {
        Ok(collected) => collected.to_bytes(),
        Err(err) => {
            let status = if err.is::<LengthLimitError>() {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            };
            return otlp_error(
                protobuf,
                status,
                &format!("could not read the export: {err}"),
            );
        }
    };
    if signal != "traces" {
        return otlp_success(protobuf);
    }
    let spans = otlp::decode_content_encoding(encoding.as_deref(), &body, state.max_request_bytes)
        .and_then(|body| {
            if protobuf {
                otlp::decode_protobuf(&body)
            } else {
                otlp::decode_json(&body)
            }
        });
    match spans {
        Ok(spans) => {
            state.record_spans(&spans);
            otlp_success(protobuf)
        }
        Err(message) => otlp_error(protobuf, StatusCode::BAD_REQUEST, &message),
    }
}

/// An empty `ExportTraceServiceResponse`: full success.
pub(crate) fn otlp_success(protobuf: bool) -> Response<ProxyBody> {
    if protobuf {
        bytes_response(StatusCode::OK, "application/x-protobuf", Bytes::new())
    } else {
        json_response(StatusCode::OK, &json!({}))
    }
}

/// A `google.rpc.Status` body in the request's encoding.
fn otlp_error(protobuf: bool, status: StatusCode, message: &str) -> Response<ProxyBody> {
    // `INVALID_ARGUMENT`, `UNAVAILABLE` (retryable, for 5xx) or `UNKNOWN`.
    let code = match status.as_u16() {
        400..=499 => 3,
        500..=599 => 14,
        _ => 2,
    };
    if protobuf {
        bytes_response(
            status,
            "application/x-protobuf",
            Bytes::from(otlp::protobuf_error(code, message)),
        )
    } else {
        json_response(status, &json!({"code": code, "message": message}))
    }
}

/// Sees a response body as it is relayed: each frame after hyper has written it to the client, then
/// how the body ended.
pub(crate) trait FrameObserver: Send + Sync {
    fn frame(&mut self, bytes: &[u8], arrived_ms: i64);
    fn finish(self: Box<Self>, ending: Ending);
}

type Until = Pin<Box<dyn Future<Output = ()> + Send + Sync>>;

/// The client's response body. hyper's connection task polls the upstream body through it directly, so a
/// read goes from the upstream socket to the client socket without another task in between; the bytes are
/// observed on the following poll, after hyper has written them.
struct RecordingBody {
    upstream: reqwest::Body,
    observer: Option<Box<dyn FrameObserver>>,
    /// The last frame forwarded and its arrival time, observed on the next poll.
    unparsed: Option<(Bytes, i64)>,
    stop: Stop,
    until: Option<Until>,
}

impl RecordingBody {
    fn observe_pending(&mut self) {
        if let (Some(observer), Some((bytes, arrived_ms))) =
            (self.observer.as_mut(), self.unparsed.take())
        {
            observer.frame(&bytes, arrived_ms);
        }
    }

    /// Tells the observer once, when the body ends, fails or is dropped unfinished.
    fn finish(&mut self, ending: Ending) {
        self.observe_pending();
        if let Some(observer) = self.observer.take() {
            observer.finish(ending);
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
        this.observe_pending();
        if let Some(until) = this.until.as_mut()
            && until.as_mut().poll(cx).is_ready()
        {
            this.finish(Ending::Complete);
            return Poll::Ready(None);
        }
        match Pin::new(&mut this.upstream).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let (Some(_), Some(data)) = (this.observer.as_ref(), frame.data_ref()) {
                    this.unparsed = Some((data.clone(), now_ms()));
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                let message = upstream_error(err);
                this.finish(Ending::UpstreamError(message.clone()));
                // An error makes hyper abort the response, so the client sees a truncated body rather than
                // a complete-looking one.
                Poll::Ready(Some(Err(io::Error::other(message))))
            }
            Poll::Ready(None) => {
                this.finish(Ending::Complete);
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
    ///
    /// It also drops a body it has read to the end without asking for more, when the body says so itself:
    /// one with a `content-length`, or whose last HTTP/2 frame ends the stream.
    fn drop(&mut self) {
        let ending = if self.upstream.is_end_stream() {
            Ending::Complete
        } else {
            self.stop.dropped()
        };
        self.finish(ending);
    }
}

/// Records an LLM call when its response ends.
struct LlmObserver {
    capture: Capture,
    status: StatusCode,
    recorder: RecorderHandle,
    prices: Prices,
}

impl FrameObserver for LlmObserver {
    fn frame(&mut self, bytes: &[u8], arrived_ms: i64) {
        self.capture.push(bytes, arrived_ms);
    }

    fn finish(self: Box<Self>, ending: Ending) {
        let Self {
            capture,
            status,
            recorder,
            prices,
        } = *self;
        let duration = capture.call.clock.elapsed();
        recorder.record_prepared(move || {
            prepared(
                capture.finish(status, ending, duration, &prices.table),
                Some(&prices.unpriced),
            )
        });
    }
}

/// Feeds the server's side of a Streamable HTTP exchange to its MCP session.
struct McpObserver {
    exchange: McpExchange,
    status: StatusCode,
    body: McpBody,
    /// Whether the session is this exchange alone (a server without sessions), ending with it.
    standalone: bool,
}

enum McpBody {
    /// `text/event-stream`: each event's data is one message, observed as it is dispatched.
    Events(Box<SseStreamTap>),
    /// `application/json` (or nothing, for `202 Accepted`): observed whole at the end.
    Buffered {
        bytes: Vec<u8>,
        limit: usize,
        truncated: bool,
    },
}

impl FrameObserver for McpObserver {
    fn frame(&mut self, bytes: &[u8], arrived_ms: i64) {
        match &mut self.body {
            McpBody::Events(tap) => {
                let _ = tap.push_chunk(bytes, arrived_ms);
                let events = tap.take_events();
                if !events.is_empty() {
                    let mut session = lock(&self.exchange.session);
                    for event in events {
                        session.observe(&event.data, false, arrived_ms);
                    }
                }
            }
            McpBody::Buffered {
                bytes: kept,
                limit,
                truncated,
            } => {
                if *truncated || kept.len() + bytes.len() > *limit {
                    // Too large to record: note that rather than observe half of it.
                    *truncated = true;
                    *kept = Vec::new();
                } else {
                    kept.extend_from_slice(bytes);
                }
            }
        }
    }

    fn finish(mut self: Box<Self>, ending: Ending) {
        let ended_at = now_ms();
        match &self.body {
            McpBody::Events(_) if !self.standalone => self.exchange.settle(),
            McpBody::Events(_) => self.exchange.fail(Map::new(), ending),
            McpBody::Buffered {
                bytes, truncated, ..
            } => {
                let mut response = if self.status.is_success() {
                    Map::new()
                } else {
                    status_of(self.status)
                };
                if *truncated {
                    response.insert("body_truncated".to_owned(), Value::Bool(true));
                }
                if let Ok(text) = std::str::from_utf8(bytes) {
                    lock(&self.exchange.session).observe(text, false, ended_at);
                    // A gateway or web framework in front of the server answers in its own words.
                    if !self.status.is_success() && !text.trim().is_empty() {
                        response.insert("body_text".to_owned(), Value::from(text));
                    }
                }
                self.exchange.fail(response, ending);
            }
        }
        if self.standalone {
            lock(&self.exchange.session).finish(ended_at);
        }
    }
}

pub(crate) struct Capture {
    call: CallRecord,
    body: CapturedBody,
}

enum CapturedBody {
    Stream(Box<SseStreamTap>),
    Buffered {
        bytes: Vec<u8>,
        limit: usize,
        truncated: bool,
    },
}

impl Capture {
    /// Captures the response to `call`: an event stream, or a body of which up to `limit` bytes are kept.
    pub(crate) fn new(call: CallRecord, is_event_stream: bool, limit: usize) -> Self {
        let body = if is_event_stream {
            CapturedBody::Stream(Box::new(SseStreamTap::new(call.started_at_ms)))
        } else {
            CapturedBody::Buffered {
                bytes: Vec::new(),
                limit,
                truncated: false,
            }
        };
        Self { call, body }
    }

    pub(crate) fn push(&mut self, bytes: &[u8], now_ms: i64) {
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

    /// The step of the call that ended after `duration`, or `None` if it did not send a JSON object; an
    /// error says why its request cannot be read.
    pub(crate) fn finish(
        self,
        status: StatusCode,
        ending: Ending,
        duration: Duration,
        prices: &PriceTable,
    ) -> Result<Option<PricedStep>, String> {
        let mut response = status_of(status);
        let (ttft_ms, usage) = match self.body {
            CapturedBody::Stream(tap) => {
                let started_at_ms = self.call.started_at_ms;
                let done = (*tap).finish(now_ms());
                response.insert("text".to_owned(), Value::from(done.assembled_text));
                let events = done
                    .events
                    .into_iter()
                    .zip(done.event_times_ms)
                    .map(|(event, arrived_ms)| {
                        let mut entry = Map::new();
                        if let Some(name) = event.event {
                            entry.insert("event".to_owned(), Value::from(name));
                        }
                        let data = serde_json::from_str::<Value>(&event.data)
                            .unwrap_or(Value::String(event.data));
                        entry.insert("data".to_owned(), data);
                        entry.insert("ms".to_owned(), Value::from(arrived_ms - started_at_ms));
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
        ending.note(&mut response);
        self.call
            .into_step(response, ttft_ms, usage, duration, prices)
    }
}

/// A recorded call, and whether its cost is known.
pub(crate) struct PricedStep {
    pub(crate) step: StepInput,
    pub(crate) priced: bool,
}

impl CallRecord {
    fn into_step(
        self,
        mut response: Map<String, Value>,
        ttft_ms: Option<u32>,
        usage: TokenUsage,
        duration: Duration,
        prices: &PriceTable,
    ) -> Result<Option<PricedStep>, String> {
        let request = self.request.parse().map_err(|reason| {
            format!(
                "a call to {} was forwarded but not recorded: {reason}",
                self.path
            )
        })?;
        let Some(request) = request else {
            return Ok(None);
        };
        let model = model_of(&request, &self.path).unwrap_or_else(|| self.route.clone());
        response.insert("route".to_owned(), Value::from(self.route));
        let tokens = |count: Option<u64>| u32::try_from(count.unwrap_or(0)).unwrap_or(u32::MAX);
        // Priced at list price when the table knows the model, unless the provider reported the cost.
        let cost = prices.cost_microdollars(
            &model,
            &usage,
            PricingOptions::of_request(&request),
            self.started_at_ms,
        );
        let step = StepInput {
            step_index: 0,
            kind: kind_of(&self.path),
            name: format!("{} {}", self.method, self.path),
            model_or_server: model,
            started_at_ms: self.started_at_ms,
            duration_ms: u32::try_from(duration.as_millis()).unwrap_or(u32::MAX),
            ttft_ms,
            input_tokens: tokens(usage.input_tokens),
            output_tokens: tokens(usage.output_tokens),
            cost_microdollars: cost.unwrap_or(0),
            replayed_from_cassette: false,
            request_json: request,
            response_json: Value::Object(response),
            span: self.caller,
        };
        Ok(Some(PricedStep {
            step,
            priced: cost.is_some(),
        }))
    }
}

/// Embedding endpoints (`/v1/embeddings`, Gemini's `:embedContent`) record `embedding` steps.
pub(crate) fn kind_of(path: &str) -> StepKind {
    if path.ends_with("/embeddings")
        || path.ends_with(":embedContent")
        || path.ends_with(":batchEmbedContents")
    {
        StepKind::Embedding
    } else {
        StepKind::LlmCompletion
    }
}

/// The model a call names: the body's `model`, or Gemini's `/models/{model}:method` path segment.
pub(crate) fn model_of(request: &Value, path: &str) -> Option<String> {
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
pub(crate) const REQUEST_HEADERS_NOT_FORWARDED: &[&str] = &[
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

pub(crate) const RESPONSE_HEADERS_NOT_FORWARDED: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

pub(crate) fn forwarded_headers(headers: &HeaderMap, dropped: &[&str]) -> HeaderMap {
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

pub(crate) fn json_response(status: StatusCode, body: &Value) -> Response<ProxyBody> {
    bytes_response(status, "application/json", Bytes::from(body.to_string()))
}

pub(crate) fn bytes_response(
    status: StatusCode,
    content_type: &'static str,
    body: Bytes,
) -> Response<ProxyBody> {
    let mut response = Response::new(Full::new(body).map_err(|never| match never {}).boxed());
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static(content_type),
    );
    response
}

/// An error in the shape `OpenAI` and Anthropic SDKs read (`error.message`), so applications show it.
pub(crate) fn error_response(status: StatusCode, message: &str) -> Response<ProxyBody> {
    json_response(
        status,
        &json!({"error": {"type": "lumen_trace_proxy_error", "message": message}}),
    )
}

/// Why an upstream call failed. The URL reqwest's message ends with is left out: its query may hold an API
/// key (Gemini's `key=`), and the message goes to the client and the archive.
pub(crate) fn upstream_error(err: reqwest::Error) -> String {
    error_chain(&err.without_url())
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
