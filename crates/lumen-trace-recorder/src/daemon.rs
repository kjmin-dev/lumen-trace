//! `lumen-trace serve`: the local daemon behind the Flight Deck console. It serves one `.trace` archive as
//! JSON and runs live forks: the console sends step `N`'s edited request, the daemon makes that call to the
//! provider, and the fork (steps `0..N` from the cassette plus the live step `N`) is written in one
//! transaction.
//!
//! A fork spends money with the user's API key, so:
//!
//! - every `/api/` request needs the bearer token made when the daemon starts, which a web page or another
//!   local user does not have;
//! - API keys are read from the environment and go only to the route's upstream: never to the console, the
//!   archive or a log;
//! - the archive names the API path of a call, and an archive may come from someone else, so a call can only
//!   go to the origin and base path of a configured route.
//!
//! | Request | Answer |
//! | --- | --- |
//! | `GET /api/status` | the archive's name and the routes a fork can call |
//! | `GET /api/runs` | every run and its steps, naming their payloads by digest |
//! | `GET /api/payloads/{sha256}` | one payload |
//! | `POST /api/forks` ([`ForkRequest`]) | `201` with the new run |

use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::{BodyExt, LengthLimitError, Limited};
use lumen_trace_format::{
    Redactor, RunOutline, StepInput, StepKind, StoredStep, TraceArchive, TraceFormatError,
};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use crate::mcp::lock;
use crate::pricing::PriceTable;
use crate::proxy::{
    CallRecord, Capture, Clients, Ending, ProxyBody, RequestBody, Route, bytes_response,
    default_routes, is_event_stream, json_response, serve_connections, upstream_error,
};
use crate::recorder::now_ms;

/// Identifies the answer to `GET /api/runs`; `parseRunList` in `@lumen-trace/core` checks it.
pub const RUN_LIST_FORMAT: &str = "lumen-trace.runs";

/// Where payloads are served, each under its digest.
const PAYLOADS: &str = "/api/payloads/";

/// The Anthropic API version sent when `--header` names none; the archive does not record headers.
const ANTHROPIC_VERSION: &str = "2023-06-01";

/// Where the built-in routes' API keys are read from, first match first.
const BUILTIN_KEY_VARIABLES: &[(&str, &[&str])] = &[
    ("openai", &["OPENAI_API_KEY"]),
    ("anthropic", &["ANTHROPIC_API_KEY"]),
    ("openrouter", &["OPENROUTER_API_KEY"]),
    ("gemini", &["GEMINI_API_KEY", "GOOGLE_API_KEY"]),
];

/// A route forks can call, with the credential and headers the daemon adds.
#[derive(Debug, Clone)]
pub struct LiveRoute {
    route: Route,
    /// The environment variable the API key is read from, if the route has one.
    key_variable: Option<String>,
    key: Option<String>,
    /// Whether the upstream is a provider that refuses calls without a key.
    key_required: bool,
    headers: HeaderMap,
}

impl LiveRoute {
    /// Finds `route`'s API key with `env`: in `key_variable` if given, else where the provider's own SDK
    /// looks for a built-in route.
    pub fn new(
        route: Route,
        key_variable: Option<&str>,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let builtin: &[&str] = BUILTIN_KEY_VARIABLES
            .iter()
            .find(|(name, _)| *name == route.name)
            .map_or(&[], |(_, variables)| variables);
        let candidates = key_variable.map_or_else(|| builtin.to_vec(), |variable| vec![variable]);
        let found = candidates.iter().find_map(|variable| {
            env(variable)
                .filter(|key| !key.is_empty())
                .map(|key| (*variable, key))
        });
        if let Some((variable, key)) = &found
            && HeaderValue::from_str(key).is_err()
        {
            return Err(format!(
                "{variable} holds characters an HTTP header cannot carry"
            ));
        }
        Ok(Self {
            key_required: key_variable.is_some() || default_routes().contains(&route),
            key_variable: found
                .as_ref()
                .map(|(variable, _)| *variable)
                .or_else(|| candidates.first().copied())
                .map(str::to_owned),
            key: found.map(|(_, key)| key),
            headers: HeaderMap::new(),
            route,
        })
    }

    /// Sends `value` as header `name` with every call, in place of a header the daemon would add itself.
    pub fn insert_header(&mut self, name: HeaderName, value: HeaderValue) {
        self.headers.insert(name, value);
    }

    pub fn route(&self) -> &Route {
        &self.route
    }

    /// The environment variable the key comes from, and whether it is set.
    pub fn key_variable(&self) -> Option<(&str, bool)> {
        self.key_variable
            .as_deref()
            .map(|variable| (variable, self.key.is_some()))
    }

    fn describe(&self) -> Value {
        json!({
            "name": self.route.name,
            "upstream": self.route.upstream,
            "credential": self.key_variable().map(|(variable, available)| json!({
                "variable": variable,
                "available": available,
                "required": self.key_required,
            })),
        })
    }

    /// The headers of a call to `path`: the API key where that API expects it, then [`Self::insert_header`]'s.
    fn headers_for(&self, path: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        let secret = |text: &str| {
            let mut value = HeaderValue::from_str(text).expect("checked when the key was read");
            value.set_sensitive(true);
            value
        };
        let anthropic = path.ends_with("/messages");
        if anthropic {
            headers.insert(
                HeaderName::from_static("anthropic-version"),
                HeaderValue::from_static(ANTHROPIC_VERSION),
            );
        }
        if let Some(key) = &self.key {
            // OpenRouter takes a bearer token whichever provider's API it is emulating.
            if anthropic && self.route.name != "openrouter" {
                headers.insert(HeaderName::from_static("x-api-key"), secret(key));
            } else if path.contains("/models/") && path.contains(':') {
                headers.insert(HeaderName::from_static("x-goog-api-key"), secret(key));
            } else {
                headers.insert(header::AUTHORIZATION, secret(&format!("Bearer {key}")));
            }
        }
        for (name, value) in &self.headers {
            headers.insert(name.clone(), value.clone());
        }
        headers
    }
}

pub struct DaemonConfig {
    /// The console's files, served at `/`. Empty if this build has none.
    pub console: &'static [Asset],
    /// The archive's file name, shown in the console.
    pub archive_name: String,
    pub routes: Vec<LiveRoute>,
    pub prices: Arc<PriceTable>,
    /// The bearer token every `/api/` request must carry; see [`new_token`].
    pub token: String,
    /// What is left out of the forks written to the archive.
    pub redactor: Redactor,
    pub max_request_bytes: usize,
    /// Largest non-streamed response body kept in the archive.
    pub max_recorded_response_bytes: usize,
    /// How long shutdown waits for forks still running.
    pub drain_timeout: Duration,
}

/// A file of the built console.
#[derive(Debug, Clone, Copy)]
pub struct Asset {
    /// Its path below the root, such as `assets/index.js`.
    pub path: &'static str,
    pub content_type: &'static str,
    pub bytes: &'static [u8],
}

impl DaemonConfig {
    pub fn new(archive_name: String, routes: Vec<LiveRoute>, token: String) -> Self {
        Self {
            console: &[],
            archive_name,
            routes,
            prices: Arc::new(PriceTable::builtin()),
            token,
            redactor: Redactor::known(),
            max_request_bytes: 64 << 20,
            max_recorded_response_bytes: 64 << 20,
            drain_timeout: Duration::from_secs(30),
        }
    }
}

/// 256 bits from the operating system's random source, in hex.
pub fn new_token() -> io::Result<String> {
    random_hex::<32>()
}

fn random_hex<const BYTES: usize>() -> io::Result<String> {
    use std::fmt::Write as _;
    let mut bytes = [0_u8; BYTES];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(bytes.iter().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    }))
}

/// Body of `POST /api/forks`: run `parent_run_id`'s step `fork_step_index` again with `request`.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForkRequest {
    pub parent_run_id: String,
    pub fork_step_index: u32,
    /// Cassette key of the step the edit started from. A run still being recorded is renumbered when its
    /// recorder stops; the fork is refused if another call holds the index by then.
    pub cassette_key: String,
    /// Name of the route to call.
    pub route: String,
    pub request: Value,
}

struct DaemonState {
    archive: Arc<Mutex<TraceArchive>>,
    clients: Clients,
    config: DaemonConfig,
}

/// Why a request failed: an HTTP status, a stable machine-readable type, and a message for the user.
struct Failure {
    status: StatusCode,
    kind: &'static str,
    message: String,
}

impl Failure {
    fn new(status: StatusCode, kind: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            kind,
            message: message.into(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_request", message)
    }

    fn changed(run_id: &str, step_index: u32) -> Self {
        Self::new(
            StatusCode::CONFLICT,
            "fork_point_changed",
            format!(
                "step {step_index} of run `{run_id}` is no longer the call you edited: its recorder has \
                 renumbered the run. Reload the archive and fork again."
            ),
        )
    }
}

impl From<TraceFormatError> for Failure {
    fn from(err: TraceFormatError) -> Self {
        match err {
            TraceFormatError::MissingRun(_) => {
                Self::new(StatusCode::NOT_FOUND, "not_found", err.to_string())
            }
            TraceFormatError::ForkPointChanged { run_id, step_index } => {
                Self::changed(&run_id, step_index)
            }
            err => Self::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "archive_error",
                err.to_string(),
            ),
        }
    }
}

/// Serves `archive` on `listener` until `shutdown` resolves, then waits up to the configured drain timeout
/// for forks still running.
pub async fn serve(
    listener: TcpListener,
    archive: TraceArchive,
    config: DaemonConfig,
    shutdown: impl Future<Output = ()>,
) -> io::Result<()> {
    let drain_timeout = config.drain_timeout;
    let state = Arc::new(DaemonState {
        archive: Arc::new(Mutex::new(archive)),
        clients: Clients::new()?,
        config,
    });
    serve_connections(listener, shutdown, drain_timeout, move |request| {
        handle(Arc::clone(&state), request)
    })
    .await;
    Ok(())
}

/// What the console may load and connect to. Archives hold text from anywhere, so none of it may run or be
/// sent on, even if a flaw in the console let it into the page: only the console's own scripts run, and only
/// daemons on this machine are reachable.
const CONSOLE_POLICY: &str = "default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; \
     style-src 'self' 'unsafe-inline'; img-src 'self' data:; font-src 'self'; worker-src 'self' blob:; \
     connect-src 'self' http://127.0.0.1:* http://localhost:*; \
     base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

/// A file of the console, which holds nothing of the archive and so needs no token.
fn console_file(
    state: &DaemonState,
    request: &Request<RequestBody>,
) -> Option<Response<ProxyBody>> {
    let path = request.uri().path();
    if path.starts_with("/api/") || !matches!(*request.method(), Method::GET | Method::HEAD) {
        return None;
    }
    let wanted = match &path[1..] {
        "" => "index.html",
        path => path,
    };
    let asset = state
        .config
        .console
        .iter()
        .find(|asset| asset.path == wanted)?;
    let body = Bytes::from_static(asset.bytes);
    let mut response = bytes_response(StatusCode::OK, asset.content_type, body);
    for (name, value) in [
        (header::CONTENT_SECURITY_POLICY, CONSOLE_POLICY),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (header::REFERRER_POLICY, "no-referrer"),
        // The same port may serve another version next time.
        (header::CACHE_CONTROL, "no-cache"),
    ] {
        response
            .headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    Some(response)
}

async fn handle(state: Arc<DaemonState>, request: Request<RequestBody>) -> Response<ProxyBody> {
    if let Some(file) = console_file(&state, &request) {
        return file;
    }
    let mut response = if request.method() == Method::OPTIONS {
        preflight()
    } else {
        respond(&state, request).await.unwrap_or_else(|failure| {
            json_response(
                failure.status,
                &json!({"error": {"type": failure.kind, "message": failure.message}}),
            )
        })
    };
    let headers = response.headers_mut();
    // The console is served from another origin. The token, not the origin, is what grants access, and a
    // browser never attaches it on its own, so any origin may ask.
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn preflight() -> Response<ProxyBody> {
    let mut response = Response::new(ProxyBody::default());
    *response.status_mut() = StatusCode::NO_CONTENT;
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("authorization, content-type"),
    );
    headers.insert(
        header::ACCESS_CONTROL_MAX_AGE,
        HeaderValue::from_static("600"),
    );
    response
}

async fn respond(
    state: &DaemonState,
    request: Request<RequestBody>,
) -> Result<Response<ProxyBody>, Failure> {
    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if !token.is_some_and(|token| same_secret(token, &state.config.token)) {
        return Err(Failure::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "this daemon needs the token it printed when it started: open the console with that link",
        ));
    }
    let path = request.uri().path().to_owned();
    match (request.method(), path.as_str()) {
        (&Method::GET, "/api/status") => Ok(json_response(
            StatusCode::OK,
            &json!({
                "service": "lumen-trace serve",
                "version": env!("CARGO_PKG_VERSION"),
                "archive": state.config.archive_name,
                "routes": state.config.routes.iter().map(LiveRoute::describe).collect::<Vec<_>>(),
            }),
        )),
        (&Method::GET, "/api/runs") => {
            let runs = state.with_archive(|archive| archive.outline_runs()).await?;
            Ok(json_response(
                StatusCode::OK,
                &json!({"format": RUN_LIST_FORMAT, "runs": runs}),
            ))
        }
        (&Method::GET, payload) if payload.starts_with(PAYLOADS) => {
            let digest = payload[PAYLOADS.len()..].to_owned();
            let not_found = Failure::new(
                StatusCode::NOT_FOUND,
                "not_found",
                format!("no payload `{digest}`"),
            );
            // The bytes are sent as stored and verified; there is nothing to parse them for.
            let payload = state
                .with_archive(move |archive| archive.get_blob(&digest))
                .await?
                .ok_or(not_found)?;
            let mut response = bytes_response(StatusCode::OK, "application/json", payload.into());
            response.headers_mut().insert(
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            );
            Ok(response)
        }
        (&Method::POST, "/api/forks") => {
            let body = Limited::new(request.into_body(), state.config.max_request_bytes)
                .collect()
                .await
                .map_err(|err| {
                    if err.is::<LengthLimitError>() {
                        Failure::new(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "invalid_request",
                            format!(
                                "the request exceeds {} bytes",
                                state.config.max_request_bytes
                            ),
                        )
                    } else {
                        Failure::invalid(format!("could not read the request: {err}"))
                    }
                })?
                .to_bytes();
            let fork = serde_json::from_slice(&body)
                .map_err(|err| Failure::invalid(format!("not a fork request: {err}")))?;
            let run = state.fork(fork).await?;
            Ok(json_response(StatusCode::CREATED, &json!({ "run": run })))
        }
        (_, "/api/status" | "/api/runs" | "/api/forks") => Err(Failure::new(
            StatusCode::METHOD_NOT_ALLOWED,
            "invalid_request",
            format!("`{path}` does not take {}", request.method()),
        )),
        _ => Err(Failure::new(
            StatusCode::NOT_FOUND,
            "not_found",
            format!("no such endpoint: `{path}`"),
        )),
    }
}

impl DaemonState {
    /// Runs `work` with the archive on a thread that may block.
    async fn with_archive<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut TraceArchive) -> Result<T, TraceFormatError> + Send + 'static,
    ) -> Result<T, Failure> {
        let archive = Arc::clone(&self.archive);
        tokio::task::spawn_blocking(move || work(&mut lock(&archive)))
            .await
            .map_err(|err| {
                Failure::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "archive_error",
                    err.to_string(),
                )
            })?
            .map_err(Failure::from)
    }

    /// Makes the edited call and records the fork. Every check that can fail does so before the call, and
    /// a call no provider answers, or that the console abandons, leaves no fork behind.
    async fn fork(&self, fork: ForkRequest) -> Result<RunOutline, Failure> {
        let ForkRequest {
            parent_run_id,
            fork_step_index,
            cassette_key,
            route,
            request,
        } = fork;
        if !request.is_object() {
            return Err(Failure::invalid("`request` must be a JSON object"));
        }
        let live = self
            .config
            .routes
            .iter()
            .find(|live| live.route.name == route)
            .ok_or_else(|| Failure::invalid(format!("no route named `{route}`")))?;
        let parent = parent_run_id.clone();
        let step = self
            .with_archive(move |archive| archive.get_step(&parent, fork_step_index))
            .await?
            .ok_or_else(|| {
                Failure::new(
                    StatusCode::NOT_FOUND,
                    "not_found",
                    format!("run `{parent_run_id}` has no step {fork_step_index}"),
                )
            })?;
        if step.cassette_key != cassette_key {
            return Err(Failure::changed(&parent_run_id, fork_step_index));
        }
        let path = live_path(&step).ok_or_else(|| {
            Failure::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "not_a_live_call",
                format!(
                    "step {fork_step_index} (`{}`) cannot be run live: only model calls recorded by \
                     `lumen-trace proxy` can",
                    step.name
                ),
            )
        })?;
        if live.key_required
            && let Some((variable, false)) = live.key_variable()
        {
            return Err(Failure::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "missing_credential",
                format!(
                    "route `{route}` needs an API key: set {variable} and restart `lumen-trace serve`"
                ),
            ));
        }

        let mut live_step = self.call(live, path, request).await?;
        live_step.step_index = fork_step_index;
        self.config.redactor.redact_step(&mut live_step);
        let run_id = format!(
            "fork-{}-{}",
            live_step.started_at_ms,
            random_hex::<3>().map_err(|err| Failure::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "archive_error",
                err.to_string()
            ))?
        );
        self.with_archive(move |archive| {
            archive.fork_run_with_step(&parent_run_id, &run_id, &cassette_key, &live_step)?;
            // As a recorder does: a browser opening the file itself reads only checkpointed pages.
            let _ = archive.checkpoint();
            archive
                .outline_run(&run_id)?
                .ok_or(TraceFormatError::MissingRun(run_id))
        })
        .await
    }

    /// Calls `path` on `live` with `request` and reads the whole answer into a step, recorded exactly as
    /// `lumen-trace proxy` records it.
    async fn call(
        &self,
        live: &LiveRoute,
        path: &str,
        request: Value,
    ) -> Result<StepInput, Failure> {
        let url = upstream_url(&live.route.upstream, path).ok_or_else(|| {
            Failure::invalid(format!(
                "`{path}` is not a path on route `{}`",
                live.route.name
            ))
        })?;
        let body = Bytes::from(request.to_string());
        let started = Instant::now();
        let call = CallRecord::start(&live.route.name, path, request);
        let mut upstream = live
            .route
            .client(&self.clients)
            .post(url)
            .headers(live.headers_for(path))
            .body(body)
            .send()
            .await
            .map_err(|err| {
                Failure::new(
                    StatusCode::BAD_GATEWAY,
                    "upstream_unreachable",
                    format!(
                        "upstream `{}` failed: {}",
                        live.route.name,
                        upstream_error(err)
                    ),
                )
            })?;
        let status = upstream.status();
        let mut capture = Capture::new(
            call,
            is_event_stream(upstream.headers()),
            self.config.max_recorded_response_bytes,
        );
        // An answer that breaks off has still been paid for: keep what arrived, marked with the error.
        let ending = loop {
            match upstream.chunk().await {
                Ok(Some(bytes)) => capture.push(&bytes, now_ms()),
                Ok(None) => break Ending::Complete,
                Err(err) => break Ending::UpstreamError(upstream_error(err)),
            }
        };
        let duration = started.elapsed();
        let recorded = capture
            .finish(status, ending, duration, &self.config.prices)
            .map_err(Failure::invalid)?
            .ok_or_else(|| Failure::invalid("`request` must be a JSON object"))?;
        Ok(recorded.step)
    }
}

/// The API path of a model call `lumen-trace proxy` recorded (it names steps `POST /v1/messages`). Steps
/// from MCP servers, local tools and OpenTelemetry spans have none.
fn live_path(step: &StoredStep) -> Option<&str> {
    if !matches!(step.kind, StepKind::LlmCompletion | StepKind::Embedding) {
        return None;
    }
    step.name
        .strip_prefix("POST ")
        .filter(|path| path.starts_with('/'))
}

/// `path` under `upstream`. The path comes from the archive, so anything that would leave the upstream's
/// origin or base path, or add a query, is refused.
fn upstream_url(upstream: &str, path: &str) -> Option<reqwest::Url> {
    let base = reqwest::Url::parse(upstream).ok()?;
    let mut url = reqwest::Url::parse(&format!("{upstream}{path}")).ok()?;
    let prefix = format!("{}/", base.path().trim_end_matches('/'));
    if url.origin() != base.origin()
        || !url.path().starts_with(&prefix)
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    // Recordings leave out query strings. Gemini streams server-sent events, which every SDK asks for and
    // the recorder reads, only with this one.
    if path.ends_with(":streamGenerateContent") {
        url.set_query(Some("alt=sse"));
    }
    Some(url)
}

/// Compares without stopping at the first difference, so timing tells nothing about the token.
fn same_secret(given: &str, expected: &str) -> bool {
    given.len() == expected.len()
        && given
            .bytes()
            .zip(expected.bytes())
            .fold(0, |diff, (a, b)| diff | (a ^ b))
            == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn a_path_from_the_archive_cannot_leave_the_upstream() {
        let url = |upstream, path| upstream_url(upstream, path).map(String::from);
        assert_eq!(
            url("https://api.openai.com", "/v1/chat/completions").as_deref(),
            Some("https://api.openai.com/v1/chat/completions")
        );
        assert_eq!(
            url("https://openrouter.ai/api", "/v1/chat/completions").as_deref(),
            Some("https://openrouter.ai/api/v1/chat/completions")
        );
        assert_eq!(
            url(
                "https://generativelanguage.googleapis.com",
                "/v1beta/models/gemini-3-flash-preview:streamGenerateContent"
            )
            .as_deref(),
            Some(
                "https://generativelanguage.googleapis.com/v1beta/models/gemini-3-flash-preview:streamGenerateContent?alt=sse"
            )
        );
        for (upstream, path) in [
            ("https://api.openai.com", "@evil.example/v1/messages"),
            ("https://api.openai.com", ".evil.example/v1/messages"),
            ("https://api.openai.com", ":8443/v1/messages"),
            ("https://openrouter.ai/api", "/../v1/keys"),
            ("https://openrouter.ai/api", "/%2e%2e/v1/keys"),
            ("https://openrouter.ai/api", "-other/v1/messages"),
            ("https://api.openai.com", "/v1/messages?key=1"),
            ("https://api.openai.com", "/v1/messages#x"),
        ] {
            assert_eq!(url(upstream, path), None, "{upstream} {path}");
        }
    }

    #[test]
    fn keys_go_where_each_api_expects_them() {
        let env = |name: &str| {
            matches!(
                name,
                "OPENAI_API_KEY"
                    | "ANTHROPIC_API_KEY"
                    | "OPENROUTER_API_KEY"
                    | "GOOGLE_API_KEY"
                    | "LOCAL_KEY"
            )
            .then(|| format!("key of {name}"))
        };
        let builtin = |name: &str| {
            let route = default_routes()
                .into_iter()
                .find(|route| route.name == name)
                .expect("built in");
            LiveRoute::new(route, None, env).expect("route")
        };
        let header = |route: &LiveRoute, path: &str, name: &str| {
            route
                .headers_for(path)
                .get(name)
                .map(|value| value.to_str().expect("text").to_owned())
        };
        let chat = "/v1/chat/completions";
        let gemini = "/v1beta/models/g:generateContent";
        assert_eq!(
            header(&builtin("openai"), chat, "authorization").as_deref(),
            Some("Bearer key of OPENAI_API_KEY")
        );
        let anthropic = builtin("anthropic");
        assert_eq!(
            header(&anthropic, "/v1/messages", "x-api-key").as_deref(),
            Some("key of ANTHROPIC_API_KEY")
        );
        assert_eq!(
            header(&anthropic, "/v1/messages", "anthropic-version").as_deref(),
            Some(ANTHROPIC_VERSION)
        );
        assert_eq!(header(&anthropic, "/v1/messages", "authorization"), None);
        assert_eq!(
            header(&builtin("openrouter"), "/v1/messages", "authorization").as_deref(),
            Some("Bearer key of OPENROUTER_API_KEY")
        );
        assert_eq!(
            header(&builtin("gemini"), gemini, "x-goog-api-key").as_deref(),
            Some("key of GOOGLE_API_KEY"),
            "the second variable is used when the first is unset"
        );

        let local = Route::parse("local=http://127.0.0.1:1").expect("route");
        let mut local = LiveRoute::new(local, Some("LOCAL_KEY"), env).expect("route");
        local.insert_header(
            HeaderName::from_static("anthropic-version"),
            HeaderValue::from_static("2099-01-01"),
        );
        assert_eq!(
            header(&local, chat, "authorization").as_deref(),
            Some("Bearer key of LOCAL_KEY")
        );
        assert_eq!(
            header(&local, "/v1/messages", "anthropic-version").as_deref(),
            Some("2099-01-01"),
            "a configured header replaces the default"
        );
        let described = builtin("openai").describe().to_string();
        assert!(!described.contains("key of"), "{described}");
    }

    #[test]
    fn only_a_providers_own_upstream_insists_on_a_key() {
        let required = |spec: &str, variable| {
            LiveRoute::new(Route::parse(spec).expect("route"), variable, no_env)
                .expect("route")
                .key_required
        };
        assert!(required("openai=https://api.openai.com", None));
        assert!(!required("openai=http://127.0.0.1:1", None));
        assert!(!required("local=http://127.0.0.1:1", None));
        assert!(required("local=http://127.0.0.1:1", Some("LOCAL_KEY")));
        let bad = LiveRoute::new(default_routes().remove(0), None, |_| {
            Some("a\nb".to_owned())
        });
        assert!(bad.expect_err("newline").contains("OPENAI_API_KEY"));
    }

    #[test]
    fn tokens_are_random_and_compared_whole() {
        let token = new_token().expect("token");
        assert_eq!(token.len(), 64);
        assert_ne!(token, new_token().expect("token"));
        assert!(same_secret(&token, &token));
        assert!(!same_secret(&token[..63], &token));
        assert!(!same_secret("", &token));
        let mut other = token.clone().into_bytes();
        other[63] ^= 1;
        assert!(!same_secret(
            std::str::from_utf8(&other).expect("ascii"),
            &token
        ));
    }
}
