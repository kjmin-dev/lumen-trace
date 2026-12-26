//! OpenTelemetry GenAI and MCP semantic conventions to `.trace` steps.
//!
//! A span becomes a step when it describes one call the agent made:
//!
//! - an inference (`gen_ai.operation.name` `chat`, `text_completion` or `generate_content`, or
//!   OpenLLMetry's `llm.request.type`): an `llm_completion` step for the requested model;
//! - an `embeddings` operation: an `embedding` step;
//! - an MCP request (`mcp.method.name`): the same step the MCP relay records for it;
//! - any other `execute_tool` operation: a `tool_call` step for `tool://{gen_ai.tool.name}`.
//!
//! - an agent's turn (`invoke_agent`): a `subagent_spawn` step for `agent://{gen_ai.agent.name}`, which the
//!   steps made under it belong to.
//!
//! `create_agent` spans and spans outside these conventions record nothing, but steps made under them belong
//! to whatever encloses them. The request keeps what a replay must match (operation, model, messages, tool definitions, parameters);
//! trace and span ids, which differ every run, go in the response under `otel`.

use lumen_trace_format::{SpanLink, StepInput, StepKind};
use lumen_trace_proxy::{RpcInitiator, TokenUsage};
use serde_json::{Map, Value};

use crate::otlp::{Span, SpanKind};
use crate::pricing::{PriceTable, PricingOptions};
use crate::recorder::SameCall;

/// How far apart the proxy's or relay's record of a call and its span may start and end.
pub const SAME_CALL_TOLERANCE_MS: i64 = 1_000;

/// The step a span records, and how to recognize a record of the same call made elsewhere.
pub struct SpanStep {
    pub step: StepInput,
    pub same_call: SameCall,
}

/// Methods a server sends to its client.
const SERVER_METHODS: &[&str] = &["sampling/createMessage", "elicitation/create", "roots/list"];

pub fn step_for(span: &Span, prices: &PriceTable) -> Option<SpanStep> {
    if let Some(method) = span.attr_str("mcp.method.name") {
        return Some(mcp_step(span, method));
    }
    match span.attr_str("gen_ai.operation.name") {
        Some("chat" | "text_completion" | "generate_content") => {
            Some(model_step(span, prices, StepKind::LlmCompletion))
        }
        Some("embeddings") => Some(model_step(span, prices, StepKind::Embedding)),
        Some("execute_tool") => Some(tool_step(span)),
        Some("invoke_agent") => Some(agent_step(span)),
        Some(_) => None,
        // OpenLLMetry before it adopted `gen_ai.operation.name`.
        None => match span.attr_str("llm.request.type") {
            Some("chat" | "completion") => Some(model_step(span, prices, StepKind::LlmCompletion)),
            Some("embedding") => Some(model_step(span, prices, StepKind::Embedding)),
            _ => None,
        },
    }
}

/// An attribute from the span, or from a span event that carries GenAI content
/// (`gen_ai.client.inference.operation.details`).
fn content_attr<'s>(span: &'s Span, key: &str) -> Option<&'s Value> {
    span.attr(key).or_else(|| {
        span.events
            .iter()
            .filter(|e| e.name == "gen_ai.client.inference.operation.details")
            .find_map(|e| e.attributes.get(key))
    })
}

/// A JSON-valued attribute: conventions allow structured values or their JSON text.
fn json_attr(value: &Value) -> Value {
    match value {
        Value::String(text) => serde_json::from_str(text).unwrap_or_else(|_| value.clone()),
        other => other.clone(),
    }
}

fn count(span: &Span, keys: &[&str]) -> Option<u64> {
    keys.iter().find_map(|key| {
        let value = span.attr(key)?;
        value
            .as_u64()
            .or_else(|| value.as_f64().filter(|f| *f >= 0.0).map(|f| f as u64))
            .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
    })
}

/// OpenLLMetry's indexed messages: `gen_ai.prompt.0.role`, `gen_ai.prompt.0.content`, ...
fn indexed_messages(span: &Span, prefix: &str) -> Option<Value> {
    let mut messages: Vec<Map<String, Value>> = Vec::new();
    for (key, value) in &span.attributes {
        let Some(rest) = key.strip_prefix(prefix) else {
            continue;
        };
        let Some((index, field)) = rest.split_once('.') else {
            continue;
        };
        let Ok(index) = index.parse::<usize>() else {
            continue;
        };
        if index >= 10_000 {
            continue;
        }
        if messages.len() <= index {
            messages.resize_with(index + 1, Map::new);
        }
        messages[index].insert(field.to_owned(), value.clone());
    }
    (!messages.is_empty()).then(|| Value::Array(messages.into_iter().map(Value::Object).collect()))
}

fn span_link(span: &Span) -> SpanLink {
    let id = |id: &str| (!id.is_empty()).then(|| id.to_owned());
    SpanLink {
        span_id: id(&span.span_id),
        parent_span_id: id(&span.parent_span_id),
    }
}

fn otel_ids(span: &Span) -> Value {
    let mut ids = Map::new();
    ids.insert("trace_id".to_owned(), Value::from(span.trace_id.clone()));
    ids.insert("span_id".to_owned(), Value::from(span.span_id.clone()));
    if !span.parent_span_id.is_empty() {
        ids.insert(
            "parent_span_id".to_owned(),
            Value::from(span.parent_span_id.clone()),
        );
    }
    if let Some(service) = span.resource.get("service.name") {
        ids.insert("service".to_owned(), service.clone());
    }
    Value::Object(ids)
}

/// `{"type", "message"}` for a span that ended in error.
fn error_of(span: &Span) -> Option<Value> {
    let error_type = span.attr_str("error.type");
    (span.status_code == 2 || error_type.is_some()).then(|| {
        let mut error = Map::new();
        if let Some(kind) = error_type {
            error.insert("type".to_owned(), Value::from(kind));
        }
        if !span.status_message.is_empty() {
            error.insert(
                "message".to_owned(),
                Value::from(span.status_message.clone()),
            );
        }
        Value::Object(error)
    })
}

fn step(
    span: &Span,
    kind: StepKind,
    name: String,
    model_or_server: String,
    request_json: Value,
    response_json: Value,
) -> StepInput {
    StepInput {
        step_index: 0,
        kind,
        name,
        model_or_server,
        started_at_ms: span.start_ms(),
        duration_ms: span.duration_ms(),
        ttft_ms: None,
        input_tokens: 0,
        output_tokens: 0,
        cost_microdollars: 0,
        replayed_from_cassette: false,
        request_json,
        response_json,
        span: span_link(span),
    }
}

fn model_step(span: &Span, prices: &PriceTable, kind: StepKind) -> SpanStep {
    let request_model = span.attr_str("gen_ai.request.model");
    let response_model = span.attr_str("gen_ai.response.model");
    let provider = span
        .attr_str("gen_ai.provider.name")
        .or_else(|| span.attr_str("gen_ai.system"));
    let model = request_model
        .or(response_model)
        .or(provider)
        .unwrap_or("unknown")
        .to_owned();

    let mut request = Map::new();
    if let Some(operation) = span
        .attr_str("gen_ai.operation.name")
        .or_else(|| span.attr_str("llm.request.type"))
    {
        request.insert("operation".to_owned(), Value::from(operation));
    }
    if let Some(provider) = provider {
        request.insert("provider".to_owned(), Value::from(provider));
    }
    if let Some(model) = request_model {
        request.insert("model".to_owned(), Value::from(model));
    }
    for (key, field) in [
        ("gen_ai.system_instructions", "system_instructions"),
        ("gen_ai.input.messages", "messages"),
        ("gen_ai.tool.definitions", "tool_definitions"),
    ] {
        if let Some(value) = content_attr(span, key) {
            request.insert(field.to_owned(), json_attr(value));
        }
    }
    if !request.contains_key("messages")
        && let Some(messages) = indexed_messages(span, "gen_ai.prompt.")
    {
        request.insert("messages".to_owned(), messages);
    }
    let parameters: Map<String, Value> = span
        .attributes
        .iter()
        .filter_map(|(key, value)| {
            let name = key.strip_prefix("gen_ai.request.")?;
            (name != "model").then(|| (name.to_owned(), value.clone()))
        })
        .collect();
    if !parameters.is_empty() {
        request.insert("parameters".to_owned(), Value::Object(parameters));
    }

    let usage = TokenUsage {
        input_tokens: count(
            span,
            &[
                "gen_ai.usage.input_tokens",
                "gen_ai.usage.prompt_tokens",
                "llm.usage.prompt_tokens",
            ],
        ),
        output_tokens: count(
            span,
            &[
                "gen_ai.usage.output_tokens",
                "gen_ai.usage.completion_tokens",
                "llm.usage.completion_tokens",
            ],
        ),
        cache_read_tokens: count(
            span,
            &[
                "gen_ai.usage.cache_read.input_tokens",
                "gen_ai.usage.cache_read_input_tokens",
            ],
        ),
        cache_write_tokens: count(
            span,
            &[
                "gen_ai.usage.cache_creation.input_tokens",
                "gen_ai.usage.cache_creation_input_tokens",
            ],
        ),
        cache_write_1h_tokens: None,
        reported_cost_microdollars: None,
    };

    let mut response = Map::new();
    if let Some(model) = response_model {
        response.insert("model".to_owned(), Value::from(model));
    }
    if let Some(id) = span.attr_str("gen_ai.response.id") {
        response.insert("id".to_owned(), Value::from(id));
    }
    if let Some(reasons) = span.attr("gen_ai.response.finish_reasons") {
        response.insert("finish_reasons".to_owned(), reasons.clone());
    }
    if let Some(messages) = content_attr(span, "gen_ai.output.messages")
        .map(json_attr)
        .or_else(|| indexed_messages(span, "gen_ai.completion."))
    {
        response.insert("messages".to_owned(), messages);
    }
    let mut usage_json = Map::new();
    for (field, value) in [
        ("input_tokens", usage.input_tokens),
        ("output_tokens", usage.output_tokens),
        ("cache_read_tokens", usage.cache_read_tokens),
        ("cache_write_tokens", usage.cache_write_tokens),
    ] {
        if let Some(value) = value {
            usage_json.insert(field.to_owned(), Value::from(value));
        }
    }
    if !usage_json.is_empty() {
        response.insert("usage".to_owned(), Value::Object(usage_json));
    }
    if let Some(error) = error_of(span) {
        response.insert("error".to_owned(), error);
    }
    response.insert("otel".to_owned(), otel_ids(span));

    let tokens = |count: Option<u64>| u32::try_from(count.unwrap_or(0)).unwrap_or(u32::MAX);
    let mut recorded = step(
        span,
        kind,
        span.name.clone(),
        model.clone(),
        Value::Object(request),
        Value::Object(response),
    );
    recorded.input_tokens = tokens(usage.input_tokens);
    recorded.output_tokens = tokens(usage.output_tokens);
    recorded.cost_microdollars = [response_model, request_model]
        .into_iter()
        .flatten()
        .find_map(|model| {
            prices.cost_microdollars(model, &usage, PricingOptions::default(), span.start_ms())
        })
        .unwrap_or(0);

    let mut models: Vec<String> = [request_model, response_model]
        .into_iter()
        .flatten()
        .map(str::to_owned)
        .collect();
    models.dedup();
    SpanStep {
        step: recorded,
        same_call: SameCall {
            kind,
            model_or_server: models,
            name: None,
            tolerance_ms: SAME_CALL_TOLERANCE_MS,
        },
    }
}

fn mcp_step(span: &Span, method: &str) -> SpanStep {
    let initiator = if SERVER_METHODS.contains(&method) {
        RpcInitiator::Server
    } else {
        RpcInitiator::Client
    };
    let mut params = Map::new();
    for (key, field) in [
        ("gen_ai.tool.name", "name"),
        ("gen_ai.prompt.name", "name"),
        ("mcp.resource.uri", "uri"),
    ] {
        if let Some(value) = span.attr_str(key) {
            params
                .entry(field.to_owned())
                .or_insert_with(|| Value::from(value));
        }
    }
    if let Some(arguments) = span.attr("gen_ai.tool.call.arguments") {
        params.insert("arguments".to_owned(), json_attr(arguments));
    }
    let params = (!params.is_empty()).then_some(Value::Object(params));
    let (kind, name, request) = crate::mcp::describe_request(initiator, method, params.as_ref());
    // A server span knows its own service name; a client span knows the address it called.
    let server = match span.kind {
        SpanKind::Server => span.resource.get("service.name").and_then(Value::as_str),
        _ => span.attr_str("server.address"),
    }
    .unwrap_or("server");

    let mut response = Map::new();
    if let Some(result) = span.attr("gen_ai.tool.call.result") {
        response.insert("result".to_owned(), json_attr(result));
    }
    if let Some(error) = error_of(span) {
        response.insert("error".to_owned(), error);
    }
    let mut otel = otel_ids(span);
    for key in ["mcp.session.id", "jsonrpc.request.id"] {
        if let (Some(value), Value::Object(ids)) = (span.attr(key), &mut otel) {
            ids.insert(key.to_owned(), value.clone());
        }
    }
    response.insert("otel".to_owned(), otel);
    SpanStep {
        same_call: SameCall {
            kind,
            model_or_server: Vec::new(),
            name: Some(name.clone()),
            tolerance_ms: SAME_CALL_TOLERANCE_MS,
        },
        step: step(
            span,
            kind,
            name,
            format!("mcp://{server}"),
            request,
            Value::Object(response),
        ),
    }
}

fn tool_step(span: &Span) -> SpanStep {
    let tool = span.attr_str("gen_ai.tool.name").unwrap_or_else(|| {
        span.name
            .strip_prefix("execute_tool ")
            .unwrap_or(&span.name)
    });
    let mut request = Map::new();
    request.insert("name".to_owned(), Value::from(tool));
    if let Some(arguments) = span.attr("gen_ai.tool.call.arguments") {
        request.insert("arguments".to_owned(), json_attr(arguments));
    }
    if let Some(kind) = span.attr_str("gen_ai.tool.type") {
        request.insert("type".to_owned(), Value::from(kind));
    }
    let mut response = Map::new();
    if let Some(result) = span.attr("gen_ai.tool.call.result") {
        response.insert("result".to_owned(), json_attr(result));
    }
    if let Some(call_id) = span.attr_str("gen_ai.tool.call.id") {
        response.insert("call_id".to_owned(), Value::from(call_id));
    }
    if let Some(error) = error_of(span) {
        response.insert("error".to_owned(), error);
    }
    response.insert("otel".to_owned(), otel_ids(span));
    SpanStep {
        same_call: SameCall {
            kind: StepKind::ToolCall,
            model_or_server: Vec::new(),
            name: Some(tool.to_owned()),
            tolerance_ms: SAME_CALL_TOLERANCE_MS,
        },
        step: step(
            span,
            StepKind::ToolCall,
            tool.to_owned(),
            format!("tool://{tool}"),
            Value::Object(request),
            Value::Object(response),
        ),
    }
}

/// An agent's turn. Its token counts, when it has them, are those of the model calls under it: they go in
/// the response only, so a run's totals count each token once.
fn agent_step(span: &Span) -> SpanStep {
    let agent = span
        .attr_str("gen_ai.agent.name")
        .or_else(|| span.name.strip_prefix("invoke_agent "))
        .unwrap_or("agent");
    let mut request = Map::new();
    request.insert("agent".to_owned(), Value::from(agent));
    for (key, field) in [
        ("gen_ai.agent.description", "description"),
        ("gen_ai.request.model", "model"),
        ("gen_ai.system_instructions", "system_instructions"),
        ("gen_ai.input.messages", "messages"),
    ] {
        if let Some(value) = content_attr(span, key) {
            request.insert(field.to_owned(), json_attr(value));
        }
    }
    let mut response = Map::new();
    if let Some(messages) = content_attr(span, "gen_ai.output.messages") {
        response.insert("messages".to_owned(), json_attr(messages));
    }
    let usage: Map<String, Value> = [
        ("input_tokens", "gen_ai.usage.input_tokens"),
        ("output_tokens", "gen_ai.usage.output_tokens"),
    ]
    .into_iter()
    .filter_map(|(field, key)| Some((field.to_owned(), Value::from(count(span, &[key])?))))
    .collect();
    if !usage.is_empty() {
        response.insert("usage".to_owned(), Value::Object(usage));
    }
    if let Some(error) = error_of(span) {
        response.insert("error".to_owned(), error);
    }
    response.insert("otel".to_owned(), otel_ids(span));
    let target = format!("agent://{agent}");
    SpanStep {
        same_call: SameCall {
            kind: StepKind::SubagentSpawn,
            model_or_server: vec![target.clone()],
            name: None,
            // Only the span itself tells of an agent's turn: two turns side by side are two steps.
            tolerance_ms: -1,
        },
        step: step(
            span,
            StepKind::SubagentSpawn,
            agent.to_owned(),
            target,
            Value::Object(request),
            Value::Object(response),
        ),
    }
}

/// Whether `span` reports an MCP request, and from which side.
pub fn mcp_side(span: &Span) -> Option<(&str, bool)> {
    let method = span.attr_str("mcp.method.name")?;
    match span.kind {
        SpanKind::Client => Some((method, true)),
        SpanKind::Server => Some((method, false)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::otlp::Event;

    fn span(name: &str, kind: SpanKind, attributes: &Value) -> Span {
        Span {
            trace_id: "t".repeat(32),
            span_id: "s".repeat(16),
            parent_span_id: String::new(),
            name: name.to_owned(),
            kind,
            start_unix_nano: 1_796_256_000_000_000_000,
            end_unix_nano: 1_796_256_000_250_000_000,
            attributes: attributes.as_object().expect("object").clone(),
            events: Vec::new(),
            status_code: 0,
            status_message: String::new(),
            resource: Arc::new(
                json!({"service.name": "weather-server"})
                    .as_object()
                    .expect("object")
                    .clone(),
            ),
            scope: String::new(),
        }
    }

    #[test]
    fn inference_spans_become_priced_llm_steps() {
        let mut chat = span(
            "chat gpt-4o",
            SpanKind::Client,
            &json!({
                "gen_ai.operation.name": "chat",
                "gen_ai.provider.name": "openai",
                "gen_ai.request.model": "gpt-4o",
                "gen_ai.response.model": "gpt-4o-2024-08-06",
                "gen_ai.request.temperature": 0.2,
                "gen_ai.request.max_tokens": 100,
                "gen_ai.usage.input_tokens": 2_000,
                "gen_ai.usage.output_tokens": 100,
                "gen_ai.usage.cache_read.input_tokens": 1_000,
                "gen_ai.response.finish_reasons": ["stop"],
                "gen_ai.response.id": "chatcmpl-1",
                "gen_ai.input.messages": "[{\"role\":\"user\",\"parts\":[{\"type\":\"text\",\"content\":\"hi\"}]}]"
            }),
        );
        chat.events.push(Event {
            name: "gen_ai.client.inference.operation.details".to_owned(),
            time_unix_nano: 0,
            attributes: json!({"gen_ai.output.messages": [{"role": "assistant"}]})
                .as_object()
                .expect("object")
                .clone(),
        });
        let SpanStep { step, same_call } = step_for(&chat, &PriceTable::builtin()).expect("a step");
        assert_eq!(step.kind, StepKind::LlmCompletion);
        assert_eq!(step.name, "chat gpt-4o");
        assert_eq!(step.model_or_server, "gpt-4o");
        assert_eq!((step.input_tokens, step.output_tokens), (2_000, 100));
        // 1,000 uncached at $2.50, 1,000 cached at $1.25 and 100 out at $10 per million.
        assert_eq!(step.cost_microdollars, 2_500 + 1_250 + 1_000);
        assert_eq!(step.duration_ms, 250);
        assert_eq!(
            step.request_json,
            json!({
                "operation": "chat",
                "provider": "openai",
                "model": "gpt-4o",
                "messages": [{"role": "user", "parts": [{"type": "text", "content": "hi"}]}],
                "parameters": {"temperature": 0.2, "max_tokens": 100}
            })
        );
        assert_eq!(
            step.response_json["messages"],
            json!([{"role": "assistant"}])
        );
        assert_eq!(step.response_json["finish_reasons"], json!(["stop"]));
        assert_eq!(
            step.response_json["otel"]["service"],
            json!("weather-server")
        );
        assert_eq!(same_call.model_or_server, ["gpt-4o", "gpt-4o-2024-08-06"]);
    }

    #[test]
    fn openllmetry_spans_and_embeddings_are_read_too() {
        let legacy = span(
            "openai.chat",
            SpanKind::Client,
            &json!({
                "llm.request.type": "chat",
                "gen_ai.system": "openai",
                "gen_ai.request.model": "gpt-4o-mini",
                "gen_ai.usage.prompt_tokens": 7,
                "gen_ai.usage.completion_tokens": 3,
                "gen_ai.prompt.0.role": "user",
                "gen_ai.prompt.0.content": "hi",
                "gen_ai.completion.0.role": "assistant",
                "gen_ai.completion.0.content": "hello"
            }),
        );
        let step = step_for(&legacy, &PriceTable::builtin())
            .expect("step")
            .step;
        assert_eq!((step.input_tokens, step.output_tokens), (7, 3));
        assert_eq!(
            step.request_json["messages"],
            json!([{"role": "user", "content": "hi"}])
        );
        assert_eq!(
            step.response_json["messages"],
            json!([{"role": "assistant", "content": "hello"}])
        );

        let embed = span(
            "embeddings text-embedding-3-small",
            SpanKind::Client,
            &json!({"gen_ai.operation.name": "embeddings", "gen_ai.request.model": "text-embedding-3-small", "gen_ai.usage.input_tokens": 5}),
        );
        let step = step_for(&embed, &PriceTable::builtin()).expect("step").step;
        assert_eq!(step.kind, StepKind::Embedding);
        assert_eq!(step.cost_microdollars, 0, "no price for this model");
    }

    #[test]
    fn mcp_spans_match_what_the_relay_records() {
        let client = span(
            "tools/call get_weather",
            SpanKind::Client,
            &json!({
                "mcp.method.name": "tools/call",
                "gen_ai.operation.name": "execute_tool",
                "gen_ai.tool.name": "get_weather",
                "gen_ai.tool.call.arguments": "{\"city\":\"Seoul\"}",
                "gen_ai.tool.call.result": "{\"content\":[]}",
                "server.address": "localhost",
                "jsonrpc.request.id": "3",
                "mcp.session.id": "abc"
            }),
        );
        let SpanStep { step, same_call } = step_for(&client, &PriceTable::builtin()).expect("step");
        assert_eq!(step.kind, StepKind::McpToolCall);
        assert_eq!(step.name, "tools/call:get_weather");
        assert_eq!(step.model_or_server, "mcp://localhost");
        assert_eq!(
            step.request_json,
            json!({"method": "tools/call", "params": {"name": "get_weather", "arguments": {"city": "Seoul"}}})
        );
        assert_eq!(step.response_json["result"], json!({"content": []}));
        assert_eq!(step.response_json["otel"]["jsonrpc.request.id"], json!("3"));
        assert_eq!(same_call.name.as_deref(), Some("tools/call:get_weather"));
        assert_eq!(same_call.model_or_server, Vec::<String>::new());

        let mut server = span(
            "resources/read file:///a",
            SpanKind::Server,
            &json!({"mcp.method.name": "resources/read", "mcp.resource.uri": "file:///a", "error.type": "-32002"}),
        );
        server.status_code = 2;
        server.status_message = "not found".to_owned();
        let step = step_for(&server, &PriceTable::builtin())
            .expect("step")
            .step;
        assert_eq!(step.kind, StepKind::McpResourceRead);
        assert_eq!(step.model_or_server, "mcp://weather-server");
        assert_eq!(
            step.response_json["error"],
            json!({"type": "-32002", "message": "not found"})
        );
        assert_eq!(mcp_side(&server), Some(("resources/read", false)));

        let sampling = span(
            "sampling/createMessage",
            SpanKind::Client,
            &json!({"mcp.method.name": "sampling/createMessage"}),
        );
        assert_eq!(
            step_for(&sampling, &PriceTable::builtin())
                .expect("step")
                .step
                .name,
            "sampling/createMessage (server request)"
        );
    }

    #[test]
    fn tools_become_tool_calls_and_agents_enclose_them() {
        let tool = span(
            "execute_tool lookup",
            SpanKind::Internal,
            &json!({"gen_ai.operation.name": "execute_tool", "gen_ai.tool.name": "lookup", "gen_ai.tool.call.id": "call_1", "gen_ai.tool.call.arguments": {"q": 1}}),
        );
        let step = step_for(&tool, &PriceTable::builtin()).expect("step").step;
        assert_eq!(
            (step.kind, step.name.as_str(), step.model_or_server.as_str()),
            (StepKind::ToolCall, "lookup", "tool://lookup")
        );
        assert_eq!(
            step.request_json,
            json!({"name": "lookup", "arguments": {"q": 1}})
        );
        assert_eq!(step.response_json["call_id"], json!("call_1"));

        let turn = span(
            "invoke_agent triage",
            SpanKind::Internal,
            &json!({
                "gen_ai.operation.name": "invoke_agent", "gen_ai.agent.name": "triage",
                "gen_ai.request.model": "gpt-4o",
                "gen_ai.usage.input_tokens": 7, "gen_ai.usage.output_tokens": 3
            }),
        );
        let SpanStep { step, same_call } =
            step_for(&turn, &PriceTable::builtin()).expect("agent step");
        assert_eq!(
            (step.kind, step.name.as_str(), step.model_or_server.as_str()),
            (StepKind::SubagentSpawn, "triage", "agent://triage")
        );
        assert_eq!(
            step.request_json,
            json!({"agent": "triage", "model": "gpt-4o"})
        );
        assert_eq!(
            step.response_json["usage"],
            json!({"input_tokens": 7, "output_tokens": 3})
        );
        assert_eq!(
            (
                step.input_tokens,
                step.output_tokens,
                step.cost_microdollars
            ),
            (0, 0, 0),
            "the calls under it carry the tokens"
        );
        assert_eq!(same_call.kind, StepKind::SubagentSpawn);

        for skipped in [
            json!({"gen_ai.operation.name": "create_agent", "gen_ai.agent.name": "triage"}),
            json!({"http.request.method": "POST"}),
        ] {
            assert!(
                step_for(
                    &span("x", SpanKind::Internal, &skipped),
                    &PriceTable::builtin()
                )
                .is_none()
            );
        }
    }
}
