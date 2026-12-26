//! Decoding OTLP/HTTP trace exports (`POST /v1/traces`) in either encoding the protocol defines:
//! binary protobuf (`application/x-protobuf`) and JSON (`application/json`), optionally gzip-compressed.
//!
//! Both decode into the same [`Span`] list; attribute values become JSON values (integers as numbers,
//! byte strings as base64 text) so the GenAI mapping reads one shape.

use std::io::Read as _;
use std::sync::Arc;

use serde_json::{Map, Number, Value};

/// A span as exported, flattened out of its resource and scope.
#[derive(Debug, Clone, PartialEq)]
pub struct Span {
    /// Lowercase hex, as W3C trace context writes it; empty when absent.
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub name: String,
    pub kind: SpanKind,
    pub start_unix_nano: u64,
    pub end_unix_nano: u64,
    pub attributes: Map<String, Value>,
    pub events: Vec<Event>,
    /// `0` unset, `1` ok, `2` error.
    pub status_code: i32,
    pub status_message: String,
    /// The attributes of the resource that produced the span (`service.name`, ...).
    pub resource: Arc<Map<String, Value>>,
    /// The instrumentation scope's name (`opentelemetry.instrumentation.openai_v2`, ...).
    pub scope: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub name: String,
    pub time_unix_nano: u64,
    pub attributes: Map<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanKind {
    Unspecified,
    Internal,
    Server,
    Client,
    Producer,
    Consumer,
}

impl SpanKind {
    fn from_number(number: i64) -> Self {
        match number {
            1 => Self::Internal,
            2 => Self::Server,
            3 => Self::Client,
            4 => Self::Producer,
            5 => Self::Consumer,
            _ => Self::Unspecified,
        }
    }

    fn from_name(name: &str) -> Self {
        match name.trim_start_matches("SPAN_KIND_") {
            "INTERNAL" => Self::Internal,
            "SERVER" => Self::Server,
            "CLIENT" => Self::Client,
            "PRODUCER" => Self::Producer,
            "CONSUMER" => Self::Consumer,
            _ => Self::Unspecified,
        }
    }
}

impl Span {
    pub fn attr(&self, key: &str) -> Option<&Value> {
        self.attributes.get(key)
    }

    pub fn attr_str(&self, key: &str) -> Option<&str> {
        self.attributes
            .get(key)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    }

    pub fn start_ms(&self) -> i64 {
        (self.start_unix_nano / 1_000_000) as i64
    }

    pub fn duration_ms(&self) -> u32 {
        u32::try_from(self.end_unix_nano.saturating_sub(self.start_unix_nano) / 1_000_000)
            .unwrap_or(u32::MAX)
    }
}

/// Undoes `Content-Encoding`: `gzip`, `deflate`, `zstd` or none. The inflated body may be at most `limit`
/// bytes.
pub fn decode_content_encoding(
    encoding: Option<&str>,
    body: &[u8],
    limit: usize,
) -> Result<Vec<u8>, String> {
    match encoding.map(str::trim) {
        None | Some("" | "identity") => Ok(body.to_vec()),
        Some(encoding) => {
            let encoding = encoding.to_ascii_lowercase();
            let decoder: Box<dyn std::io::Read + '_> = match encoding.as_str() {
                "gzip" | "x-gzip" => Box::new(flate2::read::MultiGzDecoder::new(body)),
                "deflate" => Box::new(flate2::read::ZlibDecoder::new(body)),
                "zstd" => Box::new(
                    ruzstd::decoding::StreamingDecoder::new(body)
                        .map_err(|err| format!("the zstd body is corrupt: {err}"))?,
                ),
                other => return Err(format!("unsupported Content-Encoding `{other}`")),
            };
            let mut inflated = Vec::new();
            decoder
                .take(limit as u64 + 1)
                .read_to_end(&mut inflated)
                .map_err(|err| format!("the {encoding} body is corrupt: {err}"))?;
            if inflated.len() > limit {
                return Err(format!("the inflated body exceeds {limit} bytes"));
            }
            Ok(inflated)
        }
    }
}

// --- Protobuf -------------------------------------------------------------------------------------------

/// The messages of `opentelemetry/proto/collector/trace/v1/trace_service.proto` and the parts of
/// `trace/v1/trace.proto` and `common/v1/common.proto` the receiver reads; fields it does not read are
/// skipped by the decoder like any unknown field.
#[allow(clippy::struct_field_names, clippy::enum_variant_names)]
mod pb {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ExportTraceServiceRequest {
        #[prost(message, repeated, tag = "1")]
        pub resource_spans: Vec<ResourceSpans>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ResourceSpans {
        #[prost(message, optional, tag = "1")]
        pub resource: Option<Resource>,
        #[prost(message, repeated, tag = "2")]
        pub scope_spans: Vec<ScopeSpans>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Resource {
        #[prost(message, repeated, tag = "1")]
        pub attributes: Vec<KeyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ScopeSpans {
        #[prost(message, optional, tag = "1")]
        pub scope: Option<InstrumentationScope>,
        #[prost(message, repeated, tag = "2")]
        pub spans: Vec<Span>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct InstrumentationScope {
        #[prost(string, tag = "1")]
        pub name: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Span {
        #[prost(bytes = "vec", tag = "1")]
        pub trace_id: Vec<u8>,
        #[prost(bytes = "vec", tag = "2")]
        pub span_id: Vec<u8>,
        #[prost(bytes = "vec", tag = "4")]
        pub parent_span_id: Vec<u8>,
        #[prost(string, tag = "5")]
        pub name: String,
        #[prost(int32, tag = "6")]
        pub kind: i32,
        #[prost(fixed64, tag = "7")]
        pub start_time_unix_nano: u64,
        #[prost(fixed64, tag = "8")]
        pub end_time_unix_nano: u64,
        #[prost(message, repeated, tag = "9")]
        pub attributes: Vec<KeyValue>,
        #[prost(message, repeated, tag = "11")]
        pub events: Vec<Event>,
        #[prost(message, optional, tag = "15")]
        pub status: Option<Status>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Event {
        #[prost(fixed64, tag = "1")]
        pub time_unix_nano: u64,
        #[prost(string, tag = "2")]
        pub name: String,
        #[prost(message, repeated, tag = "3")]
        pub attributes: Vec<KeyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Status {
        #[prost(string, tag = "2")]
        pub message: String,
        #[prost(int32, tag = "3")]
        pub code: i32,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct KeyValue {
        #[prost(string, tag = "1")]
        pub key: String,
        #[prost(message, optional, tag = "2")]
        pub value: Option<AnyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct AnyValue {
        #[prost(oneof = "any_value::Value", tags = "1, 2, 3, 4, 5, 6, 7")]
        pub value: Option<any_value::Value>,
    }

    pub mod any_value {
        #[derive(Clone, PartialEq, prost::Oneof)]
        pub enum Value {
            #[prost(string, tag = "1")]
            StringValue(String),
            #[prost(bool, tag = "2")]
            BoolValue(bool),
            #[prost(int64, tag = "3")]
            IntValue(i64),
            #[prost(double, tag = "4")]
            DoubleValue(f64),
            #[prost(message, tag = "5")]
            ArrayValue(super::ArrayValue),
            #[prost(message, tag = "6")]
            KvlistValue(super::KeyValueList),
            #[prost(bytes, tag = "7")]
            BytesValue(Vec<u8>),
        }
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct ArrayValue {
        #[prost(message, repeated, tag = "1")]
        pub values: Vec<AnyValue>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct KeyValueList {
        #[prost(message, repeated, tag = "1")]
        pub values: Vec<KeyValue>,
    }

    /// `google.rpc.Status`, the body of an OTLP/HTTP error response.
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct RpcStatus {
        #[prost(int32, tag = "1")]
        pub code: i32,
        #[prost(string, tag = "2")]
        pub message: String,
    }
}

/// Decodes a binary protobuf `ExportTraceServiceRequest`.
pub fn decode_protobuf(body: &[u8]) -> Result<Vec<Span>, String> {
    use prost::Message as _;
    let request = pb::ExportTraceServiceRequest::decode(body)
        .map_err(|err| format!("not an OTLP ExportTraceServiceRequest: {err}"))?;
    let mut spans = Vec::new();
    for resource_spans in request.resource_spans {
        let resource = Arc::new(pb_attributes(
            resource_spans.resource.map_or_default(|r| r.attributes),
        ));
        for scope_spans in resource_spans.scope_spans {
            let scope = scope_spans.scope.map_or_default(|s| s.name);
            for span in scope_spans.spans {
                let status = span.status.unwrap_or_default();
                spans.push(Span {
                    trace_id: hex(&span.trace_id),
                    span_id: hex(&span.span_id),
                    parent_span_id: hex(&span.parent_span_id),
                    name: span.name,
                    kind: SpanKind::from_number(i64::from(span.kind)),
                    start_unix_nano: span.start_time_unix_nano,
                    end_unix_nano: span.end_time_unix_nano,
                    attributes: pb_attributes(span.attributes),
                    events: span
                        .events
                        .into_iter()
                        .map(|event| Event {
                            name: event.name,
                            time_unix_nano: event.time_unix_nano,
                            attributes: pb_attributes(event.attributes),
                        })
                        .collect(),
                    status_code: status.code,
                    status_message: status.message,
                    resource: Arc::clone(&resource),
                    scope: scope.clone(),
                });
            }
        }
    }
    Ok(spans)
}

/// The protobuf `google.rpc.Status` body of an error response.
pub fn protobuf_error(code: i32, message: &str) -> Vec<u8> {
    use prost::Message as _;
    pb::RpcStatus {
        code,
        message: message.to_owned(),
    }
    .encode_to_vec()
}

fn pb_attributes(attributes: Vec<pb::KeyValue>) -> Map<String, Value> {
    attributes
        .into_iter()
        .map(|kv| (kv.key, kv.value.map_or(Value::Null, pb_value)))
        .collect()
}

fn pb_value(value: pb::AnyValue) -> Value {
    use pb::any_value::Value as V;
    match value.value {
        None => Value::Null,
        Some(V::StringValue(s)) => Value::String(s),
        Some(V::BoolValue(b)) => Value::Bool(b),
        Some(V::IntValue(i)) => Value::from(i),
        Some(V::DoubleValue(d)) => Number::from_f64(d).map_or(Value::Null, Value::Number),
        Some(V::ArrayValue(array)) => {
            Value::Array(array.values.into_iter().map(pb_value).collect())
        }
        Some(V::KvlistValue(list)) => Value::Object(pb_attributes(list.values)),
        Some(V::BytesValue(bytes)) => Value::String(base64(&bytes)),
    }
}

// --- JSON -----------------------------------------------------------------------------------------------

/// Decodes an OTLP/JSON `ExportTraceServiceRequest`. Field names may be lowerCamelCase (as the
/// specification writes them) or the protobuf's snake_case; 64-bit integers may be strings or numbers;
/// enums may be numbers or names.
pub fn decode_json(body: &[u8]) -> Result<Vec<Span>, String> {
    let request: Value = serde_json::from_slice(body)
        .map_err(|err| format!("not an OTLP/JSON ExportTraceServiceRequest: {err}"))?;
    let mut spans = Vec::new();
    for resource_spans in list(&request, "resourceSpans", "resource_spans") {
        let resource = Arc::new(json_attributes(
            field(resource_spans, "resource", "resource")
                .and_then(|r| field(r, "attributes", "attributes")),
        ));
        for scope_spans in list(resource_spans, "scopeSpans", "scope_spans") {
            let scope = field(scope_spans, "scope", "scope")
                .and_then(|s| s.get("name"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned();
            for span in list(scope_spans, "spans", "spans") {
                let status = field(span, "status", "status");
                spans.push(Span {
                    trace_id: json_id(span, "traceId", "trace_id"),
                    span_id: json_id(span, "spanId", "span_id"),
                    parent_span_id: json_id(span, "parentSpanId", "parent_span_id"),
                    name: text(span, "name", "name"),
                    kind: field(span, "kind", "kind").map_or(SpanKind::Unspecified, |kind| {
                        kind.as_str().map_or_else(
                            || SpanKind::from_number(integer(kind).unwrap_or(0)),
                            SpanKind::from_name,
                        )
                    }),
                    start_unix_nano: nanos(span, "startTimeUnixNano", "start_time_unix_nano")?,
                    end_unix_nano: nanos(span, "endTimeUnixNano", "end_time_unix_nano")?,
                    attributes: json_attributes(field(span, "attributes", "attributes")),
                    events: list(span, "events", "events")
                        .map(|event| {
                            Ok(Event {
                                name: text(event, "name", "name"),
                                time_unix_nano: nanos(event, "timeUnixNano", "time_unix_nano")?,
                                attributes: json_attributes(field(
                                    event,
                                    "attributes",
                                    "attributes",
                                )),
                            })
                        })
                        .collect::<Result<_, String>>()?,
                    status_code: status.and_then(|s| s.get("code")).map_or(0, |code| {
                        match code.as_str() {
                            Some(name) => match name.trim_start_matches("STATUS_CODE_") {
                                "OK" => 1,
                                "ERROR" => 2,
                                _ => 0,
                            },
                            None => integer(code).unwrap_or(0) as i32,
                        }
                    }),
                    status_message: status
                        .map_or_else(String::new, |s| text(s, "message", "message")),
                    resource: Arc::clone(&resource),
                    scope: scope.clone(),
                });
            }
        }
    }
    Ok(spans)
}

fn field<'v>(object: &'v Value, camel: &str, snake: &str) -> Option<&'v Value> {
    object
        .get(camel)
        .or_else(|| object.get(snake))
        .filter(|v| !v.is_null())
}

fn list<'v>(object: &'v Value, camel: &str, snake: &str) -> impl Iterator<Item = &'v Value> {
    field(object, camel, snake)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

fn text(object: &Value, camel: &str, snake: &str) -> String {
    field(object, camel, snake)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

/// Trace and span ids are hex in OTLP/JSON; some exporters send base64 (the protobuf JSON mapping's
/// default for bytes), which is recognized by its length.
fn json_id(object: &Value, camel: &str, snake: &str) -> String {
    let id = text(object, camel, snake);
    let is_hex = id.bytes().all(|b| b.is_ascii_hexdigit());
    if is_hex {
        return id.to_ascii_lowercase();
    }
    unbase64(&id).map_or(id, |bytes| hex(&bytes))
}

fn integer(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().map(|u| u as i64))
        .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
}

fn nanos(object: &Value, camel: &str, snake: &str) -> Result<u64, String> {
    match field(object, camel, snake) {
        None => Ok(0),
        Some(value) => value
            .as_u64()
            .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
            .ok_or_else(|| format!("`{camel}` must be an unsigned 64-bit integer")),
    }
}

fn json_attributes(attributes: Option<&Value>) -> Map<String, Value> {
    attributes
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|kv| {
            let key = kv.get("key")?.as_str()?.to_owned();
            Some((key, kv.get("value").map_or(Value::Null, json_value)))
        })
        .collect()
}

fn json_value(value: &Value) -> Value {
    let pick = |camel: &str, snake: &str| field(value, camel, snake);
    if let Some(s) = pick("stringValue", "string_value") {
        return s.clone();
    }
    if let Some(b) = pick("boolValue", "bool_value") {
        return b.clone();
    }
    if let Some(i) = pick("intValue", "int_value") {
        return integer(i).map_or(Value::Null, Value::from);
    }
    if let Some(d) = pick("doubleValue", "double_value") {
        return d
            .as_f64()
            .or_else(|| d.as_str().and_then(|s| s.parse().ok()))
            .and_then(Number::from_f64)
            .map_or(Value::Null, Value::Number);
    }
    if let Some(array) = pick("arrayValue", "array_value") {
        return Value::Array(list(array, "values", "values").map(json_value).collect());
    }
    if let Some(kvlist) = pick("kvlistValue", "kvlist_value") {
        return Value::Object(json_attributes(field(kvlist, "values", "values")));
    }
    if let Some(bytes) = pick("bytesValue", "bytes_value") {
        return bytes.clone();
    }
    Value::Null
}

// --- Encodings ------------------------------------------------------------------------------------------

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn base64(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0_u32, |n, (i, b)| n | (u32::from(*b) << (16 - 8 * i)));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(BASE64[(n >> (18 - 6 * i)) as usize & 63]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

fn unbase64(text: &str) -> Option<Vec<u8>> {
    let digits: Vec<u8> = text
        .trim_end_matches('=')
        .bytes()
        .map(|c| match c {
            b'-' => Some(62),
            b'_' => Some(63),
            _ => BASE64.iter().position(|&d| d == c).map(|p| p as u8),
        })
        .collect::<Option<_>>()?;
    if digits.len() % 4 == 1 {
        return None;
    }
    let mut out = Vec::with_capacity(digits.len() * 3 / 4);
    for chunk in digits.chunks(4) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0_u32, |n, (i, d)| n | (u32::from(*d) << (18 - 6 * i)));
        for i in 0..chunk.len() - 1 {
            out.push((n >> (16 - 8 * i)) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use prost::Message as _;
    use serde_json::json;

    use super::*;

    fn kv(key: &str, value: pb::any_value::Value) -> pb::KeyValue {
        pb::KeyValue {
            key: key.to_owned(),
            value: Some(pb::AnyValue { value: Some(value) }),
        }
    }

    #[test]
    fn protobuf_and_json_exports_decode_to_the_same_spans() {
        use pb::any_value::Value as V;
        let request = pb::ExportTraceServiceRequest {
            resource_spans: vec![pb::ResourceSpans {
                resource: Some(pb::Resource {
                    attributes: vec![kv("service.name", V::StringValue("agent".to_owned()))],
                }),
                scope_spans: vec![pb::ScopeSpans {
                    scope: Some(pb::InstrumentationScope {
                        name: "genai".to_owned(),
                    }),
                    spans: vec![pb::Span {
                        trace_id: vec![0xab; 16],
                        span_id: vec![1, 2, 3, 4, 5, 6, 7, 8],
                        parent_span_id: Vec::new(),
                        name: "chat gpt-4o".to_owned(),
                        kind: 3,
                        start_time_unix_nano: 1_700_000_000_123_456_789,
                        end_time_unix_nano: 1_700_000_001_123_456_789,
                        attributes: vec![
                            kv("gen_ai.request.model", V::StringValue("gpt-4o".to_owned())),
                            kv("gen_ai.usage.input_tokens", V::IntValue(12)),
                            kv("gen_ai.request.temperature", V::DoubleValue(0.5)),
                            kv("flag", V::BoolValue(true)),
                            kv("raw", V::BytesValue(b"hi!?".to_vec())),
                            kv(
                                "gen_ai.response.finish_reasons",
                                V::ArrayValue(pb::ArrayValue {
                                    values: vec![pb::AnyValue {
                                        value: Some(V::StringValue("stop".to_owned())),
                                    }],
                                }),
                            ),
                            kv(
                                "nested",
                                V::KvlistValue(pb::KeyValueList {
                                    values: vec![kv("a", V::IntValue(1))],
                                }),
                            ),
                        ],
                        events: vec![pb::Event {
                            time_unix_nano: 1_700_000_000_500_000_000,
                            name: "gen_ai.client.inference.operation.details".to_owned(),
                            attributes: vec![kv(
                                "gen_ai.output.messages",
                                V::StringValue("[]".to_owned()),
                            )],
                        }],
                        status: Some(pb::Status {
                            message: "boom".to_owned(),
                            code: 2,
                        }),
                    }],
                }],
            }],
        };
        let from_protobuf = decode_protobuf(&request.encode_to_vec()).expect("protobuf");

        let json = json!({"resourceSpans": [{
            "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "agent"}}]},
            "scopeSpans": [{
                "scope": {"name": "genai"},
                "spans": [{
                    "traceId": "ABABABABABABABABABABABABABABABAB",
                    "spanId": "0102030405060708",
                    "parentSpanId": "",
                    "name": "chat gpt-4o",
                    "kind": "SPAN_KIND_CLIENT",
                    "startTimeUnixNano": "1700000000123456789",
                    "endTimeUnixNano": 1_700_000_001_123_456_789_u64,
                    "attributes": [
                        {"key": "gen_ai.request.model", "value": {"stringValue": "gpt-4o"}},
                        {"key": "gen_ai.usage.input_tokens", "value": {"intValue": "12"}},
                        {"key": "gen_ai.request.temperature", "value": {"doubleValue": 0.5}},
                        {"key": "flag", "value": {"boolValue": true}},
                        {"key": "raw", "value": {"bytesValue": "aGkhPw=="}},
                        {"key": "gen_ai.response.finish_reasons", "value": {"arrayValue": {"values": [{"stringValue": "stop"}]}}},
                        {"key": "nested", "value": {"kvlistValue": {"values": [{"key": "a", "value": {"intValue": 1}}]}}}
                    ],
                    "events": [{
                        "time_unix_nano": "1700000000500000000",
                        "name": "gen_ai.client.inference.operation.details",
                        "attributes": [{"key": "gen_ai.output.messages", "value": {"string_value": "[]"}}]
                    }],
                    "status": {"code": "STATUS_CODE_ERROR", "message": "boom"}
                }]
            }]
        }]});
        let from_json = decode_json(json.to_string().as_bytes()).expect("json");
        assert_eq!(from_protobuf, from_json);
        let span = &from_json[0];
        assert_eq!(span.trace_id, "ab".repeat(16));
        assert_eq!(span.kind, SpanKind::Client);
        assert_eq!(span.start_ms(), 1_700_000_000_123);
        assert_eq!(span.duration_ms(), 1_000);
        assert_eq!(span.attr("gen_ai.usage.input_tokens"), Some(&json!(12)));
        assert_eq!(span.attr("nested"), Some(&json!({"a": 1})));
        assert_eq!(span.resource.get("service.name"), Some(&json!("agent")));
        assert_eq!(span.status_code, 2);
    }

    #[test]
    fn base64_ids_and_bad_bodies() {
        let spans = decode_json(
            br#"{"resource_spans":[{"scope_spans":[{"spans":[{"trace_id":"q6urq6urq6urq6urq6urqw==","span_id":"AQIDBAUGBwg=","kind":2}]}]}]}"#,
        )
        .expect("json");
        assert_eq!(spans[0].trace_id, "ab".repeat(16));
        assert_eq!(spans[0].span_id, "0102030405060708");
        assert_eq!(spans[0].kind, SpanKind::Server);
        assert!(decode_json(b"[").is_err());
        assert!(decode_protobuf(&[0x0a, 0xff]).is_err());
        assert!(
            decode_json(
                br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"startTimeUnixNano":"x"}]}]}]}"#
            )
            .is_err()
        );
        assert_eq!(decode_json(b"{}").expect("empty"), Vec::new());
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(unbase64("Zm8").as_deref(), Some(&b"fo"[..]));
    }

    #[test]
    fn gzip_bodies_are_inflated_within_a_limit() {
        use std::io::Write as _;
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&[b'a'; 1000]).expect("write");
        let compressed = gz.finish().expect("finish");
        assert_eq!(
            decode_content_encoding(Some("gzip"), &compressed, 1000)
                .expect("inflate")
                .len(),
            1000
        );
        assert!(decode_content_encoding(Some("gzip"), &compressed, 999).is_err());
        assert!(decode_content_encoding(Some("gzip"), b"not gzip", 10).is_err());
        assert!(decode_content_encoding(Some("br"), b"x", 10).is_err());
        assert_eq!(
            decode_content_encoding(None, b"x", 10).expect("identity"),
            b"x"
        );
    }
}
