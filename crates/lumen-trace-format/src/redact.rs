//! Taking secrets out of payloads before they are stored.
//!
//! Prompts and tool results carry whatever the agent read: an `.env` file, a deploy log, a token pasted into a
//! chat. Keys of well-known services have formats that ordinary text does not, so those are found anywhere;
//! what else counts as secret, the user says with patterns and field names.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;

use regex::Regex;
use rusqlite::{TransactionBehavior, params};
use serde_json::Value;

use crate::{StepInput, TraceArchive, TraceFormatError, insert_step};

/// Formats of credentials: what a match is called, and the pattern. If it has a group, only the group is
/// secret.
const KNOWN: &[(&str, &str)] = &[
    ("anthropic-key", r"\bsk-ant-[A-Za-z0-9_-]{20,}"),
    ("openrouter-key", r"\bsk-or-v1-[0-9a-f]{32,}"),
    (
        "openai-key",
        r"\bsk-(?:proj-|svcacct-|admin-)?[A-Za-z0-9_-]*T3BlbkFJ[A-Za-z0-9_-]{16,}",
    ),
    ("google-key", r"\bAIza[A-Za-z0-9_-]{35}"),
    ("aws-access-key", r"\b(?:AKIA|ASIA)[A-Z2-7]{16}\b"),
    (
        "aws-secret-key",
        r#"(?i)aws_?secret_?access_?key["']?\s*[:=]\s*["']?([A-Za-z0-9/+]{40})\b"#,
    ),
    (
        "github-token",
        r"\b(?:gh[pousr]_[A-Za-z0-9]{36,}|github_pat_[A-Za-z0-9_]{60,})",
    ),
    ("gitlab-token", r"\bglpat-[A-Za-z0-9_-]{20,}"),
    ("slack-token", r"\bxox[abeoprs]-[A-Za-z0-9-]{20,}"),
    ("stripe-key", r"\b[rs]k_live_[A-Za-z0-9]{20,}"),
    ("npm-token", r"\bnpm_[A-Za-z0-9]{36}\b"),
    ("pypi-token", r"\bpypi-AgE[A-Za-z0-9_-]{50,}"),
    ("huggingface-token", r"\bhf_[A-Za-z0-9]{34,}"),
    (
        "jwt",
        r"\beyJ[A-Za-z0-9_-]{10,}\.eyJ[A-Za-z0-9_-]{10,}\.[A-Za-z0-9_-]{16,}",
    ),
    (
        "private-key",
        r"-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----[\s\S]*?(?:-----END (?:[A-Z0-9]+ )*PRIVATE KEY-----|\z)",
    ),
    (
        "bearer-token",
        r#"(?i)\bauthorization["']?\s*[:=]\s*["']?(?:bearer|basic)\s+([A-Za-z0-9._~+/=-]{16,})"#,
    ),
    (
        "url-key",
        r#"[?&](?:key|api_?key|access_token|token)=([^&\s"'\\]{16,})"#,
    ),
    (
        "url-password",
        r"\b[a-z][a-z0-9+.-]*://[^\s:/@]+:([^\s/@]{3,})@",
    ),
];

/// Replaces secrets in the text of payloads by `[redacted:NAME]`.
#[derive(Debug, Clone, Default)]
pub struct Redactor {
    patterns: Vec<(String, Regex)>,
    /// Lowercase names of object fields whose text is secret whatever it is.
    fields: BTreeSet<String>,
}

impl Redactor {
    /// Finds the credentials of well-known services.
    pub fn known() -> Self {
        let patterns = KNOWN
            .iter()
            .map(|(name, pattern)| {
                let regex = Regex::new(pattern).expect("a test compiles every pattern");
                ((*name).to_owned(), regex)
            })
            .collect();
        Self {
            patterns,
            fields: BTreeSet::new(),
        }
    }

    /// Changes nothing.
    pub fn none() -> Self {
        Self::default()
    }

    /// Also replaces what `pattern` matches, or what its first group does if it has one.
    pub fn add_pattern(&mut self, pattern: &str) -> Result<(), String> {
        let regex = Regex::new(pattern).map_err(|err| err.to_string())?;
        if regex.is_match("") {
            return Err(format!("`{pattern}` matches everywhere"));
        }
        self.patterns.push(("custom".to_owned(), regex));
        Ok(())
    }

    /// Also replaces the text in object fields of this name, in any case.
    pub fn add_field(&mut self, name: &str) {
        self.fields.insert(name.to_lowercase());
    }

    pub fn is_none(&self) -> bool {
        self.patterns.is_empty() && self.fields.is_empty()
    }

    /// Takes the secrets out of a step, and returns what kinds there were.
    pub fn redact_step(&self, step: &mut StepInput) -> BTreeSet<String> {
        let mut found = BTreeSet::new();
        if self.is_none() {
            return found;
        }
        // A resource's address is part of the step's name.
        self.redact_text(&mut step.name, &mut found);
        self.redact_value(&mut step.request_json, &mut found);
        // Deltas first: joined, they are what `text` holds.
        if let Some(events) = step
            .response_json
            .get_mut("events")
            .and_then(Value::as_array_mut)
        {
            self.redact_deltas(events, &mut found);
        }
        self.redact_value(&mut step.response_json, &mut found);
        found
    }

    /// Takes the secrets out of a request a client sends, the way they were taken out of the recorded one.
    pub fn redact_request(&self, request: &mut Value) {
        self.redact_value(request, &mut BTreeSet::new());
    }

    /// Takes the secrets out of a step's name.
    pub fn redact_name(&self, name: &mut String) {
        self.redact_text(name, &mut BTreeSet::new());
    }

    fn redact_value(&self, value: &mut Value, found: &mut BTreeSet<String>) {
        match value {
            Value::String(text) => self.redact_text(text, found),
            Value::Array(items) => {
                for item in items {
                    self.redact_value(item, found);
                }
            }
            Value::Object(fields) => {
                for (name, value) in fields.iter_mut() {
                    if let Value::String(text) = value
                        && !text.is_empty()
                        && !self.fields.is_empty()
                        && self.fields.contains(&name.to_lowercase())
                    {
                        "[redacted:field]".clone_into(text);
                        found.insert("field".to_owned());
                    } else {
                        self.redact_value(value, found);
                    }
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
        }
    }

    fn redact_text(&self, text: &mut String, found: &mut BTreeSet<String>) {
        for (place, name) in self.secrets(text).into_iter().rev() {
            text.replace_range(place, &format!("[redacted:{name}]"));
            found.insert(name.to_owned());
        }
        // Arguments of tool calls are JSON within a string, where fields have names too.
        if !self.fields.is_empty()
            && text.starts_with('{')
            && let Ok(mut inner @ Value::Object(_)) = serde_json::from_str::<Value>(text)
        {
            let mut in_fields = BTreeSet::new();
            self.redact_value(&mut inner, &mut in_fields);
            if !in_fields.is_empty() {
                *text = inner.to_string();
                found.extend(in_fields);
            }
        }
    }

    /// Where the secrets in `text` are, in order and without overlaps.
    fn secrets(&self, text: &str) -> Vec<(std::ops::Range<usize>, &str)> {
        let mut places: Vec<(std::ops::Range<usize>, &str)> = self
            .patterns
            .iter()
            .flat_map(|(name, regex)| {
                regex.captures_iter(text).filter_map(move |captures| {
                    let place = captures.get(1).or_else(|| captures.get(0))?.range();
                    (!text[place.clone()].starts_with("[redacted:"))
                        .then_some((place, name.as_str()))
                })
            })
            .collect();
        places.sort_by_key(|(place, _)| (place.start, std::cmp::Reverse(place.end)));
        let mut end = 0;
        places.retain(|(place, _)| {
            let apart = place.start >= end;
            if apart {
                end = place.end;
            }
            apart
        });
        places
    }

    /// Takes out secrets a model streamed in pieces. Strings that stand in the same place of successive
    /// events, for the same item, are parts of one text.
    fn redact_deltas(&self, events: &mut [Value], found: &mut BTreeSet<String>) {
        let mut texts: HashMap<String, Vec<&mut String>> = HashMap::new();
        for event in events {
            if let Some(data) = event.get_mut("data") {
                let mut place = String::new();
                collect_strings(data, &mut place, &mut texts);
            }
        }
        for parts in texts.into_values().filter(|parts| parts.len() > 1) {
            let whole: String = parts.iter().map(|part| part.as_str()).collect();
            let secrets = self.secrets(&whole);
            if secrets.is_empty() {
                continue;
            }
            let mut start = 0;
            for part in parts {
                let end = start + part.len();
                let mut kept = String::new();
                let mut at = start;
                for (place, name) in &secrets {
                    if place.end <= start || place.start >= end {
                        continue;
                    }
                    if place.start >= start {
                        kept.push_str(&whole[at..place.start]);
                        let _ = write!(kept, "[redacted:{name}]");
                    }
                    at = place.end.min(end);
                }
                kept.push_str(&whole[at..end]);
                *part = kept;
                start = end;
            }
            found.extend(secrets.iter().map(|(_, name)| (*name).to_owned()));
        }
    }
}

impl TraceArchive {
    /// Copies every run into `target`, an archive without any of them, leaving out what `redactor` finds, and
    /// returns how many steps held something of each kind. Digests and cassette keys are those of what is left.
    pub fn copy_redacting(
        &self,
        target: &mut TraceArchive,
        redactor: &Redactor,
    ) -> Result<BTreeMap<String, usize>, TraceFormatError> {
        let mut found: BTreeMap<String, usize> = BTreeMap::new();
        let mut runs = Vec::new();
        for summary in self.summarize_runs()? {
            let mut steps = Vec::new();
            for step in self.list_steps(&summary.metadata.run_id)? {
                let mut copy = StepInput {
                    step_index: step.step_index,
                    kind: step.kind,
                    name: step.name,
                    model_or_server: step.model_or_server,
                    started_at_ms: step.started_at_ms,
                    duration_ms: step.duration_ms,
                    ttft_ms: step.ttft_ms,
                    input_tokens: step.input_tokens,
                    output_tokens: step.output_tokens,
                    cost_microdollars: step.cost_microdollars,
                    replayed_from_cassette: step.replayed_from_cassette,
                    request_json: serde_json::from_slice(&self.json_payload(&step.request_hash)?)?,
                    response_json: serde_json::from_slice(
                        &self.json_payload(&step.response_hash)?,
                    )?,
                    span: step.span,
                };
                for kind in redactor.redact_step(&mut copy) {
                    *found.entry(kind).or_default() += 1;
                }
                let stored = target.store_payloads(&copy)?;
                // Payloads are in the target now; what is left of the step is small.
                copy.request_json = Value::Null;
                copy.response_json = Value::Null;
                steps.push((copy, stored));
            }
            runs.push((summary.metadata, steps));
        }
        let tx = target
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Runs may stand before the parents they refer to.
        tx.execute_batch("PRAGMA defer_foreign_keys = ON")?;
        for (run, steps) in &runs {
            tx.execute(
                "INSERT INTO runs (run_id, agent_name, created_at_ms, parent_run_id, fork_step_index)
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                params![
                    run.run_id,
                    run.agent_name,
                    run.created_at_ms,
                    run.parent_run_id,
                    run.fork_step_index
                ],
            )?;
            for (step, stored) in steps {
                insert_step(&tx, &run.run_id, step.step_index, step, stored)?;
            }
        }
        tx.commit()?;
        target.checkpoint_and_truncate()?;
        Ok(found)
    }
}

/// Files every string under `value` by its path, with the `index` of the objects on the way: providers number
/// the choices, blocks and tool calls whose deltas they interleave.
fn collect_strings<'v>(
    value: &'v mut Value,
    place: &mut String,
    texts: &mut HashMap<String, Vec<&'v mut String>>,
) {
    let len = place.len();
    match value {
        Value::String(text) => texts.entry(place.clone()).or_default().push(text),
        Value::Array(items) => {
            for item in items {
                place.push_str("[]");
                collect_strings(item, place, texts);
                place.truncate(len);
            }
        }
        Value::Object(fields) => {
            for key in ["index", "output_index", "content_index"] {
                if let Some(index) = fields.get(key).and_then(Value::as_u64) {
                    let _ = write!(place, "#{index}");
                }
            }
            let item = place.len();
            for (key, value) in fields.iter_mut() {
                place.push('.');
                place.push_str(key);
                collect_strings(value, place, texts);
                place.truncate(item);
            }
            place.truncate(len);
        }
        Value::Null | Value::Bool(_) | Value::Number(_) => {}
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{RunMetadata, SpanLink, StepKind};

    /// Made-up credentials of every known format, put together here so that no scanner takes them for real.
    fn samples() -> Vec<(&'static str, String)> {
        let a = |n: usize| "a1B2".repeat(n.div_ceil(4))[..n].to_owned();
        vec![
            ("anthropic-key", format!("sk-ant-api03-{}", a(80))),
            ("openrouter-key", format!("sk-or-v1-{}", "0f".repeat(32))),
            ("openai-key", format!("sk-proj-{}T3BlbkFJ{}", a(20), a(20))),
            ("google-key", format!("AIza{}", a(35))),
            ("aws-access-key", format!("AKIA{}", "ABCD2345".repeat(2))),
            ("github-token", format!("ghp_{}", a(36))),
            ("github-token", format!("github_pat_{}", a(70))),
            ("gitlab-token", format!("glpat-{}", a(20))),
            (
                "slack-token",
                format!("xoxb-{}", "123456789012-".repeat(2) + &a(20)),
            ),
            ("stripe-key", format!("sk_live_{}", a(24))),
            ("npm-token", format!("npm_{}", a(36))),
            ("pypi-token", format!("pypi-AgE{}", a(60))),
            ("huggingface-token", format!("hf_{}", a(34))),
            ("jwt", format!("eyJ{}.eyJ{}.{}", a(20), a(30), a(43))),
            (
                "private-key",
                format!(
                    "-----BEGIN RSA PRIVATE KEY-----\n{}\n-----END RSA PRIVATE KEY-----",
                    a(64)
                ),
            ),
        ]
    }

    fn step(request: Value, response: Value) -> StepInput {
        StepInput {
            step_index: 0,
            kind: StepKind::LlmCompletion,
            name: "POST /v1/messages".to_owned(),
            model_or_server: "m".to_owned(),
            started_at_ms: 0,
            duration_ms: 1,
            ttft_ms: None,
            input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            replayed_from_cassette: false,
            request_json: request,
            response_json: response,
            span: SpanLink::default(),
        }
    }

    #[test]
    fn known_credentials_are_taken_out_wherever_they_stand() {
        let redactor = Redactor::known();
        for (kind, secret) in samples() {
            for text in [
                secret.clone(),
                format!("KEY={secret}\nNEXT=1"),
                format!("use \"{secret}\", then stop."),
            ] {
                let mut step = step(
                    json!({"messages": [{"content": text}]}),
                    json!({"text": text}),
                );
                let found = redactor.redact_step(&mut step);
                assert_eq!(found, BTreeSet::from([kind.to_owned()]), "{text}");
                let expected = text.replace(&secret, &format!("[redacted:{kind}]"));
                assert_eq!(step.request_json["messages"][0]["content"], expected);
                assert_eq!(step.response_json["text"], expected);
                assert!(redactor.redact_step(&mut step).is_empty(), "once is enough");
            }
        }
    }

    #[test]
    fn only_the_secret_part_of_a_setting_is_taken_out() {
        let secret = "wJalrXUtnFEMIK7MDENGbPxRfiCYEXAMPLEKEY12";
        for (text, expected) in [
            (
                format!("aws_secret_access_key = {secret}"),
                "aws_secret_access_key = [redacted:aws-secret-key]",
            ),
            (
                "curl -H 'Authorization: Bearer abcdef0123456789abcdef'".to_owned(),
                "curl -H 'Authorization: Bearer [redacted:bearer-token]'",
            ),
            (
                "postgres://app:hunter22@db:5432/x".to_owned(),
                "postgres://app:[redacted:url-password]@db:5432/x",
            ),
            (
                "https://x.test/v1?alt=sse&key=0123456789abcdef0123&b=1".to_owned(),
                "https://x.test/v1?alt=sse&key=[redacted:url-key]&b=1",
            ),
        ] {
            let mut request = json!(text);
            Redactor::known().redact_request(&mut request);
            assert_eq!(request, expected);
        }
    }

    #[test]
    fn ordinary_text_is_left_alone() {
        for text in [
            "sk-learn and task-ant-farm",
            "the api key goes in OPENAI_API_KEY=sk-...",
            "sha256 9900e395cac67ad6b3d1a2eac82ec6efc2be35fe3a14297bd8235d0cd5427e6d",
            "commit 7add678, id 550e8400-e29b-41d4-a716-446655440000",
            "see https://example.com:8080/a@b?token=short",
            "Authorization: Bearer <token>",
            "-----BEGIN CERTIFICATE-----",
            "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk",
        ] {
            let mut request = json!(text);
            Redactor::known().redact_request(&mut request);
            assert_eq!(request, text);
        }
    }

    #[test]
    fn secrets_streamed_in_pieces_are_taken_out_of_every_piece() {
        let (_, secret) = samples().swap_remove(0);
        let whole = format!("The key is {secret}, ok?");
        for size in [1, 3, 7, 40, 200] {
            let chars: Vec<char> = whole.chars().collect();
            let pieces: Vec<String> = chars.chunks(size).map(|c| c.iter().collect()).collect();
            // Two choices answer at once, piece by piece.
            let events: Vec<Value> = pieces
                .iter()
                .flat_map(|piece| {
                    [0, 1].map(|index| json!({"data": {"choices": [{"index": index, "delta": {"content": piece}}]}}))
                })
                .collect();
            let mut step = step(json!({}), json!({"text": whole, "events": events}));
            let found = Redactor::known().redact_step(&mut step);
            assert_eq!(found, BTreeSet::from(["anthropic-key".to_owned()]));
            let joined = |index: u64| -> String {
                step.response_json["events"]
                    .as_array()
                    .expect("events")
                    .iter()
                    .map(|event| &event["data"]["choices"][0])
                    .filter(|choice| choice["index"] == index)
                    .map(|choice| choice["delta"]["content"].as_str().expect("text"))
                    .collect()
            };
            assert_eq!(
                joined(0),
                "The key is [redacted:anthropic-key], ok?",
                "{size}"
            );
            assert_eq!(joined(1), joined(0));
            assert_eq!(step.response_json["text"], joined(0));
        }
    }

    #[test]
    fn users_add_patterns_and_fields() {
        let mut redactor = Redactor::none();
        redactor.add_pattern(r"ACME-(\d+)").expect("pattern");
        redactor.add_field("Password");
        let mut request = json!({
            "text": "ticket ACME-1234",
            "password": "hunter2",
            "schema": {"password": {"type": "string"}},
            "arguments": "{\"user\":\"a\",\"password\":\"hunter2\"}"
        });
        redactor.redact_request(&mut request);
        assert_eq!(
            request,
            json!({
                "text": "ticket ACME-[redacted:custom]",
                "password": "[redacted:field]",
                "schema": {"password": {"type": "string"}},
                "arguments": "{\"user\":\"a\",\"password\":\"[redacted:field]\"}"
            })
        );
        assert!(redactor.add_pattern("(").is_err());
        assert!(
            redactor.add_pattern("a*").is_err(),
            "would match everywhere"
        );
    }

    #[test]
    fn an_archive_is_copied_without_its_secrets() {
        let (_, secret) = samples().swap_remove(0);
        let mut archive = TraceArchive::open_in_memory().expect("open");
        archive
            .create_run(&RunMetadata {
                run_id: "r".to_owned(),
                agent_name: "a".to_owned(),
                created_at_ms: 0,
                parent_run_id: None,
                fork_step_index: None,
            })
            .expect("run");
        // Long enough to be stored in chunks.
        let long = format!(
            "{}{secret}{}",
            "before ".repeat(4_000),
            " after".repeat(4_000)
        );
        archive
            .append_step("r", &step(json!({"long": long}), json!({"text": "fine"})))
            .expect("step");
        archive.fork_run("r", "fork", 1, 1).expect("fork");
        let mut copy = TraceArchive::open_in_memory().expect("open");
        let found = archive
            .copy_redacting(&mut copy, &Redactor::known())
            .expect("copy");
        assert_eq!(found, BTreeMap::from([("anthropic-key".to_owned(), 2)]));
        copy.verify_integrity()
            .expect("keys are those of the new requests");
        let exported = String::from_utf8(copy.export_bundle().expect("export")).expect("text");
        assert!(!exported.contains(&secret));
        assert!(exported.contains("[redacted:anthropic-key]"));
        assert_eq!(copy.summarize_runs().expect("runs").len(), 2);
    }
}
