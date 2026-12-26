//! Reading export bundles back into an archive: runs another archive exported, and forks that the
//! TypeScript and Python `ForkSession` made.

use std::collections::HashMap;

use rusqlite::{TransactionBehavior, params};
use serde::Deserialize;
use serde_json::Value;

use crate::{
    BUNDLE_FORMAT, BUNDLE_VERSION, SpanLink, StepInput, StepKind, StoredPayloads, TraceArchive,
    TraceFormatError, insert_step,
};

/// Both layouts of a bundle: version 1 wrote payloads in the steps, version 2 names them by digest.
#[derive(Deserialize)]
struct Bundle {
    format: String,
    version: u32,
    runs: Vec<BundledRun>,
    #[serde(default)]
    payloads: HashMap<String, Value>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BundledRun {
    run_id: String,
    agent_name: String,
    created_at_ms: i64,
    parent_run_id: Option<String>,
    fork_step_index: Option<u32>,
    steps: Vec<BundledStep>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BundledStep {
    step_index: u32,
    kind: StepKind,
    name: String,
    model_or_server: String,
    started_at_ms: i64,
    duration_ms: u32,
    ttft_ms: Option<u32>,
    input_tokens: u32,
    output_tokens: u32,
    cost_microdollars: u64,
    replayed_from_cassette: bool,
    parent_step_index: Option<u32>,
    // `Some(Null)` for a payload that is JSON `null`, `None` for one that is not there.
    #[serde(default, deserialize_with = "present")]
    request: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    response: Option<Value>,
    request_hash: Option<String>,
    response_hash: Option<String>,
}

fn present<'de, D: serde::Deserializer<'de>>(value: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(value).map(Some)
}

fn invalid(reason: String) -> TraceFormatError {
    TraceFormatError::InvalidBundle(reason)
}

impl TraceArchive {
    /// Adds every run of a bundle, or none, and returns their ids. Digests, cassette keys and outcomes are
    /// worked out from the payloads rather than taken from the bundle. A run the archive already has, and a
    /// fork whose parent is neither here nor in the bundle, are refused.
    pub fn import_bundle(&mut self, bundle: &[u8]) -> Result<Vec<String>, TraceFormatError> {
        let bundle: Bundle =
            serde_json::from_slice(bundle).map_err(|err| invalid(err.to_string()))?;
        if bundle.format != BUNDLE_FORMAT || !(1..=BUNDLE_VERSION).contains(&bundle.version) {
            return Err(invalid(format!(
                "format `{}` version {} is not a bundle this build reads",
                bundle.format, bundle.version
            )));
        }
        let mut runs = Vec::with_capacity(bundle.runs.len());
        for run in bundle.runs {
            let mut steps = Vec::with_capacity(run.steps.len());
            let linked = run
                .steps
                .iter()
                .any(|step| step.parent_step_index.is_some());
            for (expected, step) in run.steps.iter().enumerate() {
                let place = format!("run `{}`, step {expected}", run.run_id);
                if usize::try_from(step.step_index).ok() != Some(expected) {
                    return Err(invalid(format!("{place}: has index {}", step.step_index)));
                }
                let input = step
                    .to_input(&bundle.payloads, run.steps.len(), linked)
                    .map_err(|reason| invalid(format!("{place}: {reason}")))?;
                let stored = self.store_payloads(&input)?;
                steps.push((input, stored));
            }
            runs.push((run, steps));
        }

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut imported = Vec::with_capacity(runs.len());
        // Parents before their forks, in whatever order the bundle has them.
        while !runs.is_empty() {
            let mut waiting = Vec::new();
            let before = imported.len();
            for (run, steps) in runs {
                if insert_run(&tx, &run, &steps)? {
                    imported.push(run.run_id);
                } else {
                    waiting.push((run, steps));
                }
            }
            if imported.len() == before {
                let (run, _) = &waiting[0];
                return Err(invalid(format!(
                    "run `{}` is a fork of `{}`, which is neither in the archive nor in the bundle",
                    run.run_id,
                    run.parent_run_id.as_deref().unwrap_or_default()
                )));
            }
            runs = waiting;
        }
        tx.commit()?;
        Ok(imported)
    }
}

/// Inserts a run with its steps; `false` if its parent is not there yet.
fn insert_run(
    conn: &rusqlite::Connection,
    run: &BundledRun,
    steps: &[(StepInput, StoredPayloads)],
) -> Result<bool, TraceFormatError> {
    let count = |run_id: &str| -> Result<Option<i64>, TraceFormatError> {
        Ok(conn.query_row(
            "SELECT (SELECT COUNT(*) FROM steps WHERE run_id = ?1)
             WHERE EXISTS (SELECT 1 FROM runs WHERE run_id = ?1)
             UNION ALL SELECT NULL LIMIT 1",
            params![run_id],
            |r| r.get(0),
        )?)
    };
    if count(&run.run_id)?.is_some() {
        return Err(invalid(format!(
            "run `{}` is already in the archive",
            run.run_id
        )));
    }
    match (&run.parent_run_id, run.fork_step_index) {
        (None, None) => {}
        (Some(parent), Some(fork_step_index)) => {
            let Some(parent_steps) = count(parent)? else {
                return Ok(false);
            };
            if i64::from(fork_step_index) > parent_steps {
                return Err(TraceFormatError::ForkPastEnd {
                    run_id: parent.clone(),
                    steps: u32::try_from(parent_steps).unwrap_or(u32::MAX),
                    fork_step_index,
                });
            }
        }
        _ => {
            return Err(invalid(format!(
                "run `{}` names a parent or a fork step without the other",
                run.run_id
            )));
        }
    }
    conn.execute(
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
        insert_step(conn, &run.run_id, step.step_index, step, stored)?;
    }
    Ok(true)
}

impl BundledStep {
    /// `linked` when steps of the run name others they were made under: archives keep that as span ids,
    /// which a bundle does not hold, so steps get ones made from their index.
    fn to_input(
        &self,
        payloads: &HashMap<String, Value>,
        steps: usize,
        linked: bool,
    ) -> Result<StepInput, String> {
        let payload = |inline: &Option<Value>, digest: &Option<String>, what: &str| {
            inline
                .as_ref()
                .or_else(|| payloads.get(digest.as_ref()?))
                .cloned()
                .ok_or_else(|| format!("no {what}"))
        };
        let span_id = |index: u32| format!("{:016x}", u64::from(index) + 1);
        if let Some(parent) = self.parent_step_index
            && (parent == self.step_index || parent as usize >= steps)
        {
            return Err(format!("made under step {parent}, which cannot be"));
        }
        Ok(StepInput {
            step_index: self.step_index,
            kind: self.kind,
            name: self.name.clone(),
            model_or_server: self.model_or_server.clone(),
            started_at_ms: self.started_at_ms,
            duration_ms: self.duration_ms,
            ttft_ms: self.ttft_ms,
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cost_microdollars: self.cost_microdollars,
            replayed_from_cassette: self.replayed_from_cassette,
            request_json: payload(&self.request, &self.request_hash, "request")?,
            response_json: payload(&self.response, &self.response_hash, "response")?,
            span: SpanLink {
                span_id: linked.then(|| span_id(self.step_index)),
                parent_span_id: self.parent_step_index.map(span_id),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn step(index: u32, parent: Option<u32>) -> Value {
        json!({
            "stepIndex": index, "kind": "llm_completion", "name": "POST /v1/x", "modelOrServer": "m",
            "cassetteKey": "0123456789abcdef", "startedAtMs": 5, "durationMs": 1, "ttftMs": null,
            "inputTokens": 1, "outputTokens": 1, "costMicrodollars": 2, "replayedFromCassette": false,
            "parentStepIndex": parent, "request": {"b": index, "a": 1}, "response": null
        })
    }

    fn bundle(runs: &Value) -> Vec<u8> {
        serde_json::to_vec(&json!({"format": BUNDLE_FORMAT, "version": 1, "runs": runs}))
            .expect("JSON")
    }

    fn run(id: &str, parent: Option<(&str, u32)>, steps: &[Value]) -> Value {
        json!({
            "runId": id, "agentName": "a", "createdAtMs": 1, "parentRunId": parent.map(|p| p.0),
            "forkStepIndex": parent.map(|p| p.1), "steps": steps
        })
    }

    #[test]
    fn an_exported_archive_imports_as_it_was() {
        let mut first = TraceArchive::open_in_memory().expect("open");
        // The fork stands before its parent.
        let ids = first
            .import_bundle(&bundle(&json!([
                run("fork", Some(("root", 1)), &[step(0, None), step(1, None)]),
                run(
                    "root",
                    None,
                    &[step(0, None), step(1, Some(0)), step(2, Some(1))]
                ),
            ])))
            .expect("version 1");
        assert_eq!(ids, ["root", "fork"]);
        first.verify_integrity().expect("verifies");
        let outline = first.outline_run("root").expect("read").expect("root");
        assert_eq!(outline.steps[2].parent_step_index, Some(1));
        assert_eq!(outline.steps[0].cassette_key.len(), 64, "worked out anew");

        let mut second = TraceArchive::open_in_memory().expect("open");
        let exported = first.export_bundle().expect("export");
        second.import_bundle(&exported).expect("version 2");
        assert_eq!(second.export_bundle().expect("export"), exported);
    }

    #[test]
    fn a_bundle_is_imported_whole_or_not_at_all() {
        let mut archive = TraceArchive::open_in_memory().expect("open");
        archive
            .import_bundle(&bundle(&json!([run("here", None, &[step(0, None)])])))
            .expect("import");
        let mut bodiless = step(0, None);
        bodiless.as_object_mut().expect("step").remove("request");
        for (second, reason) in [
            (run("here", None, &[]), "already in the archive"),
            (run("x", Some(("gone", 0)), &[]), "neither in the archive"),
            (
                run("x", Some(("here", 2)), &[]),
                "cannot be forked at step 2",
            ),
            (run("x", None, &[step(1, None)]), "has index 1"),
            (run("x", None, &[step(0, Some(0))]), "made under step 0"),
            (run("x", None, &[step(0, Some(7))]), "made under step 7"),
            (run("x", None, &[bodiless]), "no request"),
            (json!({"runId": "x"}), "missing field"),
        ] {
            let runs = json!([run("fine", None, &[step(0, None)]), second]);
            let err = archive.import_bundle(&bundle(&runs)).expect_err(reason);
            assert!(err.to_string().contains(reason), "{reason}: {err}");
            assert_eq!(archive.summarize_runs().expect("runs").len(), 1);
        }
        let newer = json!({"format": BUNDLE_FORMAT, "version": 99, "runs": []});
        assert!(archive.import_bundle(newer.to_string().as_bytes()).is_err());
    }
}
