//! `lumen-trace show` and `lumen-trace diff`: reading runs in the terminal.

use std::fmt::Write as _;

use lumen_trace_format::{RunOutline, StepOutcome, StepOutline, TraceArchive, TraceFormatError};
use serde_json::{Value, json};

/// Longest answer text printed of a step in a listing, in characters.
const EXCERPT: usize = 72;

/// The steps of a run, one line each, those made by an agent below its turn.
pub fn list(store: &TraceArchive, run: &RunOutline) -> Result<String, TraceFormatError> {
    let mut out = format!(
        "{} ({}): {} steps\n",
        run.run_id,
        run.agent_name,
        run.steps.len()
    );
    for step in &run.steps {
        let indent = "  ".repeat(depth(run, step));
        let _ = write!(
            out,
            "{:>4}  {indent}{} ({}) {} ms",
            step.step_index, step.name, step.model_or_server, step.duration_ms
        );
        if step.input_tokens + step.output_tokens > 0 {
            let _ = write!(out, ", {}/{} tok", step.input_tokens, step.output_tokens);
        }
        if step.cost_microdollars > 0 {
            let _ = write!(out, ", {}", dollars(step.cost_microdollars as f64));
        }
        if step.replayed_from_cassette {
            out.push_str(", cassette");
        }
        if let Some(outcome) = step.outcome.filter(|o| *o != StepOutcome::Ok) {
            let _ = write!(out, ", {}", outcome.as_str().to_uppercase());
        }
        out.push('\n');
        if let Some(text) = answer_text(&payload(store, &step.response_hash)?) {
            let _ = writeln!(out, "      {indent}{}", excerpt(&text));
        }
    }
    Ok(out)
}

/// One step whole: what is known of it, its request and its response.
pub fn step(
    store: &TraceArchive,
    run: &RunOutline,
    index: u32,
) -> Result<Option<Value>, TraceFormatError> {
    let Some(step) = run.steps.get(index as usize) else {
        return Ok(None);
    };
    let mut whole = serde_json::to_value(step)?;
    if let Some(fields) = whole.as_object_mut() {
        fields.shift_remove("requestHash");
        fields.shift_remove("responseHash");
        fields.insert("request".to_owned(), payload(store, &step.request_hash)?);
        fields.insert("response".to_owned(), payload(store, &step.response_hash)?);
    }
    Ok(Some(whole))
}

/// How two runs differ, step by step.
pub struct Comparison {
    pub same: usize,
    pub lines: Vec<String>,
    /// The same as data.
    pub changes: Vec<Value>,
}

/// Pairs the steps of two runs by what they call, in order, and compares each pair.
pub fn compare(
    store: &TraceArchive,
    before: &RunOutline,
    after: &RunOutline,
) -> Result<Comparison, TraceFormatError> {
    let mut comparison = Comparison {
        same: 0,
        lines: Vec::new(),
        changes: Vec::new(),
    };
    for (a, b) in align(&before.steps, &after.steps) {
        match (a, b) {
            (Some(a), Some(b)) => compare_pair(store, a, b, &mut comparison)?,
            (Some(step), None) => comparison.only("removed", '-', step),
            (None, Some(step)) => comparison.only("added", '+', step),
            (None, None) => {}
        }
    }
    Ok(comparison)
}

impl Comparison {
    fn only(&mut self, change: &str, mark: char, step: &StepOutline) {
        self.lines.push(format!("{mark} {}", title(step)));
        self.changes
            .push(json!({"change": change, "stepIndex": step.step_index, "name": step.name}));
    }
}

fn title(step: &StepOutline) -> String {
    format!(
        "{} {} ({})",
        step.step_index, step.name, step.model_or_server
    )
}

fn compare_pair(
    store: &TraceArchive,
    a: &StepOutline,
    b: &StepOutline,
    comparison: &mut Comparison,
) -> Result<(), TraceFormatError> {
    let mut notes = Vec::new();
    let mut change = json!({
        "change": "changed", "before": a.step_index, "after": b.step_index, "name": b.name
    });
    if a.model_or_server != b.model_or_server {
        notes.push(format!("was {}", a.model_or_server));
        change["target"] = json!([a.model_or_server, b.model_or_server]);
    }
    if a.request_hash != b.request_hash {
        let places = differences(
            &payload(store, &a.request_hash)?,
            &payload(store, &b.request_hash)?,
        );
        if !places.is_empty() {
            notes.push(format!("request differs at {}", listed(&places)));
            change["request"] = json!(places);
        }
    }
    if a.response_hash != b.response_hash {
        let (old, new) = (
            payload(store, &a.response_hash)?,
            payload(store, &b.response_hash)?,
        );
        let texts = (answer_text(&old), answer_text(&new));
        // Every answer has an id, a time and the like of its own: what counts is what it says.
        let places = if texts.0.is_some() && texts.0 == texts.1 {
            Vec::new()
        } else {
            differences(&old, &new)
        };
        if !places.is_empty() {
            match &texts {
                (Some(old), Some(new)) => notes.push(format!(
                    "answer was {:?}, is {:?}",
                    excerpt(old),
                    excerpt(new)
                )),
                _ => notes.push(format!("answer differs at {}", listed(&places))),
            }
            change["response"] = json!(places);
        }
    }
    if a.outcome != b.outcome
        && let (Some(old), Some(new)) = (a.outcome, b.outcome)
    {
        notes.push(format!("{} is now {}", old.as_str(), new.as_str()));
        change["outcome"] = json!([old, new]);
    }
    if notes.is_empty() {
        comparison.same += 1;
        return Ok(());
    }
    // A replayed copy costs nothing by definition.
    if !a.replayed_from_cassette && !b.replayed_from_cassette {
        let tokens = |s: &StepOutline| i64::from(s.input_tokens) + i64::from(s.output_tokens);
        let cost = b.cost_microdollars as f64 - a.cost_microdollars as f64;
        if tokens(a) != tokens(b) {
            notes.push(format!("{:+} tok", tokens(b) - tokens(a)));
        }
        if cost.abs() >= 1.0 {
            notes.push(format!(
                "{}{}",
                if cost < 0.0 { "-" } else { "+" },
                dollars(cost.abs())
            ));
        }
        change["tokens"] = json!(tokens(b) - tokens(a));
        change["costMicrodollars"] = json!(cost as i64);
    }
    comparison.lines.push(format!("~ {}", title(b)));
    comparison
        .lines
        .extend(notes.into_iter().map(|note| format!("    {note}")));
    comparison.changes.push(change);
    Ok(())
}

/// Pairs equal calls in order, as many as possible (a longest common subsequence). What stands between two
/// pairs on both sides is paired too if it is a call of the same kind to another model.
fn align<'s>(
    before: &'s [StepOutline],
    after: &'s [StepOutline],
) -> Vec<(Option<&'s StepOutline>, Option<&'s StepOutline>)> {
    let alike = |a: &StepOutline, b: &StepOutline| a.kind == b.kind && a.name == b.name;
    // Runs begin alike when one is a fork of the other, which also keeps the table small.
    let shared = std::iter::zip(before, after)
        .take_while(|(a, b)| alike(a, b))
        .count();
    let (x, y) = (&before[shared..], &after[shared..]);
    let width = y.len() + 1;
    let mut longest = vec![0_u32; (x.len() + 1) * width];
    for i in (0..x.len()).rev() {
        for j in (0..y.len()).rev() {
            longest[i * width + j] = if alike(&x[i], &y[j]) {
                longest[(i + 1) * width + j + 1] + 1
            } else {
                longest[(i + 1) * width + j].max(longest[i * width + j + 1])
            };
        }
    }
    let mut pairs: Vec<_> = std::iter::zip(before, after)
        .take(shared)
        .map(|(a, b)| (Some(a), Some(b)))
        .collect();
    let (mut i, mut j) = (0, 0);
    while i < x.len() || j < y.len() {
        if i < x.len() && j < y.len() && alike(&x[i], &y[j]) {
            pairs.push((Some(&x[i]), Some(&y[j])));
            i += 1;
            j += 1;
        } else if j == y.len()
            || (i < x.len() && longest[(i + 1) * width + j] >= longest[i * width + j + 1])
        {
            pairs.push((Some(&x[i]), None));
            i += 1;
        } else {
            pairs.push((None, Some(&y[j])));
            j += 1;
        }
    }
    pairs
}

fn depth(run: &RunOutline, step: &StepOutline) -> usize {
    // Parents come from outside and could name each other in a circle.
    std::iter::successors(step.parent_step_index, |parent| {
        run.steps.get(*parent as usize)?.parent_step_index
    })
    .take(8)
    .count()
}

fn payload(store: &TraceArchive, digest: &str) -> Result<Value, TraceFormatError> {
    Ok(serde_json::from_slice(&store.json_payload(digest)?)?)
}

/// The text a step answered with, from the shapes the recorders write.
fn answer_text(response: &Value) -> Option<String> {
    let texts = |blocks: &Value| {
        let parts: Vec<&str> = blocks
            .as_array()?
            .iter()
            .filter(|part| part.get("thought").and_then(Value::as_bool) != Some(true))
            .filter_map(|part| part.get("text")?.as_str())
            .collect();
        (!parts.is_empty()).then(|| parts.concat())
    };
    let body = response.get("body").unwrap_or(&Value::Null);
    let text = |value: Option<&Value>| Some(value?.as_str()?.to_owned());
    text(response.get("text"))
        .or_else(|| text(body.pointer("/choices/0/message/content")))
        .or_else(|| texts(body.get("content")?))
        .or_else(|| texts(body.pointer("/candidates/0/content/parts")?))
        .or_else(|| texts(response.pointer("/result/content")?))
        .or_else(|| text(body.pointer("/error/message")))
        .or_else(|| text(response.pointer("/error/message")))
        .or_else(|| text(response.get("upstream_error")))
        .filter(|text| !text.is_empty())
}

fn excerpt(text: &str) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    match line.char_indices().nth(EXCERPT) {
        Some((end, _)) => format!("{}…", &line[..end]),
        None => line,
    }
}

fn dollars(microdollars: f64) -> String {
    format!("${:.4}", microdollars / 1_000_000.0)
}

fn listed(places: &[String]) -> String {
    let shown = places.iter().take(4).map(String::as_str);
    let mut text = shown.collect::<Vec<_>>().join(", ");
    if places.len() > 4 {
        let _ = write!(text, " and {} more places", places.len() - 4);
    }
    text
}

/// Every place where two JSON values differ, as paths (`messages[2].content`).
fn differences(a: &Value, b: &Value) -> Vec<String> {
    fn walk(a: &Value, b: &Value, place: &str, out: &mut Vec<String>) {
        let below = |key: &str| match place {
            "" => key.to_owned(),
            _ => format!("{place}.{key}"),
        };
        match (a, b) {
            (Value::Object(x), Value::Object(y)) => {
                for (key, value) in x {
                    match y.get(key) {
                        Some(other) => walk(value, other, &below(key), out),
                        None => out.push(below(key)),
                    }
                }
                out.extend(
                    y.keys()
                        .filter(|key| !x.contains_key(*key))
                        .map(|k| below(k)),
                );
            }
            (Value::Array(x), Value::Array(y)) => {
                for (i, (a, b)) in std::iter::zip(x, y).enumerate() {
                    walk(a, b, &format!("{place}[{i}]"), out);
                }
                out.extend(
                    (x.len().min(y.len())..x.len().max(y.len())).map(|i| format!("{place}[{i}]")),
                );
            }
            _ if a != b => out.push(if place.is_empty() {
                "the top".to_owned()
            } else {
                place.to_owned()
            }),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(a, b, "", &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn differences_are_listed_by_path() {
        let a = json!({"model": "m", "messages": [{"content": "a"}, {"content": "b"}], "old": 1});
        let b =
            json!({"messages": [{"content": "a"}, {"content": "c"}, {}], "model": "m", "new": 1});
        assert_eq!(
            differences(&a, &b),
            ["messages[1].content", "messages[2]", "old", "new"]
        );
        assert_eq!(differences(&a, &a), Vec::<String>::new());
        assert_eq!(differences(&a, &json!(1)), ["the top"]);
    }

    #[test]
    fn steps_are_paired_by_what_they_call() {
        let step = |index: u32, name: &str| StepOutline {
            step_index: index,
            kind: lumen_trace_format::StepKind::ToolCall,
            name: name.to_owned(),
            model_or_server: "t".to_owned(),
            cassette_key: String::new(),
            started_at_ms: 0,
            duration_ms: 0,
            ttft_ms: None,
            input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            replayed_from_cassette: false,
            outcome: None,
            parent_step_index: None,
            request_hash: String::new(),
            response_hash: String::new(),
        };
        let steps = |names: &str| -> Vec<StepOutline> {
            (0..)
                .zip(names.chars())
                .map(|(i, c)| step(i, &c.to_string()))
                .collect()
        };
        let paired = |a: &str, b: &str| {
            let (a, b) = (steps(a), steps(b));
            align(&a, &b)
                .into_iter()
                .map(|(a, b)| match (a, b) {
                    (Some(a), Some(_)) => a.name.clone(),
                    (Some(a), None) => format!("-{}", a.name),
                    (None, Some(b)) => format!("+{}", b.name),
                    (None, None) => String::new(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        };
        assert_eq!(paired("abc", "abc"), "a b c");
        assert_eq!(paired("abcd", "abxd"), "a b -c +x d");
        assert_eq!(paired("abc", "bcd"), "-a b c +d");
        assert_eq!(paired("", "ab"), "+a +b");
        assert_eq!(paired("ab", ""), "-a -b");
    }
}
