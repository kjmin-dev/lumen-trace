//! Model APIs over WebSocket: the `OpenAI` Realtime API, the `OpenAI` Responses API in WebSocket mode, and the
//! Gemini Live API. [`WebSocketReader`] takes the messages out of a connection's bytes, and [`LiveTap`] splits
//! a session, which goes on for as many answers as the client wants, into turns.

use serde_json::{Value, json};

use crate::{TokenUsage, generates_output, text_delta};

/// Reads the messages one side of a WebSocket sends (RFC 6455), however its bytes are split.
#[derive(Debug, Default)]
pub struct WebSocketReader {
    /// Bytes of a frame header not complete yet.
    header: Vec<u8>,
    frame: Option<Frame>,
    message: Vec<u8>,
    /// The current message is longer than `limit` and dropped.
    too_long: bool,
    limit: usize,
    lost: bool,
}

#[derive(Debug)]
struct Frame {
    left: u64,
    mask: Option<[u8; 4]>,
    /// Payload bytes seen, for the mask's phase.
    seen: usize,
    last: bool,
    control: bool,
}

impl WebSocketReader {
    /// A reader that drops messages longer than `limit` bytes.
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }

    /// Reads on, handing over every message that `bytes` completes. Text and binary messages are not told
    /// apart: Gemini sends its JSON in binary ones.
    pub fn push(&mut self, mut bytes: &[u8], mut on_message: impl FnMut(&[u8])) {
        while !self.lost {
            let Some(frame) = &mut self.frame else {
                // A header is complete only once its length says how long it is.
                let Some((first, rest)) = bytes.split_first() else {
                    return;
                };
                self.header.push(*first);
                bytes = rest;
                self.start_frame();
                if self.frame.as_ref().is_some_and(|frame| frame.left == 0) {
                    self.end_frame(&mut on_message);
                }
                continue;
            };
            if bytes.is_empty() {
                return;
            }
            let take =
                usize::try_from(frame.left).map_or(bytes.len(), |left| left.min(bytes.len()));
            let (payload, rest) = bytes.split_at(take);
            bytes = rest;
            if !frame.control && !self.too_long {
                if self.message.len() + take > self.limit {
                    self.too_long = true;
                    self.message = Vec::new();
                } else if let Some(mask) = frame.mask {
                    let phase = frame.seen;
                    let unmasked = payload.iter().zip(phase..).map(|(b, i)| b ^ mask[i % 4]);
                    self.message.extend(unmasked);
                } else {
                    self.message.extend_from_slice(payload);
                }
            }
            frame.seen = frame.seen.wrapping_add(take);
            frame.left -= take as u64;
            if frame.left == 0 {
                self.end_frame(&mut on_message);
            }
        }
    }

    /// Whether the connection uses something this reader does not know, such as compression; it then reads no
    /// further.
    pub fn is_lost(&self) -> bool {
        self.lost
    }

    fn start_frame(&mut self) {
        let [first, second, ..] = self.header[..] else {
            return;
        };
        let (masked, short) = (second & 0x80 != 0, second & 0x7F);
        let extended = match short {
            126 => 2,
            127 => 8,
            _ => 0,
        };
        if self.header.len() < 2 + extended + if masked { 4 } else { 0 } {
            return;
        }
        let left = if extended == 0 {
            u64::from(short)
        } else {
            self.header[2..2 + extended]
                .iter()
                .fold(0, |n, b| n << 8 | u64::from(*b))
        };
        let mask = masked.then(|| std::array::from_fn(|i| self.header[2 + extended + i]));
        let opcode = first & 0x0F;
        // Reserved bits belong to extensions; the opcodes between data and control frames to nobody.
        self.lost = first & 0x70 != 0 || matches!(opcode, 3..=7) || opcode > 10;
        self.header.clear();
        self.frame = Some(Frame {
            left,
            mask,
            seen: 0,
            last: first & 0x80 != 0,
            control: opcode >= 8,
        });
    }

    fn end_frame(&mut self, on_message: &mut impl FnMut(&[u8])) {
        if self.lost {
            return;
        }
        if let Some(frame) = self.frame.take()
            && frame.last
            && !frame.control
        {
            if !self.too_long {
                on_message(&self.message);
            }
            self.message.clear();
            self.too_long = false;
        }
    }
}

/// One answer in a live session, and what the client sent for it.
#[derive(Debug, Clone, PartialEq)]
pub struct LiveTurn {
    pub model: Option<String>,
    pub started_at_ms: i64,
    pub finished_at_ms: i64,
    pub ttft_ms: Option<u32>,
    /// The client's events since the turn before, media left out.
    pub sent: Vec<Value>,
    /// The server's events with when they arrived, media left out.
    pub received: Vec<(Value, i64)>,
    /// The answer's text, or the transcript of its speech.
    pub text: String,
    pub usage: TokenUsage,
    pub ending: TurnEnding,
    /// The turn had more events than are kept.
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TurnEnding {
    Complete,
    /// The server gave up, for the reason it told.
    Failed(Value),
    /// The client stopped the answer, by speaking over it or by asking.
    Cancelled,
    /// The connection ended first.
    Open,
}

/// Splits a live session into turns.
#[derive(Debug)]
pub struct LiveTap {
    model: Option<String>,
    turn: Option<LiveTurn>,
    /// Bytes of events kept in the current turn, and the most that may be.
    kept: usize,
    limit: usize,
}

impl LiveTap {
    /// A tap that keeps up to `limit` bytes of events of each turn.
    pub fn new(limit: usize) -> Self {
        Self {
            model: None,
            turn: None,
            kept: 0,
            limit,
        }
    }

    /// Whether an answer has been asked for or has begun.
    pub fn is_answering(&self) -> bool {
        self.turn.as_ref().is_some_and(|turn| {
            !turn.received.is_empty() || turn.sent.iter().any(|event| !only_prepares(event))
        })
    }

    pub fn client_message(&mut self, message: &[u8], now_ms: i64) {
        let Ok(mut event) = serde_json::from_slice::<Value>(message) else {
            return;
        };
        self.learn_model(&event);
        let media = leave_media_out(&mut event);
        let size = message.len().saturating_sub(media);
        let kind = event.get("type").cloned();
        let turn = self.turn(now_ms);
        // Speech comes in dozens of events a second, which say nothing once the sound is left out.
        if kind
            .as_ref()
            .is_some_and(|k| k == "input_audio_buffer.append")
            && let Some(last) = turn.sent.last_mut()
            && last.get("type") == kind.as_ref()
        {
            let count = last.get("events").and_then(Value::as_u64).unwrap_or(1);
            last["events"] = Value::from(count + 1);
            return;
        }
        if !only_prepares(&event) && turn.sent.iter().all(only_prepares) {
            // The time to the first token counts from the question, not from when the session was set up.
            turn.started_at_ms = now_ms;
        }
        if self.make_room(size) {
            self.turn(now_ms).sent.push(event);
        }
    }

    /// Takes in an event of the server, and returns the turn it ends.
    pub fn server_message(&mut self, message: &[u8], now_ms: i64) -> Option<LiveTurn> {
        let mut event = serde_json::from_slice::<Value>(message).ok()?;
        self.learn_model(&event);
        let kind = event.get("type").and_then(Value::as_str).unwrap_or("");
        // News of the session or of what the client sent is no part of an answer.
        let answers = kind.starts_with("response.")
            || kind == "error"
            || ["serverContent", "toolCall", "usageMetadata"]
                .iter()
                .any(|key| event.get(key).is_some());
        if !answers {
            return None;
        }
        let ending = ending_of(&event);
        let usage = TokenUsage::from_json(&event);
        let text = live_text(&event);
        let output = !text.is_empty() || generates_output(&event) || is_live_output(&event);
        let media = leave_media_out(&mut event);
        let room = self.make_room(message.len().saturating_sub(media));
        let turn = self.turn(now_ms);
        turn.usage.merge(usage);
        turn.text.push_str(&text);
        if output && turn.ttft_ms.is_none() {
            turn.ttft_ms = Some(u32::try_from(now_ms - turn.started_at_ms).unwrap_or(0));
        }
        if room {
            turn.received.push((event, now_ms));
        }
        ending.and_then(|ending| self.end(ending, now_ms))
    }

    /// The turn the end of the connection cut short, if an answer was under way or asked for.
    pub fn finish(&mut self, now_ms: i64) -> Option<LiveTurn> {
        if self.is_answering() {
            self.end(TurnEnding::Open, now_ms)
        } else {
            None
        }
    }

    fn end(&mut self, ending: TurnEnding, now_ms: i64) -> Option<LiveTurn> {
        self.kept = 0;
        let mut turn = self.turn.take()?;
        turn.model.clone_from(&self.model);
        turn.finished_at_ms = now_ms;
        turn.ending = ending;
        Some(turn)
    }

    fn turn(&mut self, now_ms: i64) -> &mut LiveTurn {
        self.turn.get_or_insert_with(|| LiveTurn {
            model: None,
            started_at_ms: now_ms,
            finished_at_ms: now_ms,
            ttft_ms: None,
            sent: Vec::new(),
            received: Vec::new(),
            text: String::new(),
            usage: TokenUsage::default(),
            ending: TurnEnding::Open,
            truncated: false,
        })
    }

    fn make_room(&mut self, bytes: usize) -> bool {
        let fits = self.kept + bytes <= self.limit;
        if fits {
            self.kept += bytes;
        } else if let Some(turn) = &mut self.turn {
            turn.truncated = true;
        }
        fits
    }

    fn learn_model(&mut self, event: &Value) {
        let named = [
            "/model",
            "/session/model",
            "/response/model",
            "/setup/model",
        ]
        .iter()
        .find_map(|place| event.pointer(place)?.as_str());
        if let Some(model) = named {
            self.model = Some(model.strip_prefix("models/").unwrap_or(model).to_owned());
        }
    }
}

/// Whether a client event sets the session up or hands in sound, without asking for an answer.
fn only_prepares(event: &Value) -> bool {
    event.get("setup").is_some()
        || matches!(
            event.get("type").and_then(Value::as_str),
            Some("session.update" | "input_audio_buffer.append" | "input_audio_buffer.clear")
        )
}

/// How a server event ends its turn, if it does.
fn ending_of(event: &Value) -> Option<TurnEnding> {
    let error = |place: &str| event.pointer(place).filter(|e| !e.is_null()).cloned();
    match event.get("type").and_then(Value::as_str) {
        Some("response.completed" | "response.incomplete") => Some(TurnEnding::Complete),
        Some("response.failed") => Some(TurnEnding::Failed(
            error("/response/error").unwrap_or_else(|| json!("the response failed")),
        )),
        Some("response.done") => Some(
            match event.pointer("/response/status").and_then(Value::as_str) {
                Some("failed") => TurnEnding::Failed(
                    error("/response/status_details/error")
                        .unwrap_or_else(|| json!("the response failed")),
                ),
                Some("cancelled") => TurnEnding::Cancelled,
                _ => TurnEnding::Complete,
            },
        ),
        Some("error") => Some(TurnEnding::Failed(
            error("/error").unwrap_or_else(|| event.clone()),
        )),
        Some(_) => None,
        None => {
            let content = event.get("serverContent");
            let says = |key: &str| {
                content
                    .and_then(|content| content.get(key))
                    .and_then(Value::as_bool)
                    == Some(true)
            };
            if says("interrupted") {
                Some(TurnEnding::Cancelled)
            } else if says("turnComplete") || event.get("toolCall").is_some() {
                Some(TurnEnding::Complete)
            } else {
                None
            }
        }
    }
}

/// The part of the answer a server event carries, in text or as the transcript of speech.
fn live_text(event: &Value) -> String {
    match event.get("type").and_then(Value::as_str) {
        Some(
            "response.output_audio_transcript.delta"
            | "response.audio_transcript.delta"
            | "response.text.delta",
        ) => event["delta"].as_str().unwrap_or_default().to_owned(),
        Some(_) => text_delta(event).into_owned(),
        None => {
            let parts = event.pointer("/serverContent/modelTurn/parts");
            let written = parts
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter(|part| part.get("thought").and_then(Value::as_bool) != Some(true))
                .filter_map(|part| part.get("text")?.as_str());
            let spoken = event
                .pointer("/serverContent/outputTranscription/text")
                .and_then(Value::as_str);
            written.chain(spoken).collect()
        }
    }
}

fn is_live_output(event: &Value) -> bool {
    event.get("toolCall").is_some() || event.pointer("/serverContent/modelTurn/parts/0").is_some()
}

/// Shortest text taken for media.
const MEDIA_CHARS: usize = 64;

/// Replaces sound and pictures, which are base64 text, by their size, and returns how much that took away.
fn leave_media_out(value: &mut Value) -> usize {
    match value {
        Value::Array(items) => items.iter_mut().map(leave_media_out).sum(),
        Value::Object(fields) => fields
            .iter_mut()
            .map(|(key, value)| match value {
                Value::String(text)
                    if matches!(key.as_str(), "audio" | "data" | "delta" | "image_url")
                        && text.len() >= MEDIA_CHARS
                        && is_base64(text) =>
                {
                    let len = text.len();
                    *text = format!("[{} bytes of media]", len / 4 * 3);
                    len
                }
                value => leave_media_out(value),
            })
            .sum(),
        _ => 0,
    }
}

fn is_base64(text: &str) -> bool {
    let text = text
        .strip_prefix("data:")
        .and_then(|rest| Some(rest.split_once(";base64,")?.1))
        .unwrap_or(text);
    text.trim_end_matches('=')
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'-' | b'_'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(first: u8, mask: Option<[u8; 4]>, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![first];
        let bit = if mask.is_some() { 0x80 } else { 0 };
        match payload.len() {
            len @ 0..126 => out.push(bit + len as u8),
            len @ 126..0x1_0000 => {
                out.push(bit + 126);
                out.extend((len as u16).to_be_bytes());
            }
            len => {
                out.push(bit + 127);
                out.extend((len as u64).to_be_bytes());
            }
        }
        out.extend(mask.into_iter().flatten());
        let key = mask.unwrap_or_default();
        out.extend(payload.iter().enumerate().map(|(i, b)| b ^ key[i % 4]));
        out
    }

    #[test]
    fn messages_are_read_however_the_bytes_are_split() {
        let mask = Some([1, 2, 3, 4]);
        let long = "é".repeat(200);
        let longer = "x".repeat(70_000);
        let mut bytes = frame(0x81, mask, b"hello");
        // A message in three frames with a ping between them.
        bytes.extend(frame(0x01, mask, b"in "));
        bytes.extend(frame(0x89, mask, b"ping"));
        bytes.extend(frame(0x00, mask, b"three "));
        bytes.extend(frame(0x80, mask, b"parts"));
        bytes.extend(frame(0x81, None, b""));
        bytes.extend(frame(0x82, mask, long.as_bytes()));
        bytes.extend(frame(0x81, None, longer.as_bytes()));
        bytes.extend(frame(0x88, mask, &[3, 232]));
        for size in [1, 2, 3, 7, 1_000, bytes.len()] {
            let mut reader = WebSocketReader::new(1 << 20);
            let mut messages = Vec::new();
            for chunk in bytes.chunks(size) {
                reader.push(chunk, |m| {
                    messages.push(String::from_utf8_lossy(m).into_owned());
                });
            }
            assert_eq!(
                messages,
                ["hello", "in three parts", "", &long, &longer],
                "{size}"
            );
            assert!(!reader.is_lost());
        }
    }

    #[test]
    fn long_messages_are_dropped_and_unknown_frames_end_the_reading() {
        let mut reader = WebSocketReader::new(5);
        let mut messages = Vec::new();
        for (first, payload) in [(0x01, &b"abc"[..]), (0x80, b"def"), (0x81, b"short")] {
            reader.push(&frame(first, None, payload), |m| messages.push(m.to_vec()));
        }
        assert_eq!(messages, [b"short"]);
        // The first reserved bit marks a compressed message.
        reader.push(&frame(0xC1, None, b"x"), |m| messages.push(m.to_vec()));
        reader.push(&frame(0x81, None, b"y"), |m| messages.push(m.to_vec()));
        assert!(reader.is_lost());
        assert_eq!(messages.len(), 1);
    }

    fn client(tap: &mut LiveTap, event: &Value, at: i64) {
        tap.client_message(event.to_string().as_bytes(), at);
    }

    fn server(tap: &mut LiveTap, event: &Value, at: i64) -> Option<LiveTurn> {
        tap.server_message(event.to_string().as_bytes(), at)
    }

    #[test]
    fn a_realtime_session_is_split_into_its_answers() {
        let mut tap = LiveTap::new(1 << 20);
        let sound = "QUJD".repeat(100);
        assert!(
            server(
                &mut tap,
                &json!({"type": "session.created", "session": {"model": "gpt-realtime"}}),
                0
            )
            .is_none()
        );
        client(
            &mut tap,
            &json!({"type": "session.update", "session": {"instructions": "Be brief."}}),
            5,
        );
        assert!(!tap.is_answering(), "nothing was asked yet");
        for at in 10..13 {
            client(
                &mut tap,
                &json!({"type": "input_audio_buffer.append", "audio": sound}),
                at,
            );
        }
        client(&mut tap, &json!({"type": "input_audio_buffer.commit"}), 100);
        client(&mut tap, &json!({"type": "response.create"}), 101);
        assert!(tap.is_answering());
        for (event, at) in [
            (json!({"type": "input_audio_buffer.committed"}), 102),
            (
                json!({"type": "response.created", "response": {"id": "r"}}),
                103,
            ),
            (
                json!({"type": "response.output_audio.delta", "delta": sound}),
                150,
            ),
            (
                json!({"type": "response.output_audio_transcript.delta", "delta": "Hi "}),
                151,
            ),
            (
                json!({"type": "response.output_audio_transcript.delta", "delta": "there"}),
                160,
            ),
        ] {
            assert!(server(&mut tap, &event, at).is_none());
        }
        let done = json!({"type": "response.done", "response": {"status": "completed", "usage": {"input_tokens": 9, "output_tokens": 4}}});
        let turn = server(&mut tap, &done, 200).expect("the first turn");
        assert_eq!(turn.model.as_deref(), Some("gpt-realtime"));
        assert_eq!((turn.started_at_ms, turn.finished_at_ms), (100, 200));
        assert_eq!(turn.ttft_ms, Some(50));
        assert_eq!(turn.text, "Hi there");
        assert_eq!(
            (turn.usage.input_tokens, turn.usage.output_tokens),
            (Some(9), Some(4))
        );
        assert_eq!(turn.ending, TurnEnding::Complete);
        assert_eq!(turn.sent.len(), 4);
        assert_eq!(
            turn.sent[1],
            json!({"type": "input_audio_buffer.append", "audio": "[300 bytes of media]", "events": 3})
        );
        assert_eq!(turn.received.len(), 5);
        assert_eq!(turn.received[1].0["delta"], "[300 bytes of media]");

        // The next answer, which the client talks over.
        client(&mut tap, &json!({"type": "response.create"}), 300);
        let cut = json!({"type": "response.done", "response": {"status": "cancelled"}});
        let turn = server(&mut tap, &cut, 310).expect("the second turn");
        assert_eq!((turn.ending, turn.sent.len()), (TurnEnding::Cancelled, 1));
        assert!(tap.finish(400).is_none(), "nothing was under way");
        client(&mut tap, &json!({"type": "response.create"}), 500);
        let turn = tap.finish(510).expect("an answer was asked for");
        assert_eq!(turn.ending, TurnEnding::Open);
    }

    #[test]
    fn gemini_and_responses_sessions_are_understood() {
        let mut tap = LiveTap::new(1 << 20);
        client(
            &mut tap,
            &json!({"setup": {"model": "models/gemini-live"}}),
            0,
        );
        assert!(server(&mut tap, &json!({"setupComplete": {}}), 1).is_none());
        client(
            &mut tap,
            &json!({"clientContent": {"turns": [{"parts": [{"text": "Hi"}]}], "turnComplete": true}}),
            10,
        );
        for text in ["Hel", "lo"] {
            let event = json!({"serverContent": {"modelTurn": {"parts": [{"text": "hm", "thought": true}, {"text": text}]}}});
            assert!(server(&mut tap, &event, 20).is_none());
        }
        let end = json!({"serverContent": {"turnComplete": true}, "usageMetadata": {"promptTokenCount": 3, "candidatesTokenCount": 2}});
        let turn = server(&mut tap, &end, 30).expect("turn");
        assert_eq!(turn.model.as_deref(), Some("gemini-live"));
        assert_eq!((turn.text.as_str(), turn.ttft_ms), ("Hello", Some(10)));
        assert_eq!(turn.usage.input_tokens, Some(3));

        let mut tap = LiveTap::new(1 << 20);
        client(
            &mut tap,
            &json!({"type": "response.create", "model": "gpt-5.4-mini", "input": "Hi"}),
            0,
        );
        assert!(
            server(
                &mut tap,
                &json!({"type": "response.output_text.delta", "delta": "Yo"}),
                5
            )
            .is_none()
        );
        let failed =
            json!({"type": "response.failed", "response": {"error": {"message": "overloaded"}}});
        let turn = server(&mut tap, &failed, 9).expect("turn");
        assert_eq!(turn.model.as_deref(), Some("gpt-5.4-mini"));
        assert_eq!(turn.text, "Yo");
        assert_eq!(
            turn.ending,
            TurnEnding::Failed(json!({"message": "overloaded"}))
        );
    }

    #[test]
    fn a_turn_keeps_no_more_than_its_limit() {
        let mut tap = LiveTap::new(200);
        client(&mut tap, &json!({"type": "response.create"}), 0);
        for _ in 0..20 {
            server(
                &mut tap,
                &json!({"type": "response.output_text.delta", "delta": "word "}),
                1,
            );
        }
        let done =
            json!({"type": "response.completed", "response": {"usage": {"output_tokens": 20}}});
        let turn = server(&mut tap, &done, 2).expect("turn");
        assert!(turn.truncated && turn.received.len() < 5);
        assert_eq!(turn.usage.output_tokens, Some(20), "counted all the same");
        client(&mut tap, &json!({"type": "response.create"}), 3);
        assert!(
            !tap.finish(4).expect("turn").truncated,
            "each turn has its own room"
        );
    }
}
