//! Canonical JSON of text that is nearly canonical already, without parsing it into values.
//!
//! Stored payloads were written by `serde_json` without whitespace, so their strings and almost all of
//! their numbers read as canonical JSON writes them; only the order of keys may differ. The canonical text
//! is then the stored text with some spans moved, which costs a scan instead of a tree of allocations.
//! `lumen-trace verify` recomputes the cassette key of every request, hundreds of megabytes for a long
//! recording, this way.

use std::ops::Range;

use crate::utf16_order;

/// Containers nested deeper than `serde_json` parses.
const DEPTH_LIMIT: usize = 128;

/// Reads the canonical spans of texts one after another, and those of what a text repeats only once: the
/// messages of a session's requests come back in every later request.
#[derive(Default)]
pub(crate) struct SpanReader {
    /// Elements of arrays directly in the outermost object, in the order they stand in the text.
    known: Vec<Known>,
}

struct Known {
    /// Where the element stands.
    at: Range<usize>,
    spans: Vec<Range<usize>>,
}

impl SpanReader {
    /// Tells that the next text is like the last one in its first `shared` bytes only.
    pub(crate) fn departs(&mut self, shared: usize) {
        // An element that ends where the texts part could go on in the next one.
        while self
            .known
            .last()
            .is_some_and(|known| known.at.end >= shared)
        {
            self.known.pop();
        }
    }

    /// The spans of `text` that make its canonical JSON when read one after another. [`Self::departs`] must
    /// have been told of every text since the last one read.
    ///
    /// `None` when that cannot be told from the text alone: it is not compact JSON, writes a number in a
    /// form canonical JSON may not use, or has an object key that is escaped or given twice. Parse it then.
    pub(crate) fn canonical_spans(&mut self, text: &[u8]) -> Option<Vec<Range<usize>>> {
        let mut scan = Scan {
            bytes: text,
            at: 0,
            spans: Vec::new(),
            known: &mut self.known,
        };
        scan.value(0)?;
        (scan.at == text.len()).then_some(scan.spans)
    }
}

/// Where the first `"` or `\` of `bytes` is. Source code and prose, which fill most prompts, escape a line
/// break every few dozen bytes: too often for a search with a setup cost, so this looks at eight bytes at a
/// time as one integer.
fn quote_or_escape(bytes: &[u8]) -> Option<usize> {
    const ONES: u64 = u64::from_le_bytes([1; 8]);
    // Sets the top bit of every zero byte; bytes above the first zero may be marked wrongly.
    let zeros = |x: u64| x.wrapping_sub(ONES) & !x & (ONES << 7);
    let (words, rest) = bytes.as_chunks::<8>();
    for (idx, word) in words.iter().enumerate() {
        let word = u64::from_le_bytes(*word);
        let found =
            zeros(word ^ (ONES * u64::from(b'"'))) | zeros(word ^ (ONES * u64::from(b'\\')));
        if found != 0 {
            return Some(idx * 8 + found.trailing_zeros() as usize / 8);
        }
    }
    let at = rest.iter().position(|b| matches!(b, b'"' | b'\\'))?;
    Some(words.len() * 8 + at)
}

struct Scan<'a> {
    bytes: &'a [u8],
    at: usize,
    spans: Vec<Range<usize>>,
    known: &'a mut Vec<Known>,
}

/// An object's entry: its key, and where the spans of `"key":value` begin in `Scan::spans`.
struct Entry<'a> {
    key: &'a str,
    first_span: usize,
}

impl<'a> Scan<'a> {
    fn value(&mut self, depth: usize) -> Option<()> {
        match *self.bytes.get(self.at)? {
            b'"' => {
                let start = self.at;
                self.string()?;
                self.push(start..self.at);
            }
            b'{' if depth < DEPTH_LIMIT => self.object(depth)?,
            b'[' if depth < DEPTH_LIMIT => self.array(depth)?,
            b't' => self.literal("true")?,
            b'f' => self.literal("false")?,
            b'n' => self.literal("null")?,
            _ => self.number()?,
        }
        Some(())
    }

    /// Adds a span, joined to the last one where they touch. Spans added since an entry began must stay
    /// apart from those before it, so `object` separates them.
    fn push(&mut self, span: Range<usize>) {
        match self.spans.last_mut() {
            Some(last) if last.end == span.start => last.end = span.end,
            _ => self.spans.push(span),
        }
    }

    fn token(&mut self, byte: u8) -> Option<()> {
        (*self.bytes.get(self.at)? == byte).then(|| {
            self.push(self.at..self.at + 1);
            self.at += 1;
        })
    }

    fn literal(&mut self, word: &str) -> Option<()> {
        self.bytes[self.at..].starts_with(word.as_bytes()).then(|| {
            self.push(self.at..self.at + word.len());
            self.at += word.len();
        })
    }

    /// Moves past a string and returns what is between its quotes.
    fn string(&mut self) -> Option<&'a [u8]> {
        let start = self.at + 1;
        let mut at = start;
        loop {
            at += quote_or_escape(self.bytes.get(at..)?)?;
            if self.bytes[at] == b'"' {
                self.at = at + 1;
                return Some(&self.bytes[start..at]);
            }
            // An escape and what it escapes; `\u0022`'s digits hold neither byte looked for.
            at += 2;
        }
    }

    fn number(&mut self) -> Option<()> {
        let rest = &self.bytes[self.at..];
        let len = rest
            .iter()
            .position(|b| matches!(b, b',' | b']' | b'}'))
            .unwrap_or(rest.len());
        let digits = rest[..len].strip_prefix(b"-").unwrap_or(&rest[..len]);
        let (whole, fraction) = match digits.iter().position(|b| *b == b'.') {
            Some(dot) => (&digits[..dot], Some(&digits[dot + 1..])),
            None => (digits, None),
        };
        // Up to 15 digits every double prints as it was written, but for the forms refused here: `-0`,
        // `1.0`, and fractions so small that canonical JSON writes an exponent.
        let plain = !whole.is_empty()
            && digits.len() <= 15
            && whole.iter().all(u8::is_ascii_digit)
            && (whole.len() == 1 || whole[0] != b'0')
            && match fraction {
                None => whole != b"0" || digits.len() == len,
                Some(fraction) => {
                    fraction.iter().all(u8::is_ascii_digit)
                        && fraction.last().is_some_and(|last| *last != b'0')
                        && !(whole == b"0" && fraction.starts_with(b"00000"))
                }
            };
        plain.then(|| {
            self.push(self.at..self.at + len);
            self.at += len;
        })
    }

    fn array(&mut self, depth: usize) -> Option<()> {
        self.token(b'[')?;
        if self.bytes.get(self.at) == Some(&b']') {
            return self.token(b']');
        }
        loop {
            if depth == 1 {
                self.element()?;
            } else {
                self.value(depth + 1)?;
            }
            if self.token(b',').is_none() {
                return self.token(b']');
            }
        }
    }

    /// An element of an array directly in the outermost object, read again only if it is new.
    fn element(&mut self) -> Option<()> {
        let start = self.at;
        if let Ok(found) = self
            .known
            .binary_search_by_key(&start, |known| known.at.start)
        {
            self.at = self.known[found].at.end;
            for idx in 0..self.known[found].spans.len() {
                self.push(self.known[found].spans[idx].clone());
            }
            return Some(());
        }
        let before = std::mem::take(&mut self.spans);
        self.value(2)?;
        let spans = std::mem::replace(&mut self.spans, before);
        for span in &spans {
            self.push(span.clone());
        }
        if self.known.last().is_none_or(|last| last.at.end <= start) {
            self.known.push(Known {
                at: start..self.at,
                spans,
            });
        }
        Some(())
    }

    fn object(&mut self, depth: usize) -> Option<()> {
        self.token(b'{')?;
        if self.bytes.get(self.at) == Some(&b'}') {
            return self.token(b'}');
        }
        // Entries are collected apart from what precedes them, so that they can be moved.
        let before = std::mem::take(&mut self.spans);
        let mut entries: Vec<Entry<'a>> = Vec::new();
        let mut comma = 0..0;
        loop {
            let start = self.at;
            if self.bytes.get(start) != Some(&b'"') {
                return None;
            }
            let key = std::str::from_utf8(self.string()?).ok()?;
            if key.contains('\\') || self.bytes.get(self.at) != Some(&b':') {
                return None;
            }
            self.at += 1;
            entries.push(Entry {
                key,
                first_span: self.spans.len(),
            });
            self.spans.push(start..self.at);
            self.value(depth + 1)?;
            if self.bytes.get(self.at) != Some(&b',') {
                break;
            }
            comma = self.at..self.at + 1;
            self.at += 1;
        }
        let spans = std::mem::replace(&mut self.spans, before);
        let ends = entries
            .iter()
            .skip(1)
            .map(|entry| entry.first_span)
            .chain([spans.len()]);
        let mut entries: Vec<(&str, Range<usize>)> = entries
            .iter()
            .zip(ends)
            .map(|(entry, end)| (entry.key, entry.first_span..end))
            .collect();
        if !entries.is_sorted_by(|(a, _), (b, _)| utf16_order(a, b).is_lt()) {
            entries.sort_unstable_by(|(a, _), (b, _)| utf16_order(a, b));
            if entries.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return None;
            }
        }
        for (idx, (_, range)) in entries.into_iter().enumerate() {
            if idx > 0 {
                // Entries in their places join over the comma that is between them.
                let next = spans[range.start].start;
                let touches = self.spans.last().is_some_and(|last| last.end + 1 == next);
                self.push(if touches {
                    next - 1..next
                } else {
                    comma.clone()
                });
            }
            for span in &spans[range] {
                self.push(span.clone());
            }
        }
        self.token(b'}')
    }
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use super::{SpanReader, quote_or_escape};
    use crate::canonical_json;

    fn joined(text: &str) -> Option<String> {
        Some(
            SpanReader::default()
                .canonical_spans(text.as_bytes())?
                .into_iter()
                .map(|s| &text[s])
                .collect(),
        )
    }

    #[test]
    fn quotes_and_escapes_are_found_wherever_they_stand() {
        // The neighbours of both bytes, and bytes that differ from them in the top bit only.
        let filler = [0x21, 0x23, 0x5B, 0x5D, 0xA2, 0xDC, 0x00, 0xFF, 0x20];
        for len in 0..40 {
            let plain: Vec<u8> = filler.iter().copied().cycle().take(len).collect();
            assert_eq!(quote_or_escape(&plain), None);
            for at in 0..len {
                for found in *b"\"\\" {
                    let mut bytes = plain.clone();
                    bytes[at] = found;
                    assert_eq!(quote_or_escape(&bytes), Some(at));
                    bytes[len - 1] = b'"';
                    assert_eq!(quote_or_escape(&bytes), Some(at));
                }
            }
        }
    }

    #[test]
    fn spans_read_as_the_canonical_text() {
        for text in [
            r"{}",
            r"[]",
            r#""a \"quoted\" \\ string\\""#,
            r#"{"b":1,"a":2}"#,
            r#"{"a":{"d":[1,{"z":null,"y":true}],"c":-3},"b":0.7,"B":"x"}"#,
            r#"{"model":"m","messages":[{"role":"user","content":"hi, {\"b\":1}"},{"content":[],"role":"a"}],"stream":false}"#,
            r#"{"é":1,"z":2,"😀":3,"דּ":4,"":5}"#,
            r#"[0,-1,10.25,123456789012345,0.00001,{"c":1,"b":{"b":1,"a":2},"a":3}]"#,
        ] {
            let value: Value = serde_json::from_str(text).expect("JSON");
            assert_eq!(joined(text), Some(canonical_json(&value)), "{text}");
        }
        let sorted = r#"{"a":[1,{"b":2,"c":3}],"d":"e"}"#;
        let spans = SpanReader::default()
            .canonical_spans(sorted.as_bytes())
            .expect("spans");
        assert_eq!(spans.len(), 1, "text in order is one span");
        assert_eq!(spans[0], 0..sorted.len());
    }

    #[test]
    fn text_that_needs_parsing_is_refused() {
        for text in [
            "",
            " 1",
            "{ }",
            "[1, 2]",
            "[1,]",
            "{\"a\":1,}",
            "{\"a\" :1}",
            "{a:1}",
            "\"open",
            "\"open\\",
            "nul",
            "01",
            "-",
            "1.",
            ".5",
            "+1",
            "1e3",
            "1.0",
            "-0",
            "0.000001",
            "12345678901234567890",
            r#"{"a":1,"a":2}"#,
            r#"{"b":1,"\u0061":2}"#,
            "[1]]",
            "{\"a\"",
        ] {
            assert_eq!(joined(text), None, "{text}");
        }
        assert_eq!(joined(&"[".repeat(100_000)), None);
    }

    #[test]
    fn what_texts_share_is_read_as_if_it_were_new() {
        let texts = [
            r#"{"messages":[{"role":"a","content":"1"},{"role":"b","content":[2,3]}],"model":"m"}"#,
            r#"{"messages":[{"role":"a","content":"1"},{"role":"b","content":[2,3]},{"z":1,"a":2}],"model":"m"}"#,
            r#"{"messages":[{"role":"a","content":"1"},{"role":"b","content":[2,34]},{"z":1,"a":2}],"a":[]}"#,
            r#"{"messages":[12,3],"model":[4]}"#,
            r#"{"messages":[1,3],"model":[4,{"b":1,"a":2}]}"#,
            r#"{"messages":[1,3"#,
            r#"{"messages":[1,35],"a":[{"b":1,"a":2}],"A":[{"d":1,"c":2}]}"#,
            r#"[[1],[{"b":1,"a":2}]]"#,
            r#"[[1],[{"b":1,"a":3}]]"#,
        ];
        let mut reader = SpanReader::default();
        let mut last = "";
        for _ in 0..2 {
            for text in texts {
                let shared = std::iter::zip(last.bytes(), text.bytes())
                    .take_while(|(a, b)| a == b)
                    .count();
                reader.departs(shared);
                let spans = reader.canonical_spans(text.as_bytes());
                assert_eq!(
                    spans.map(|spans| spans.into_iter().map(|s| &text[s]).collect()),
                    joined(text),
                    "{text}"
                );
                last = text;
            }
        }
    }

    /// Values of every shape, written in random key order: wherever the scan answers, it agrees with the
    /// parser, and it answers for all but the numbers it leaves alone.
    #[test]
    fn spans_agree_with_parsing_on_generated_values() {
        fn value(next: &mut impl FnMut(u64) -> u64, depth: u32) -> Value {
            match next(if depth > 4 { 5 } else { 8 }) {
                0 => Value::Null,
                1 => Value::from(next(2) == 0),
                2 => Value::from(next(1 << 60) as i64 - (1 << 59)),
                3 => Value::from(next(1_000_000) as f64 / 1_000.0),
                4 => Value::from(["", "a\"b", "\\", "line\n", "é😀", "\u{1}"][next(6) as usize]),
                5 => (0..next(5)).map(|_| value(next, depth + 1)).collect(),
                _ => (0..next(7))
                    .map(|_| {
                        let key = format!(
                            "{}{}",
                            ["a", "é", "דּ", "😀", "Z"][next(5) as usize],
                            next(9)
                        );
                        (key, value(next, depth + 1))
                    })
                    .collect::<serde_json::Map<_, _>>()
                    .into(),
            }
        }
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = |below: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % below
        };
        let mut answered = 0;
        for _ in 0..5_000 {
            let value = value(&mut next, 0);
            let text = serde_json::to_string(&value).expect("text");
            if let Some(joined) = joined(&text) {
                assert_eq!(joined, canonical_json(&value), "{text}");
                answered += 1;
            }
        }
        assert!(answered > 2_000, "{answered}");
    }
}
