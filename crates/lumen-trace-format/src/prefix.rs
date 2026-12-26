//! SHA-256 of texts that begin alike.
//!
//! Every request of an agent's session repeats the whole conversation before it, so hashing each request
//! from its first byte costs the square of the session's length. A hash of the common beginning can be
//! continued instead: `lumen-trace verify` hands texts over in an order that puts alike ones next to each
//! other, and pays for what is new in each. The digests are exactly those of hashing every byte.

use sha2::{Digest, Sha256};

/// Bytes between saved hash states: how much of a common beginning may have to be hashed again.
const STRIDE: usize = 4_096;

/// Hashes texts one after another, continuing from where each departs from the one before.
#[derive(Default)]
pub(crate) struct PrefixHasher {
    /// The last text, and the hash after every whole stride of it.
    text: Vec<u8>,
    states: Vec<Sha256>,
    /// How many bytes the last text shares with the one before it.
    shared: usize,
}

impl PrefixHasher {
    /// The digest of `parts` read one after another.
    pub(crate) fn digest<'p>(&mut self, parts: impl IntoIterator<Item = &'p [u8]>) -> [u8; 32] {
        // The new text overwrites the last one from where they differ, which `common` marks.
        let mut common = 0;
        let mut alike = true;
        for mut part in parts {
            if alike {
                let shared = shared_len(&self.text[common..], part);
                common += shared;
                part = &part[shared..];
                if part.is_empty() {
                    continue;
                }
                alike = false;
                self.text.truncate(common);
            }
            self.text.extend_from_slice(part);
        }
        if alike {
            self.text.truncate(common);
        }
        self.shared = common;
        self.states.truncate(common / STRIDE);
        let mut hasher = self.states.last().cloned().unwrap_or_default();
        let (strides, rest) = self.text[self.states.len() * STRIDE..].as_chunks::<STRIDE>();
        for stride in strides {
            hasher.update(stride);
            self.states.push(hasher.clone());
        }
        hasher.update(rest);
        hasher.finalize().into()
    }

    /// How many bytes the last text shares with the one hashed before it.
    pub(crate) fn shared(&self) -> usize {
        self.shared
    }

    /// The text hashed last.
    pub(crate) fn text(&self) -> &[u8] {
        &self.text
    }
}

/// How many bytes `a` and `b` begin with in common.
fn shared_len(a: &[u8], b: &[u8]) -> usize {
    // Most parts are repeated whole, and comparing slices is much faster than looking for where they part.
    if a.starts_with(b) {
        return b.len();
    }
    let blocks = std::iter::zip(a.as_chunks::<256>().0, b.as_chunks::<256>().0)
        .take_while(|(a, b)| a == b)
        .count()
        * 256;
    let rest = a[blocks..].iter().zip(&b[blocks..]);
    blocks + rest.take_while(|(a, b)| a == b).count()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn digests_are_those_of_the_whole_texts() {
        let long: Vec<u8> = (0..40_000_u32).map(|i| ((i * i) >> 7) as u8).collect();
        let mut changed = long.clone();
        changed[9_000] ^= 1;
        let mut hasher = PrefixHasher::default();
        for text in [
            &long[..],
            &long[..],
            &long[..STRIDE * 3],
            &long[..=STRIDE * 3],
            &long[..STRIDE * 3 - 1],
            &changed,
            &long,
            b"",
            &changed[..9_001],
            &long[..9_001],
            b"x",
            &long[1..],
        ] {
            for cut in [0, 1, text.len() / 2, text.len()] {
                let (a, b) = text.split_at(cut.min(text.len()));
                let expected: [u8; 32] = Sha256::digest(text).into();
                assert_eq!(
                    hasher.digest([a, b"", b]),
                    expected,
                    "{} at {cut}",
                    text.len()
                );
                assert_eq!(hasher.text(), text);
            }
        }
    }
}
