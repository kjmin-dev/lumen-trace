//! Content-defined chunking (Gear rolling hash, as in FastCDC) for large payload blobs.
//!
//! Agent requests resend the same system prompt, tool definitions and growing conversation on every
//! turn. Cutting payloads where the *content* says to (not at fixed offsets) makes the repeated regions
//! fall into identical chunks even when new messages shift them, so each chunk is stored once.
//!
//! Boundaries only affect how well payloads deduplicate, never what they decode to: a blob's key is the
//! SHA-256 of its full content and its manifest lists the chunks in order. Changing these parameters
//! later is therefore safe for existing archives.

/// Blobs at least this large are stored as a manifest of chunks.
pub const CHUNKING_THRESHOLD: usize = 16 * 1024;
/// No boundary is cut before this many bytes into a chunk.
pub const MIN_CHUNK: usize = 2 * 1024;
/// A boundary is forced at this size.
pub const MAX_CHUNK: usize = 16 * 1024;
/// 11 high bits must be zero for a cut: one cut per ~2 KiB after `MIN_CHUNK`, ~4 KiB on average.
const CUT_MASK: u64 = 0xFFE0_0000_0000_0000;

/// 256 fixed pseudo-random words (SplitMix64 from a fixed seed). Never change: doing so would only cost
/// deduplication against older archives, but there is no reason to.
const GEAR: [u64; 256] = {
    let mut table = [0_u64; 256];
    let mut state: u64 = 0x6C75_6D65_6E2D_7472; // "lumen-tr"
    let mut i = 0;
    while i < 256 {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        table[i] = z ^ (z >> 31);
        i += 1;
    }
    table
};

/// Length of the first chunk of `data`. The Gear hash shifts left once per byte, so its high bits
/// depend only on the last 64 bytes: identical content cuts identically wherever it sits.
fn next_cut(data: &[u8]) -> usize {
    if data.len() <= MIN_CHUNK {
        return data.len();
    }
    let end = data.len().min(MAX_CHUNK);
    let mut hash = 0_u64;
    // Warm the 64-byte window up before the first eligible cut point.
    for &byte in &data[MIN_CHUNK - 64..MIN_CHUNK] {
        hash = (hash << 1).wrapping_add(GEAR[usize::from(byte)]);
    }
    for (offset, &byte) in data[MIN_CHUNK..end].iter().enumerate() {
        hash = (hash << 1).wrapping_add(GEAR[usize::from(byte)]);
        if hash & CUT_MASK == 0 {
            return MIN_CHUNK + offset + 1;
        }
    }
    end
}

/// Splits `data` into consecutive content-defined chunks covering it exactly.
pub fn chunks(data: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::with_capacity(data.len() / (MIN_CHUNK * 2) + 1);
    let mut rest = data;
    while !rest.is_empty() {
        let (chunk, tail) = rest.split_at(next_cut(rest));
        out.push(chunk);
        rest = tail;
    }
    out
}

/// Payloads with at least this many chunks have their manifest cut into groups of digests.
pub const GROUPING_THRESHOLD: usize = 64;
/// A group holds at least this many digests, unless it is the last.
const MIN_GROUP: usize = 4;
const MAX_GROUP: usize = 64;

/// Splits a manifest into consecutive groups where the digests themselves say to, about 12 to a group, so
/// the conversation prefix that every request of a session repeats is the same groups each time, and what
/// a request adds to the archive does not grow with the session.
pub fn groups(digests: &[[u8; 32]]) -> Vec<&[[u8; 32]]> {
    let mut out = Vec::with_capacity(digests.len() / MIN_GROUP + 1);
    let mut rest = digests;
    while !rest.is_empty() {
        let cut = rest
            .iter()
            .take(MAX_GROUP)
            .enumerate()
            .skip(MIN_GROUP - 1)
            .find(|(_, digest)| digest[0].trailing_zeros() >= 3)
            .map_or(rest.len().min(MAX_GROUP), |(at, _)| at + 1);
        let (group, tail) = rest.split_at(cut);
        out.push(group);
        rest = tail;
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn groups_cover_the_manifest_and_survive_an_append() {
        let digest = |i: u32| -> [u8; 32] { sha2::Sha256::digest(i.to_le_bytes()).into() };
        let all: Vec<[u8; 32]> = (0..500).map(digest).collect();
        let parts = groups(&all);
        assert_eq!(parts.concat(), all);
        assert!(parts.iter().all(|group| group.len() <= MAX_GROUP));
        assert!(
            parts.len() > 500 / 20 && parts.len() < 500 / 6,
            "{}",
            parts.len()
        );
        let shorter = groups(&all[..450]);
        let same = shorter
            .iter()
            .zip(&parts)
            .take_while(|(a, b)| a == b)
            .count();
        assert!(same + 1 >= shorter.len(), "only the last group may differ");
        assert_eq!(groups(&[]).len(), 0);
    }

    use sha2::Digest as _;

    use super::*;

    fn pseudo_text(len: usize, seed: u64) -> Vec<u8> {
        let words = [
            "trace", "cassette", "fork", "replay", "agent", "token", "stream", "blob", "digest",
            "the", "of", "and", "a", "step", "run", "verify", "chunk", "sqlite", "mcp", "tool",
        ];
        let mut state = seed;
        let mut out = Vec::with_capacity(len + 16);
        while out.len() < len {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            out.extend_from_slice(words[(state >> 59) as usize % words.len()].as_bytes());
            out.push(if state.trailing_zeros() >= 4 {
                b'\n'
            } else {
                b' '
            });
        }
        out.truncate(len);
        out
    }

    #[test]
    fn chunks_cover_the_input_exactly_within_size_bounds() {
        for len in [0, 1, MIN_CHUNK, MIN_CHUNK + 1, MAX_CHUNK, 100_000, 333_333] {
            let data = pseudo_text(len, len as u64);
            let parts = chunks(&data);
            assert_eq!(parts.concat(), data, "len {len}");
            for (i, part) in parts.iter().enumerate() {
                assert!(part.len() <= MAX_CHUNK, "len {len} chunk {i}");
                if i + 1 < parts.len() {
                    assert!(part.len() >= MIN_CHUNK, "len {len} chunk {i}");
                }
            }
        }
    }

    #[test]
    fn average_chunk_is_near_four_kib() {
        let data = pseudo_text(4 * 1024 * 1024, 7);
        let parts = chunks(&data);
        let average = data.len() / parts.len();
        assert!(
            (3 * 1024..=5 * 1024).contains(&average),
            "average {average}"
        );
    }

    /// The property deduplication rests on: inserting bytes early in a payload changes only the chunks
    /// around the insertion; boundaries resynchronize and later chunks are byte-identical.
    #[test]
    fn boundaries_resynchronize_after_an_insertion() {
        let tail = pseudo_text(200_000, 11);
        let mut shifted = pseudo_text(777, 12);
        shifted.extend_from_slice(&tail);
        let original: std::collections::HashSet<&[u8]> = chunks(&tail).into_iter().collect();
        let after = chunks(&shifted);
        let shared = after.iter().filter(|c| original.contains(*c)).count();
        assert!(
            shared + 3 >= after.len(),
            "{shared} of {} chunks shared",
            after.len()
        );
    }
}
