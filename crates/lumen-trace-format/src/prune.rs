//! Taking runs out of an archive, with the payloads only they used.

use std::collections::HashSet;

use rusqlite::{TransactionBehavior, params};

use crate::{BlobCodec, RawDigest, TraceArchive, TraceFormatError, hex_encode};

/// What [`TraceArchive::delete_runs`] took out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pruned {
    pub runs: usize,
    pub steps: usize,
    pub blobs: usize,
    pub chunks: usize,
}

impl TraceArchive {
    /// Deletes `run_ids` with their steps, then every payload no step names any more, and gives the space back
    /// to the file system. All or nothing: a run that does not exist, or that has a fork that would stay behind
    /// without its parent, is refused.
    ///
    /// Fails if another process has the archive open. A recorder stores a payload before the step that names
    /// it, so what looks unused might be about to be used.
    pub fn delete_runs(&mut self, run_ids: &[String]) -> Result<Pruned, TraceFormatError> {
        self.conn.pragma_update(None, "locking_mode", "EXCLUSIVE")?;
        let pruned = self.delete_runs_alone(run_ids);
        // The next read releases the lock.
        self.conn.pragma_update(None, "locking_mode", "NORMAL")?;
        let _: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM runs", [], |r| r.get(0))?;
        pruned
    }

    fn delete_runs_alone(&mut self, run_ids: &[String]) -> Result<Pruned, TraceFormatError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Exclusive)
            .map_err(|err| match TraceFormatError::from(err) {
                err if err.is_transient() => TraceFormatError::ArchiveInUse,
                err => err,
            })?;
        let mut pruned = Pruned::default();
        let deleted: HashSet<&str> = run_ids.iter().map(String::as_str).collect();
        for run_id in &deleted {
            pruned.steps += tx.execute("DELETE FROM steps WHERE run_id = ?1", params![run_id])?;
            let forks: Vec<String> = tx
                .prepare("SELECT run_id FROM runs WHERE parent_run_id = ?1 ORDER BY created_at_ms")?
                .query_map(params![run_id], |r| r.get(0))?
                .collect::<Result<_, _>>()?;
            if let Some(fork) = forks.iter().find(|fork| !deleted.contains(fork.as_str())) {
                return Err(TraceFormatError::RunHasForks {
                    run_id: (*run_id).to_owned(),
                    fork: fork.clone(),
                });
            }
        }
        // Forks refer to their parents, so all go at once.
        tx.execute_batch("PRAGMA defer_foreign_keys = ON")?;
        for run_id in &deleted {
            if tx.execute("DELETE FROM runs WHERE run_id = ?1", params![run_id])? == 0 {
                return Err(TraceFormatError::MissingRun((*run_id).to_owned()));
            }
            pruned.runs += 1;
        }
        pruned.blobs = tx.execute(
            "DELETE FROM blobs WHERE sha256 NOT IN (
                 SELECT request_hash FROM steps UNION SELECT response_hash FROM steps)",
            [],
        )?;
        pruned.chunks = delete_unlisted_chunks(&tx)?;
        tx.commit()?;
        // Outside the transaction, as SQLite requires; a full disk leaves the archive as it is.
        self.conn.execute_batch("VACUUM")?;
        self.checkpoint_and_truncate()?;
        Ok(pruned)
    }
}

/// Deletes every chunk that no blob's manifest lists, itself or through a group.
fn delete_unlisted_chunks(conn: &rusqlite::Connection) -> Result<usize, TraceFormatError> {
    let mut listed: HashSet<RawDigest> = HashSet::new();
    let mut groups: HashSet<RawDigest> = HashSet::new();
    {
        let mut stmt = conn.prepare("SELECT codec, payload FROM blobs WHERE codec IN (?1, ?2)")?;
        let mut rows = stmt.query(params![
            BlobCodec::Chunked.as_str(),
            BlobCodec::Grouped.as_str()
        ])?;
        while let Some(row) = rows.next()? {
            let codec: String = row.get(0)?;
            let manifest: Vec<u8> = row.get(1)?;
            let digests = manifest.as_chunks::<32>().0;
            listed.extend(digests);
            if codec == BlobCodec::Grouped.as_str() {
                groups.extend(digests);
            }
        }
        let mut stmt = conn.prepare("SELECT payload FROM chunks WHERE sha256 = ?1")?;
        for group in &groups {
            let manifest: Vec<u8> = stmt.query_row(params![hex_encode(group)], |r| r.get(0))?;
            listed.extend(manifest.as_chunks::<32>().0);
        }
    }
    let stored: Vec<String> = conn
        .prepare("SELECT sha256 FROM chunks")?
        .query_map([], |r| r.get(0))?
        .collect::<Result<_, _>>()?;
    let mut delete = conn.prepare("DELETE FROM chunks WHERE sha256 = ?1")?;
    let mut deleted = 0;
    for digest in stored {
        if !listed.contains(&crate::hex_decode(&digest)) {
            deleted += delete.execute(params![digest])?;
        }
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{RunMetadata, SpanLink, StepInput, StepKind};

    fn archive(path: &std::path::Path) -> TraceArchive {
        let mut archive = TraceArchive::open(path).expect("open");
        // Payloads of every codec: raw, deflated, chunked, and grouped.
        let text = |seed: u64, len: usize| -> String {
            let mut state = seed;
            (0..len)
                .map(|_| {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1);
                    char::from(b'a' + (state >> 59) as u8 % 26)
                })
                .collect()
        };
        let shared = text(1, 600_000);
        for (run, seed) in [("a", 2), ("b", 3)] {
            archive
                .create_run(&RunMetadata {
                    run_id: run.to_owned(),
                    agent_name: "x".to_owned(),
                    created_at_ms: 0,
                    parent_run_id: None,
                    fork_step_index: None,
                })
                .expect("run");
            for (step_index, own) in [(0, 10), (1, 1_000), (2, 40_000)] {
                archive
                    .append_step(
                        run,
                        &StepInput {
                            step_index,
                            kind: StepKind::ToolCall,
                            name: "n".to_owned(),
                            model_or_server: "t".to_owned(),
                            started_at_ms: 0,
                            duration_ms: 0,
                            ttft_ms: None,
                            input_tokens: 0,
                            output_tokens: 0,
                            cost_microdollars: 0,
                            replayed_from_cassette: false,
                            request_json: json!({"own": text(seed + u64::from(step_index), own)}),
                            response_json: json!({"shared": shared, "own": text(seed, own)}),
                            span: SpanLink::default(),
                        },
                    )
                    .expect("step");
            }
        }
        archive.fork_run("a", "a-fork", 2, 1).expect("fork");
        archive.checkpoint_and_truncate().expect("checkpoint");
        archive
    }

    #[test]
    fn deleting_runs_keeps_what_others_use() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.trace");
        let mut archive = archive(&path);
        let size = || std::fs::metadata(&path).expect("file").len();
        let before = (size(), archive.export_bundle().expect("export"));

        let err = archive.delete_runs(&["a".to_owned()]).expect_err("a fork");
        assert!(matches!(err, TraceFormatError::RunHasForks { .. }), "{err}");
        let err = archive
            .delete_runs(&["b".to_owned(), "gone".to_owned()])
            .expect_err("no such run");
        assert!(matches!(err, TraceFormatError::MissingRun(_)), "{err}");
        assert_eq!(
            archive.export_bundle().expect("export"),
            before.1,
            "nothing went"
        );

        let pruned = archive
            .delete_runs(&["a".to_owned(), "a-fork".to_owned()])
            .expect("delete");
        assert_eq!((pruned.runs, pruned.steps, pruned.blobs), (2, 5, 6));
        assert!(pruned.chunks > 0);
        archive.verify_integrity().expect("the rest is whole");
        assert!(size() < before.0, "{} of {}", size(), before.0);
        assert_eq!(archive.summarize_runs().expect("runs").len(), 1);

        archive.delete_runs(&["b".to_owned()]).expect("the last");
        let report = archive.verify_integrity().expect("empty");
        assert_eq!((report.blobs, report.chunks), (0, 0));
    }

    #[test]
    fn an_archive_in_use_is_left_alone() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("a.trace");
        let mut archive = archive(&path);
        let recorder = TraceArchive::open(&path).expect("a recorder");
        recorder.summarize_runs().expect("reads");
        archive
            .set_busy_timeout(std::time::Duration::from_millis(50))
            .expect("timeout");
        let err = archive.delete_runs(&["b".to_owned()]).expect_err("in use");
        assert!(matches!(err, TraceFormatError::ArchiveInUse), "{err}");
        drop(recorder);
        archive.delete_runs(&["b".to_owned()]).expect("free again");
        // And others can use it afterwards.
        TraceArchive::open(&path)
            .expect("open")
            .verify_integrity()
            .expect("verifies");
    }
}
