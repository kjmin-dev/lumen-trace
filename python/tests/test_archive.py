import hashlib
import json
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

from lumen_trace import (
    TraceArchiveError,
    compute_cassette_key,
    load_trace_bundle,
    read_trace_archive,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"


class ArchiveTest(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)

    @staticmethod
    def edit(path: Path, sql: str, params: tuple = ()) -> None:
        db = sqlite3.connect(path)
        try:
            with db:
                db.execute(sql, params)
        finally:
            db.close()

    def copy(self) -> Path:
        path = self.dir / "sample.trace"
        shutil.copyfile(FIXTURES / "sample.trace", path)
        return path

    def test_the_sample_archive_reads_as_its_exported_bundle(self) -> None:
        # `sample.trace` holds a chunked payload as well as deflated and plain ones.
        bundle = read_trace_archive(FIXTURES / "sample.trace")
        self.assertEqual(load_trace_bundle(FIXTURES / "sample-bundle.json"), bundle)
        self.assertEqual(load_trace_bundle(json.loads(json.dumps(bundle.to_json()))), bundle)
        db = sqlite3.connect(FIXTURES / "sample.trace")
        self.addCleanup(db.close)
        codecs = {row[0] for row in db.execute("SELECT codec FROM blobs")}
        self.assertIn("chunked", codecs)

    def test_cassette_keys_in_the_archive_are_recomputable(self) -> None:
        for run in read_trace_archive(FIXTURES / "sample.trace").runs:
            for step in run.steps:
                with self.subTest(run=run.run_id, step=step.step_index):
                    self.assertEqual(
                        compute_cassette_key(step.kind, step.model_or_server, step.request),
                        step.cassette_key,
                    )

    def test_a_manifest_in_groups_is_joined(self) -> None:
        path = self.copy()
        before = read_trace_archive(path)
        db = sqlite3.connect(path)
        self.addCleanup(db.close)
        with db:
            for digest, manifest in db.execute(
                "SELECT sha256, payload FROM blobs WHERE codec = 'chunked'"
            ).fetchall():
                groups = [manifest[:64], manifest[64:]]
                hashes = [hashlib.sha256(group).digest() for group in groups]
                for name, group in zip(hashes, groups, strict=True):
                    db.execute(
                        "INSERT INTO chunks VALUES (?, 'none', ?, ?)",
                        (name.hex(), len(group), group),
                    )
                db.execute(
                    "UPDATE blobs SET codec = 'grouped', payload = ? WHERE sha256 = ?",
                    (b"".join(hashes), digest),
                )
        self.assertEqual(read_trace_archive(path), before)

    def test_outcomes_and_parents_are_read_where_archives_have_them(self) -> None:
        path = self.copy()
        db = sqlite3.connect(path)
        self.addCleanup(db.close)
        with db:
            db.execute("UPDATE steps SET span_id = 'a' || step_index, parent_span_id = 'a0'")
            db.execute("UPDATE steps SET outcome = 'error' WHERE step_index = 1")
        steps = read_trace_archive(path).runs[0].steps
        self.assertEqual(
            [(step.outcome, step.parent_step_index) for step in steps[:3]],
            [("ok", None), ("error", 0), ("ok", 0)],
        )
        with db:
            for column in ("outcome", "span_id", "parent_span_id"):
                db.execute(f"ALTER TABLE steps DROP COLUMN {column}")
            db.execute("UPDATE meta SET value = '3' WHERE key = 'schema_version'")
        step = read_trace_archive(path).runs[0].steps[0]
        self.assertEqual((step.outcome, step.parent_step_index), (None, None))

    def test_tampered_payloads_are_refused(self) -> None:
        path = self.copy()
        self.edit(
            path,
            "UPDATE blobs SET payload = CAST(? AS BLOB) "
            "WHERE sha256 = (SELECT sha256 FROM blobs WHERE codec = 'none' LIMIT 1)",
            (b'{"tampered":1}',),
        )
        with self.assertRaisesRegex(TraceArchiveError, "corrupt|mismatch"):
            read_trace_archive(path)

    def test_missing_chunks_and_newer_schemas_are_refused(self) -> None:
        path = self.copy()
        self.edit(path, "DELETE FROM chunks WHERE rowid = (SELECT MIN(rowid) FROM chunks)")
        with self.assertRaisesRegex(TraceArchiveError, "missing"):
            read_trace_archive(path)
        path = self.copy()
        self.edit(path, "UPDATE meta SET value = '99' WHERE key = 'schema_version'")
        with self.assertRaisesRegex(TraceArchiveError, "newer"):
            read_trace_archive(path)
        not_an_archive = self.dir / "empty.trace"
        sqlite3.connect(not_an_archive).close()
        with self.assertRaisesRegex(TraceArchiveError, "schema version"):
            read_trace_archive(not_an_archive)

    def test_bundles_are_validated(self) -> None:
        exported = json.loads((FIXTURES / "sample-bundle.json").read_text(encoding="utf-8"))
        exported["runs"][0]["steps"][0]["kind"] = "teleport"
        with self.assertRaisesRegex(TraceArchiveError, r"\$\.runs\[0\]\.steps\[0\]\.kind"):
            load_trace_bundle(exported)
        exported = json.loads((FIXTURES / "sample-bundle.json").read_text(encoding="utf-8"))
        exported["payloads"].clear()
        with self.assertRaisesRegex(TraceArchiveError, r"steps\[0\]: no payload"):
            load_trace_bundle(exported)
        with self.assertRaisesRegex(TraceArchiveError, "format"):
            load_trace_bundle({"format": "other"})


if __name__ == "__main__":
    unittest.main()
