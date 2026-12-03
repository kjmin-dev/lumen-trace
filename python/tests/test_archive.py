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
        exported = json.loads((FIXTURES / "sample-bundle.json").read_text(encoding="utf-8"))
        self.assertEqual(bundle.to_json(), exported)
        self.assertEqual(load_trace_bundle(FIXTURES / "sample-bundle.json"), bundle)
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
        with self.assertRaisesRegex(TraceArchiveError, "format"):
            load_trace_bundle({"format": "other"})


if __name__ == "__main__":
    unittest.main()
