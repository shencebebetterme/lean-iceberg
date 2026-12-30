"""Fresh v2 manifests, independent Parquet reads and historical DuckDB reconciliation."""
from collections import Counter
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

import fastavro

from accept import replay
from equality_fixture import QUERY, write_table
from freeze import assert_unchanged, freeze
from upgrade import collect
from upgrade_format import EQUALITY, SNAPSHOT, canonical, read
from verify import ROOT

CASES = ROOT / "upgrades" / "equality"
LEGACY = Path(sys.prefix) / "legacy/bin/python"


def rewrite(path, mutate):
    """Write a real Avro file with one deliberately inconsistent detail."""
    with path.open("rb") as stream:
        reader = fastavro.reader(stream)
        rows = list(reader)
        props = {k: v for k, v in reader.metadata.items() if not k.startswith("avro.")}
        schema = reader.writer_schema
    mutate(schema, rows)
    with path.open("wb") as stream:
        fastavro.writer(stream, schema, rows, metadata=props)


class EqualityLive(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()

    def run_cli(self, meta, out, *args, status):
        command = [sys.executable, "scripts/upgrade.py", "--metadata", meta,
                   "--query", meta.parent.parent / "query.json", "--out", out, "--certify", *args]
        proc = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, timeout=900)
        self.assertEqual(proc.returncode, status, proc.stdout + proc.stderr)
        return json.loads(proc.stdout)

    def test_replay_live_releases(self):
        root, out = self.base / "table", self.base / "out"
        meta = write_table(root)
        verdict = self.run_cli(meta, out, "--duckdb-reader", LEGACY, status=1)
        self.assertTrue(verdict["verified"])
        self.assertFalse(verdict["accepted"])
        self.assertEqual([e["observedRows"] for e in verdict["engines"]], [18, 12])
        self.assertEqual(verdict["engines"][1]["witness"]["survivingPositions"], [[1, 0], [1, 1]])
        self.assertEqual(verdict, read(out / "verdict.json"))
        for key in ("duckdb", "candidate", "snapshot"):
            actual, saved = [read(path / (key + ".json")) for path in (out, CASES)]
            if key == "snapshot":
                for record in (actual, saved):
                    del record["inventory"]["artifacts"]
                self.assertEqual(actual["inventory"], saved["inventory"])
            else:
                self.assertEqual(actual["version"], saved["version"])
                self.assertEqual(Counter(map(tuple, actual["rows"])), Counter(map(tuple, saved["rows"])))
        with (root / "data/pair.parquet").open("ab") as f:
            f.write(b" ")
        with self.assertRaisesRegex(ValueError, "snapshot bytes changed"):
            assert_unchanged(root, read(out / "snapshot.json"))

    def test_unsupported_reader_is_unavailable(self):
        meta = write_table(self.base / "orders")
        out = self.base / "default"
        verdict = self.run_cli(meta, out, status=2)
        self.assertFalse(out.exists())
        self.assertEqual(verdict["status"], "unavailable")
        self.assertEqual(verdict["reason"], "equality-deletes-unsupported")
        self.assertEqual((verdict["engine"], verdict["version"]), ("pyiceberg", "0.12.0"))
        self.assertFalse(verdict["verified"])
        self.assertNotIn("accepted", verdict)
        current = self.run_cli(meta, self.base / "duck", "--duckdb-only", status=0)
        self.assertTrue(current["accepted"])
        self.assertEqual(current["binding"], verdict["binding"])

    def test_partition_global_and_no_partition(self):
        for scope, total in (("partition", 18), ("global", 17), ("unpartitioned", 14)):
            meta = write_table(self.base / scope, scope=scope)
            docs = collect(meta, QUERY, duckdb_only=True)
            snap = docs["snapshot"]
            self.assertEqual(snap["format"], EQUALITY)
            self.assertEqual(snap["inventory"]["equalityDeletes"][0]["rows"][0], [None, 1])
            # Logical projection excludes both key fields. The independent
            # scan still reads the actual values and ignores payload columns.
            self.assertEqual([c["id"] for c in snap["inventory"]["columns"]], [1, 3, 4, 5])
            report, _ = replay([canonical(d) for d in docs.values()])
            self.assertTrue(report["accepted"])
            self.assertEqual(report["expectedRows"], total)
            rows = docs["duckdb"]["rows"]
            self.assertEqual(["east", 140] in rows, scope == "partition")
            self.assertEqual(["east", 130] in rows, scope != "unpartitioned")
            self.assertIn(["west", 110], rows)  # same null coupon, different store
            self.assertIn(["west", 120], rows)  # same store, different coupon
            self.assertIn(["west", 25], rows)   # same commit as equality deletes
            self.assertIn(["west", 35], rows)   # later commit
            self.assertNotIn(["west", 27], rows)  # same commit as position delete
            self.assertNotIn(["west", 100], rows)

    def test_historical_snapshots_and_rewrite(self):
        meta = write_table(self.base / "orders")
        before = collect(meta, dict(QUERY, snapshotId=101))
        self.assertEqual(before["snapshot"]["format"], SNAPSHOT)
        self.assertNotIn("equalityDeletes", before["snapshot"]["inventory"])
        self.assertEqual(before["pyiceberg"]["rows"].count(["west", 100]), 3)
        self.assertTrue(replay([canonical(d) for d in before.values()])[0]["accepted"])
        middle = collect(meta, dict(QUERY, snapshotId=202), duckdb_only=True)
        self.assertEqual(middle["snapshot"]["inventory"]["files"][-1]["path"], "data/p-prior.parquet")
        self.assertEqual(len(middle["duckdb"]["rows"]), 15)
        self.assertTrue(replay([canonical(d) for d in middle.values()])[0]["accepted"])
        nullable = dict(QUERY, columns=["coupon", "store"],
                        predicates=[dict(column="coupon", op="isNull", value=None)])
        current = collect(meta, nullable, duckdb_only=True)
        inv = current["snapshot"]["inventory"]
        self.assertEqual(inv["manifests"][-1]["removed"], 1)
        self.assertEqual(inv["manifests"][-1]["seq"], 3)
        self.assertEqual(inv["files"][-1]["seq"], 1)
        self.assertEqual(inv["files"][-1]["path"], "data/e-rewrite.parquet")
        self.assertEqual(len(current["duckdb"]["rows"]), 8)
        self.assertTrue(replay([canonical(d) for d in current.values()])[0]["accepted"])

    def test_dense_composite_key(self):
        meta = write_table(self.base / "orders", dense=True)
        docs = collect(meta, QUERY, duckdb_only=True)
        self.assertEqual(sum(len(f["rows"]) for f in docs["snapshot"]["inventory"]["files"]), 65536)
        self.assertEqual(Counter(map(tuple, docs["duckdb"]["rows"])),
                         Counter(map(tuple, read(CASES / "duckdb.json")["rows"])))
        report, _ = replay([canonical(d) for d in docs.values()])
        self.assertTrue(report["accepted"])
        self.assertEqual(report["expectedRows"], 18)

    def test_reject_changed_manifest_schema_and_ids(self):
        def long_ids(schema, _rows):
            data, = [f for f in schema["fields"] if f["name"] == "data_file"]
            ids, = [f for f in data["type"]["fields"] if f["name"] == "equality_ids"]
            ids["type"][1]["items"] = "long"

        def ids(values):
            return lambda _s, rows: rows[0]["data_file"].update(equality_ids=values)

        for i, (mutate, error) in enumerate((
            (long_ids, "list<136: int>"),
            (ids([4, 4]), "duplicate equality"),
            (ids([4, 999]), "unknown, dropped or nested"),
            (ids([4, 2]), "missing selected Parquet field ID"),
            (ids([]), "expected 1..16"),
        )):
            meta = write_table(self.base / str(i))
            manifest = meta.parent / "manifest-2-1.avro"
            rewrite(manifest, mutate)

            def fix_size(_schema, rows):
                changed, = [r for r in rows if r["manifest_path"] == manifest.as_uri()]
                changed.update(manifest_length=manifest.stat().st_size)

            rewrite(meta.parent / "snap-303.avro", fix_size)
            with self.assertRaisesRegex(ValueError, error):
                freeze(meta, QUERY)


if __name__ == "__main__":
    unittest.main()
