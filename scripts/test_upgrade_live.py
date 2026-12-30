"""Real Iceberg integration tests with packaged readers and a generated lineitem table."""
from collections import Counter
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog

from accept import replay
from fixture import build
from freeze import assert_unchanged, freeze, physical
import lineitem
from upgrade import collect
from upgrade_fixture import QUERY, write_table
from upgrade_format import canonical, read
from verify import ROOT

CASES = ROOT / "upgrades" / "retail"
LEGACY = Path(sys.prefix) / "legacy/bin/python"


class Integration(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()

    def run_capture(self, metadata, query, *args, code=0):
        command = [sys.executable, "scripts/upgrade.py", "--metadata", metadata, "--query", query, *args]
        proc = subprocess.run(command, capture_output=True, text=True, timeout=900, cwd=ROOT)
        self.assertEqual(proc.returncode, code, proc.stdout + proc.stderr)
        return json.loads(proc.stdout) if code != 2 else proc.stderr

    def test_row_groups_partitions_and_releases(self):
        root, out = self.base / "orders", self.base / "out"
        meta = write_table(root, 128)
        self.assertEqual(read(meta)["current-snapshot-id"], 303)
        result = self.run_capture(meta, root / "query.json", "--out", out, "--reader", LEGACY,
                                  "--certify", code=1)
        self.assertEqual(result["binding"]["snapshotId"], 202)
        self.assertEqual(result, read(out / "verdict.json"))
        self.assertIn("omittedRefutes2", (out / "acceptance.lean").read_text())
        snap, saved = read(out / "snapshot.json"), read(CASES / "snapshot.json")
        # New absolute URIs and Avro sync markers legitimately change the file fingerprints.
        self.assertNotEqual(snap["binding"]["metadataSha256"], saved["binding"]["metadataSha256"])
        for inv in (snap["inventory"], saved["inventory"]):
            del inv["artifacts"]
        self.assertEqual(snap["inventory"], saved["inventory"])
        self.assertEqual(snap["query"], saved["query"])
        for label in ("pyiceberg", "duckdb", "candidate"):
            row, archive = [read(folder / f"{label}.json") for folder in (out, CASES)]
            self.assertEqual(row["version"], archive["version"])
            self.assertEqual(Counter(map(tuple, row["rows"])), Counter(map(tuple, archive["rows"])))
        self.assertEqual([e["observedRows"] for e in result["engines"]], [78, 78, 80])
        self.assertEqual(result["engines"][2]["witness"]["suppressedPositions"], [[2, 2], [2, 34]])

    def test_frozen_snapshot_recheck(self):
        root, out = self.base / "orders", self.base / "out"
        meta = write_table(root, 35)
        q = root / "query.json"
        self.run_capture(meta, q, "--out", out, "--freeze-only")
        self.assertEqual(list(out.iterdir()), [out / "snapshot.json"])
        check = self.run_capture(meta, q, "--recheck", out / "snapshot.json")
        self.assertEqual(check["physicalRows"], 105)
        saved = read(out / "snapshot.json")
        # Even an innocuous metadata-only rewrite invalidates the byte binding.
        with meta.open("ab") as handle:
            handle.write(b" ")
        with self.assertRaisesRegex(ValueError, "snapshot bytes changed"):
            assert_unchanged(root, saved)
        err = self.run_capture(meta, q, "--recheck", out / "snapshot.json", code=2)
        self.assertIn("no longer matches", err)

    def test_projection_and_time_travel(self):
        root = self.base / "orders"
        meta = write_table(root, 35)
        q = dict(snapshotId=101, columns=["shipped", "sku"], predicates=[
            dict(column="quantity", op="isNull", value=None),
            dict(column="store_id", op="le", value=10)])
        docs = collect(meta, q)
        self.assertFalse(docs["snapshot"]["inventory"]["deletes"])
        self.assertEqual(docs["duckdb"]["rows"], [[True, "tea"]] * 5)
        report, _ = replay([canonical(d) for d in docs.values()])
        self.assertTrue(report["accepted"])
        q["snapshotId"] = 999999
        with self.assertRaisesRegex(ValueError, "snapshot ID"):
            collect(meta, q)

    def test_unpartitioned_and_unicode(self):
        meta = build(self.base / "unpartitioned", same_commit=True)
        q = dict(snapshotId=202, columns=["amount"], predicates=[])
        docs = collect(meta, q)
        report, _ = replay([canonical(d) for d in docs.values()])
        self.assertTrue(report["accepted"])
        self.assertEqual(report["expectedRows"], 10)
        meta = write_table(self.base / "unicode", 32)
        q = dict(snapshotId=202, columns=["store_id", "sku"],
                 predicates=[dict(column="sku", op="ge", value="茶")])
        docs = collect(meta, q)
        self.assertEqual(len(docs["pyiceberg"]["rows"]), 12)
        self.assertTrue(replay([canonical(d) for d in docs.values()])[0]["accepted"])

    def test_unsupported_and_foreign_inputs(self):
        root = self.base / "orders"
        meta = write_table(root, 8)
        original = read(meta)
        for mutate in (
            lambda t: t.update({"format-version": 3}),
            lambda t: t["properties"].update({"py-io-impl": "custom_io"}),
            lambda t: t["partition-specs"][0]["fields"][0].update(transform="bucket[3]"),
            lambda t: t["snapshots"][1].update({"manifest-list": "s3://unavailable/m.avro"}),
            lambda t: t["snapshots"][1].update({"manifest-list": (self.base / "elsewhere").as_uri()}),
        ):
            changed = deepcopy(original)
            mutate(changed)
            meta.write_bytes(canonical(changed))
            with self.assertRaises(ValueError):
                freeze(meta, QUERY)
        swapped = root / "changed.parquet"
        field = pa.field("qty", pa.int64(), metadata={b"PARQUET:field_id": b"3"})
        pq.write_table(pa.table({"qty": [100]}, schema=pa.schema([field])), swapped)
        with self.assertRaisesRegex(ValueError, "field ID"):
            physical(swapped, [dict(id=8, name="qty", type="long")], 1)

    def test_physical_row_boundary(self):
        catalog = SqlCatalog("local", uri="sqlite:///:memory:", warehouse=(self.base / "wh").as_uri())
        self.addCleanup(catalog.close)
        catalog.create_namespace("business")
        data = pa.table({"region_code": pa.array(list(range(256)) * 256, type=pa.int32())})
        table = catalog.create_table("business.payments", schema=data.schema,
                                     properties={"format-version": "2"})
        table.append(data)
        meta = Path(urlsplit(table.metadata_location).path)
        q = dict(snapshotId=table.current_snapshot().snapshot_id, columns=["region_code"],
                 predicates=[dict(column="region_code", op="eq", value=5)])
        docs = collect(meta, q)
        self.assertEqual(len(docs["snapshot"]["inventory"]["files"][0]["rows"]), 65536)
        verified, _ = replay([canonical(d) for d in docs.values()])
        self.assertTrue(verified["accepted"] and verified["verified"])
        self.assertEqual(verified["expectedRows"], 256)
        table.append(data.slice(0, 1))
        q["snapshotId"] = table.current_snapshot().snapshot_id
        with self.assertRaisesRegex(ValueError, "physical row budget"):
            freeze(Path(urlsplit(table.metadata_location).path), q)

    def test_catalog_lineitem(self):
        root = self.base / "benchmark"
        meta = lineitem.build(root)
        out = self.base / "measured"
        result = self.run_capture(meta, root / "query.json", "--out", out, "--certify")
        self.assertTrue(result["verified"] and result["accepted"])
        self.assertEqual(result["expectedRows"], 882)
        snap = read(out / "snapshot.json")
        self.assertEqual(sorted(len(f["rows"]) for f in snap["inventory"]["files"]), [3000, 3005])
        self.assertEqual(len(set(map(tuple, read(out / "duckdb.json")["rows"]))), 322)
        self.assertIn("theorem agree1", (out / "acceptance.lean").read_text())


if __name__ == "__main__":
    unittest.main()
