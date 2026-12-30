"""Offline replay and adversarial controls for arbitrary customer projections."""
from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from accept import issue, replay
from upgrade_format import canonical, digest, parse, read, validate_snapshot
from verify import ROOT

CASES = ROOT / "upgrades" / "retail"


def example(label="snapshot"):
    return read(CASES / f"{label}.json")


def bind(doc):
    doc["binding"].update(querySha256=digest(doc["query"]), inventorySha256=digest(doc["inventory"]))


def custom(doc, rows):
    bind(doc)
    r = dict(example("duckdb"), columns=doc["query"]["columns"], engine="external",
             version="trial+2.1", binding=doc["binding"], rows=rows)
    return replay([canonical(doc), canonical(r)])


class Upgrade(unittest.TestCase):
    def test_retained_snapshot(self):
        raw = [(CASES / f"{name}.json").read_bytes() for name in
               ("snapshot", "pyiceberg", "duckdb", "candidate")]
        report, proof = replay(raw)
        self.assertFalse(report["accepted"])
        self.assertTrue(report["verified"])
        self.assertEqual(report["expectedRows"], 78)
        self.assertEqual([r["observedRows"] for r in report["engines"]], [78, 78, 80])
        self.assertEqual([r["accepted"] for r in report["engines"]], [True, True, False])
        self.assertEqual(report["engines"][-1]["witness"], dict(
            row=["tea", 5, True], expected=30, observed=32, suppressedPositions=[[2, 2], [2, 34]]))
        for name in ("agree1", "refuted2", "omittedRefutes2", "withoutDeletes2"):
            self.assertIn(f"theorem {name} ".encode(), proof)
        self.assertIn(b"result0.compare result1", proof)

    def test_permutation_and_equal_count_skew(self):
        actual = example("duckdb")["rows"][::-1]
        self.assertTrue(custom(example(), actual)[0]["accepted"])
        # Keep every amount and the number of rows, change just one product name.
        actual[actual.index(["tea", 5, True])] = ["substitute", 5, True]
        report, _ = custom(example(), actual)
        e = report["engines"][0]
        self.assertFalse(e["accepted"])
        self.assertEqual(e["observedRows"], report["expectedRows"])
        self.assertEqual((e["witness"]["expected"], e["witness"]["observed"]), (30, 29))

    def test_provenance_and_certificate_reuse(self):
        path = CASES / "snapshot.json"
        with TemporaryDirectory() as tmp:
            proof = Path(tmp) / "New.lean"

            def call(label, flag, status):
                proc = subprocess.run([sys.executable, "-S", "scripts/accept.py", path, CASES / label, flag, proof],
                                      cwd=ROOT, text=True, capture_output=True)
                self.assertEqual(proc.returncode, status, proc.stderr)
                return proc

            first = call("duckdb.json", "--write", 0)
            self.assertEqual(first.stdout, call("duckdb.json", "--verify", 0).stdout)
            self.assertIn("certificate mismatch", call("pyiceberg.json", "--verify", 2).stderr)
            proof.write_text(proof.read_text() + "\n#eval 0\n")
            self.assertIn("certificate mismatch", call("duckdb.json", "--verify", 2).stderr)
            call("duckdb.json", "--write", 2)
            proof.unlink()
            call("candidate.json", "--write", 1)
            call("candidate.json", "--verify", 1)

    def test_scope_inheritance_and_repeated_positions(self):
        unmasked, actual = example("candidate")["rows"], example("duckdb")["rows"]
        for change in [dict(seq=1), dict(partition=["east"])]:
            doc = example()
            doc["inventory"]["deletes"][0].update(change)
            self.assertTrue(custom(doc, unmasked)[0]["accepted"])
        doc = example()
        doc["inventory"]["deletes"][0]["targets"].extend([[2, 2], [2, 34]])
        self.assertTrue(custom(doc, actual)[0]["accepted"])
        wrong, proof = custom(doc, unmasked)
        self.assertEqual(len(wrong["engines"][0]["witness"]["suppressedPositions"]), 2)
        self.assertIn(b"omittedRefutes0", proof)

    def test_absent_null_and_dense_deletes(self):
        doc = example()
        q = doc["query"]
        q["predicates"].append(dict(column="sku", op="isNull", value=None))
        self.assertTrue(custom(doc, [[None, 7, True]] * 16)[0]["accepted"])
        doc["inventory"]["deletes"][0]["targets"] = [[2, pos] for pos in reversed(range(128))]
        self.assertTrue(custom(doc, [])[0]["accepted"])
        bad, _ = custom(doc, [[None, 7, True]])
        self.assertEqual(bad["engines"][0]["witness"]["expected"], 0)
        self.assertEqual(len(bad["engines"][0]["witness"]["suppressedPositions"]), 8)

    def test_large_exact_types_and_escaped_names(self):
        doc = example()
        inv = doc["inventory"]
        selected = inv["files"][2]
        # Untrusted string values never become executable Lean text.
        text = 'row"\n#eval 0\n--'
        selected["rows"][3][2] = text
        selected["rows"][3][3] = 2**63-1
        doc["query"]["predicates"].append(dict(column="sku", op="eq", value=text))
        r, proof = custom(doc, [[text, 2**63-1, True]])
        self.assertTrue(r["accepted"])
        self.assertNotIn(b"#eval", proof)
        selected["rows"][3][3] = -(2**63)
        doc["query"]["predicates"][2] = dict(column="quantity", op="lt", value=0)
        self.assertTrue(custom(doc, [[text, -(2**63), True]])[0]["accepted"])

    def test_invalid_documents(self):
        for key in ("querySha256", "inventorySha256", "metadataSha256", "tableUuid", "snapshotId"):
            result = example("duckdb")
            result["binding"][key] = "foreign"
            with self.assertRaisesRegex(ValueError, "engine binding"):
                issue(example(), [result])
        for name, value in (("engine", "e\n#eval 0"), ("columns", ["foo"]),
                            ("rows", [["tea", True, 1]]), ("rows", [[None, 2**63, True]]),
                            ("rows", ["x"]), ("rows", [[None, None, True, False]]), ("extra", 1)):
            result = example("duckdb")
            result[name] = value
            with self.assertRaises(ValueError):
                issue(example(), [result])
        for raw in (b"null", b"\xff", b'{"v":1,"v":1}', b'{"x":NaN}', b'{"v":1.5}'):
            with self.assertRaises(ValueError):
                parse(raw)
        with self.assertRaises(ValueError):
            issue(example(), [])

    def test_inventory_mutations(self):
        doc = example()
        doc["inventory"]["files"][2]["rows"][0][2] = "renamed"
        with self.assertRaisesRegex(ValueError, "inventory binding"):
            validate_snapshot(doc)
        for mutate in (
            lambda d: d["query"]["predicates"][0].update(op="like"),
            lambda d: d["query"]["predicates"][0].update(value=None),
            lambda d: d["query"].update(columns=["sku", "sku"]),
            lambda d: d["inventory"]["columns"][0].update(type="float"),
            lambda d: d["inventory"]["files"][0].update(partition=["missing"]),
            lambda d: d["inventory"]["manifests"][0].update(live=0),
            lambda d: d["inventory"]["deletes"][0].update(seq=9),
            lambda d: d["inventory"]["deletes"][0].update(targets=[[2, 128]]),
            lambda d: d["inventory"]["artifacts"][1].update(path="../../external.parquet"),
            lambda d: d["inventory"]["columns"][0].update(id=3),
            lambda d: d["inventory"]["columns"][1].update(name="REGION"),
        ):
            doc = example()
            mutate(doc)
            bind(doc)
            with self.assertRaises(ValueError):
                validate_snapshot(doc)

    def test_all_predicate_operators(self):
        # Match a simple row oracle independently of the adapter's SQL operator mapping.
        doc = example()
        parts = doc["inventory"]["files"][2]["rows"]
        for op, pred, v in [
            ("isNull", lambda x: x is None, None),
            ("notNull", lambda x: x is not None, None),
            ("ge", lambda x: x is not None and x >= 7, 7),
            ("gt", lambda x: x is not None and x > 7, 7),
            ("le", lambda x: x is not None and x <= 7, 7),
            ("lt", lambda x: x is not None and x < 7, 7),
            ("eq", lambda x: x == 7, 7),
        ]:
            doc["query"]["predicates"][2] = dict(column="quantity", op=op, value=v)
            rows = [r[2:] for i, r in enumerate(parts) if i not in (2, 34) and pred(r[3]) and r[4] is not None]
            self.assertTrue(custom(deepcopy(doc), rows)[0]["accepted"])


if __name__ == "__main__":
    unittest.main()
