"""Offline regression suite for typed replay, membership and certificate binding."""
from hashlib import sha256
from itertools import product
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from model import audit
from verify import ROOT, replay


def read(name):
    return (ROOT / "examples" / f"{name}.json").read_bytes()


def load(name):
    return json.loads(read(name))


def raw(t):
    return json.dumps(t, sort_keys=True).encode()


class Protocol(unittest.TestCase):
    def test_invalid_json(self):
        good = read("good")
        for malformed in (b"", b"[]", b"null", b"\xff", b"{}", good[:-10], good + b"{}",
                          good.replace(b'"seq": 2', b'"seq": 2, "seq": 2', 1),
                          good.replace(b'"minimum": 7', b'"minimum": 7.0'),
                          good.replace(b'"limit": 2', b'"limit": NaN')):
            with self.subTest(raw=malformed[:24]), self.assertRaises(ValueError):
                replay(malformed)

    def test_contract(self):
        cases = [
            (("extra",), 0),
            (("query", "extra"), False),
            (("query", "pushdown"), 1),
            (("query", "minimum"), -(2**63) - 1),
            (("query", "limit"), 65),
            (("source", "pyiceberg"), "0.10.0\n#check 0"),
            (("files", 0, "path"), "../other.parquet"),
            (("files", 1, "path"), "data/part-0.parquet"),
            (("files", 0, "values"), []),
            (("files", 0, "values", 2), False),
            (("files", 1, "values"), [0] * 64),
            (("deletes", 0, "targets"), [[1, 2], [0, 1]]),
            (("deletes", 0, "targets", 1), [1, 7]),
            (("deletes", 0, "targets", 1, 0), False),
            (("tasks", 1, "file"), 0),
            (("tasks", 0, "deletes"), [1]),
            (("tasks", 0, "deletes"), [0, 0]),
            (("loaded", 0), [-1, 1]),
            (("scan", 0, 2), 2**63),
            (("page", 1), [1, 3]),
            (("duck", 1, 2), None),
            (("duckPage", 0), {"file": 1, "ordinal": 2, "amount": 8}),
        ]
        for path, v in cases:
            t = load("good")
            x = t
            for part in path[:-1]:
                x = x[part]
            x[path[-1]] = v
            with self.subTest(path=path), self.assertRaises(ValueError):
                replay(raw(t))

    def test_substitution(self):
        good = read("good")
        report, proof = replay(good)
        self.assertTrue(report["accepted"])
        other = raw(load("good"))
        _, compact = replay(other)
        self.assertEqual(proof.splitlines()[1:], compact.splitlines()[1:])
        self.assertNotEqual(proof, compact)
        for source, wrong in ((other, proof), (good, compact), (good, proof + b"-- edited"),
                              (good, proof.replace(b"minimum := 7", b"minimum := 6")),
                              (good, proof.replace(b"result", b"other"))):
            with self.assertRaisesRegex(ValueError, "certificate mismatch"):
                replay(source, wrong)


class Semantics(unittest.TestCase):
    def test_replay_originals_and_verdict(self):
        for name in ("good", "alternate", "bad", "baseline"):
            with self.subTest(name=name):
                t = load(name)
                r = audit(t)
                self.assertTrue(r["sameAmounts"])
                self.assertEqual(r["accepted"], name != "bad")
                self.assertEqual(r["expectedPage"], [[1, 3, 8], [1, 4, 8]])
                self.assertEqual(r["expected"], [[1, 3, 8], [1, 4, 8], [1, 6, 8]])
                self.assertEqual(r["resurrected"], [[1, 2, 8]] if name == "bad" else [])
                self.assertEqual(r["failed"], ["fullScan", "page"] if name == "bad" else [])
        self.assertEqual(audit(load("good"))["handoffs"], [[1, 2, [0]]])
        self.assertEqual(audit(load("bad"))["handoffs"], [[1, 2, []]])
        self.assertEqual(audit(load("alternate"))["handoffs"], [])
        self.assertEqual(load("good")["tasks"][1]["deletes"], [])
        self.assertEqual(load("bad")["tasks"], [dict(file=1, deletes=[])])
        self.assertEqual(load("baseline")["deletes"][0]["seq"], 3)

    def test_attachment_space(self):
        # Independently enumerate each file as absent, scheduled without a
        # delete, or scheduled with the single mixed position delete.
        selected = [[0, 3, 7], [0, 4, 51], [1, 3, 8], [1, 4, 8], [1, 6, 8]]
        ghosts = [[0, 1, 42], [1, 2, 8]]
        for pushed, a, b in product([False, True], [-1, 0, 1], [-1, 0, 1]):
            t = load("good")
            t["query"]["pushdown"] = pushed
            t["tasks"] = [dict(file=i, deletes=[0] if state else [])
                          for i, state in enumerate([a, b]) if state >= 0]
            opened = max(a, b) == 1
            if not opened:
                t["loaded"] = []
            rows = selected if opened else selected + ghosts
            t["scan"] = [row for row in sorted(rows) if (a, b)[row[0]] >= 0 and row[0] >= int(pushed)]
            t["page"] = [r for r in t["scan"] if r[0] == 1][:2]
            r = audit(t)
            self.assertEqual(r["accepted"], opened and b >= 0 and (pushed or a >= 0))
            self.assertFalse({"execution", "attached"}.intersection(r["failed"]))

    def test_order_bag_and_page(self):
        t = load("good")
        for name in ("tasks", "loaded", "scan", "duck"):
            t[name].reverse()
        self.assertTrue(replay(raw(t))[0]["accepted"])
        t["page"].reverse()
        report, _ = replay(raw(t))
        self.assertEqual(report["failed"], ["page"])
        self.assertTrue(report["sameAmounts"])
        t["page"].reverse()
        # The same count, sum, and amounts are insufficient for bag equality.
        t["scan"][0] = t["scan"][1]
        self.assertEqual(replay(raw(t))[0]["failed"], ["execution", "fullScan"])

    def test_external_checks(self):
        for changed, value, causes in [
            ("snapshot", dict(id=202, sequence=1), ["snapshot"]),
            ("loaded", [[1, 2]], ["attached", "execution"]),
            ("duck", [[1, 3, 8]] * 3, ["duck"]),
            ("duckPage", [], ["duckPage"]),
            ("page", [], ["page"]),
        ]:
            t = load("good")
            t[changed] = value
            with self.subTest(field=changed):
                self.assertEqual(replay(raw(t))[0]["failed"], causes)

    def test_inclusive_age_and_null_offsets(self):
        t = load("alternate")
        t["snapshot"]["sequence"] = 5
        t["files"] = [dict(path="a.parquet", seq=4, values=[None, -(2**63), 7, 2**63 - 1])]
        t["query"].update(minimum=-(2**63), fromFile=0, limit=4)
        t["deletes"] = [
            dict(path="d0.parquet", seq=3, targets=[[0, 1]]),
            dict(path="d1.parquet", seq=4, targets=[[0, 2]]),
            dict(path="d2.parquet", seq=5, targets=[[0, 2]]),
        ]
        t["tasks"] = [dict(file=0, deletes=[1, 2])]
        t["loaded"] = [[0, 2], [0, 2]]
        t["page"] = t["scan"] = t["duck"] = t["duckPage"] = [[0, 1, -(2**63)], [0, 3, 2**63 - 1]]
        self.assertTrue(replay(raw(t))[0]["accepted"])
        t["deletes"][0]["seq"] = 4
        r, proof = replay(raw(t))
        self.assertFalse(r["accepted"])
        self.assertEqual(r["resurrected"], [[0, 1, -(2**63)]])
        self.assertIn(b"Iceberg.leak_invalid", proof)

    def test_capacity_and_shared_masks(self):
        t = load("good")
        rows = [[i, j, 2**63 - 1] for i in range(8) for j in range(8)]
        t.update(files=[dict(path=f"f{i}.parquet", seq=1, values=[2**63 - 1] * 8) for i in range(8)],
                 deletes=[], tasks=[dict(file=i, deletes=[]) for i in range(8)],
                 loaded=[], scan=rows[::-1], page=rows, duck=rows[::-1], duckPage=rows,
                 query=dict(limit=64, fromFile=0, pushdown=True, minimum=0))
        self.assertTrue(replay(raw(t))[0]["accepted"])
        t["deletes"] = [dict(path=f"d{i}.parquet", seq=2, targets=[[i, j] for j in range(8)])
                        for i in range(8)]
        t["tasks"][0]["deletes"] = list(range(8))
        t.update(loaded=[r[:2] for r in rows[::-1]], scan=[], page=[], duck=[], duckPage=[])
        report, _ = replay(raw(t))
        self.assertTrue(report["accepted"])
        self.assertEqual(len(report["handoffs"]), 56)

    def test_empty_and_no_position_delete(self):
        t = load("alternate")
        t["query"].update(minimum=90, limit=0)
        for field in ("tasks", "loaded", "scan", "page", "duck", "duckPage", "deletes"):
            t[field] = []
        self.assertTrue(replay(raw(t))[0]["accepted"])


class Commands(unittest.TestCase):
    def run_cli(self, cwd, code, program, *args):
        p = subprocess.run([sys.executable, "-S", str(ROOT / "scripts" / program), *args],
                           cwd=cwd, capture_output=True, timeout=240)
        self.assertEqual(p.returncode, code, p.stderr.decode())
        return json.loads(p.stdout) if code != 2 else p.stderr.decode()

    def test_roundtrip(self):
        with TemporaryDirectory() as path:
            cwd = Path(path)
            for name in ("good", "alternate", "bad", "baseline"):
                file = ROOT / "examples" / (name + ".json")
                proof = cwd / (name + ".lean")
                code = int(name == "bad")
                out = self.run_cli(cwd, code, "verify.py", file, "--write", proof)
                self.assertEqual(out, dict(audit(load(name)), verified=True))
                header = "-- input-sha256 " + sha256(read(name)).hexdigest()
                self.assertEqual(proof.read_text().splitlines()[0], header)
                self.assertEqual(out, self.run_cli(cwd, code, "verify.py", file, "--verify", proof))
                stored = proof.read_bytes()
                self.assertIn("certificate mismatch", self.run_cli(
                    cwd, 2, "verify.py", ROOT / "examples" / ("alternate.json" if name == "good" else "good.json"),
                    "--verify", proof))
                if name == "bad":
                    self.assertIn(b"theorem uncovered", stored)
                    self.assertIn(b"theorem pageMismatch", stored)
                if name == "good":
                    self.run_cli(cwd, 2, "verify.py", file, "--write", proof)
                self.assertEqual(stored, proof.read_bytes())
            forged = cwd / "forged.lean"
            positive = (cwd / "good.lean").read_bytes()
            negative = (cwd / "bad.lean").read_bytes()
            forged.write_bytes(positive[:positive.index(b"\n")] + negative[negative.index(b"\n"):])
            self.assertIn("certificate mismatch", self.run_cli(
                cwd, 2, "verify.py", ROOT / "examples/good.json", "--verify", forged))
            self.run_cli(cwd, 2, "verify.py", forged)

    def test_compare(self):
        with TemporaryDirectory() as cwd:
            good = ROOT / "examples/good.json"
            proof = Path(cwd) / "Pair.lean"
            report = self.run_cli(cwd, 1, "compare.py", good, ROOT / "examples/bad.json", "--write", proof)
            self.assertEqual(report["sameAmounts"], True)
            self.assertFalse(report["samePage"])
            self.assertFalse(report["sameRows"])
            self.assertIn("theorem page_refutes", proof.read_text())
            same = self.run_cli(cwd, 0, "compare.py", good, ROOT / "examples/alternate.json")
            self.assertTrue(same["samePage"] and same["sameRows"] and same["sameAmounts"])
            self.assertIn("different snapshot", self.run_cli(cwd, 2, "compare.py", good,
                                                              ROOT / "examples/baseline.json"))


if __name__ == "__main__":
    unittest.main()
