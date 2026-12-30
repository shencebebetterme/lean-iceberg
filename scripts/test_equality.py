"""Offline checks against captured, unmodified DuckDB and Spark observations."""
from copy import deepcopy
import unittest

from accept import replay
from upgrade_format import EQUALITY, SNAPSHOT, canonical, digest, read, validate_snapshot
from verify import ROOT

CASES = ROOT / "upgrades" / "equality"


def case(name="snapshot"):
    return read(CASES / (name + ".json"))


def bind(doc):
    doc["binding"]["inventorySha256"] = digest(doc["inventory"])


def check(doc, rows):
    bind(doc)
    result = dict(case("duckdb"), engine="control", version="1", binding=doc["binding"], rows=rows)
    return replay([canonical(doc), canonical(result)])


class Equality(unittest.TestCase):
    def test_measured_releases(self):
        inputs = [(CASES / (name + ".json")).read_bytes()
                  for name in ("snapshot", "duckdb", "spark", "candidate")]
        verdict, proof = replay(inputs)
        self.assertTrue(verdict["verified"])
        self.assertFalse(verdict["accepted"])
        self.assertEqual(verdict["expectedRows"], 18)
        self.assertEqual([x["accepted"] for x in verdict["engines"]], [True, True, False])
        self.assertEqual([x["observedRows"] for x in verdict["engines"]], [18, 18, 12])
        self.assertEqual(verdict["engines"][2]["witness"], dict(
            row=["east", 100], expected=2, observed=0, suppressedPositions=[],
            survivingPositions=[[1, 0], [1, 1]]))
        for name in ("layout", "exactCounts", "physicalCount0", "agree1", "survivingSound2", "refuted2"):
            self.assertIn(("theorem " + name + " ").encode(), proof)
        self.assertEqual(replay(inputs, proof)[0], verdict)
        with self.assertRaisesRegex(ValueError, "certificate mismatch"):
            replay([inputs[0], inputs[2], inputs[1], inputs[3]], proof)

    def test_mask_union_and_strict_age(self):
        doc = case()
        inv = doc["inventory"]
        rows = case("duckdb")["rows"]
        # Position 0 matches a position delete AND the same null key twice.
        revived = rows + [["west", 100]] * 3
        verdict, proof = check(doc, revived)
        self.assertEqual(verdict["engines"][0]["witness"], dict(
            row=["west", 100], expected=0, observed=3, survivingPositions=[],
            suppressedPositions=[[0, 0], [0, 1], [4, 0]]))
        self.assertIn(b"theorem suppressedSound0", proof)
        # Lower only the pair delete's data sequence to match the old files.
        # The overlapping position delete still hides offset zero.
        inv["equalityDeletes"][0]["seq"] = 1
        self.assertTrue(check(doc, rows + [["west", 100], ["west", 100], ["west", 130]])[0]["accepted"])
        # A rewrite's file commit is newer. Only the data sequence matters.
        doc = case()
        doc["inventory"]["files"][4]["seq"] = 3
        self.assertTrue(check(doc, rows + [["west", 100]])[0]["accepted"])

    def test_partition_reassignment_and_global(self):
        doc = case()
        d = doc["inventory"]["equalityDeletes"][1]
        rows = case("duckdb")["rows"]
        d["partition"] = ["east"]
        verdict, _ = check(doc, rows)
        self.assertFalse(verdict["accepted"])
        self.assertEqual(verdict["expectedRows"], 18)  # wrong partition, same total
        rows.remove(["east", 140])
        self.assertTrue(check(doc, rows + [["west", 140]])[0]["accepted"])
        d.update(partition=[], specId=9)
        self.assertTrue(check(doc, rows)[0]["accepted"])

    def test_null_partition_is_local(self):
        doc = case()
        inv = doc["inventory"]
        inv["columns"][0]["required"] = False
        # A one-field partition containing null is still distinct from [].
        for f in inv["files"] + inv["deletes"] + inv["equalityDeletes"]:
            if f["partition"] == ["west"]:
                f["partition"] = [None]
        for f in inv["files"]:
            for row in f["rows"]:
                row[0] = f["partition"][0]
        rows = [[None if region == "west" else region, net] for region, net in case("duckdb")["rows"]]
        self.assertTrue(check(doc, rows)[0]["accepted"])
        self.assertEqual(rows.count(["east", 100]), 2)

    def test_field_order_null_and_exact_keys(self):
        doc = case()
        inv = doc["inventory"]
        pair, single = inv["equalityDeletes"]
        self.assertEqual(pair["equalityIds"], [4, 3])
        self.assertEqual([c["id"] for c in inv["columns"]], [1, 3, 4, 5])
        rows = case("duckdb")["rows"]
        pair["rows"].pop(2)
        pair["equalityIds"].reverse()
        for key in pair["rows"]:
            key.reverse()
        self.assertTrue(check(doc, rows)[0]["accepted"])
        # Same key relation, now using a 38-digit decimal and a nullable date.
        inv["columns"][1]["type"] = "decimal(38, 2)"
        inv["columns"][2]["type"] = "date"
        days = {None: None, "tea": "1969-12-31", "sale": "2000-02-29", "full": "2024-01-01", "茶": "2025-01-01"}

        def price(value):
            return str(10**35 + value) + ".01"

        for f in inv["files"]:
            for row in f["rows"]:
                row[1], row[2] = price(row[1]), days[row[2]]
        for row in pair["rows"]:
            row[0], row[1] = price(row[0]), days[row[1]]
        single["rows"][0][0] = price(4)
        self.assertTrue(check(doc, rows)[0]["accepted"])

    def test_invalid_key_evidence(self):
        doc = case()
        self.assertEqual(doc["format"], EQUALITY)
        for mutate in (
            lambda a: a.update(equalityIds=[]),
            lambda a: a.update(equalityIds=[3, 3]),
            lambda a: a.update(equalityIds=[4, 2]),
            lambda a: a.update(equalityIds=[4, True]),
            lambda a: a.update(rows=[[None]]),
            lambda a: a.update(rows=[[None, True]]),
            lambda a: a.update(rows=[["coupon", None]]),
            lambda a: a.update(seq=3),
            lambda a: a.update(partition=[]),
            lambda a: a.update(specId=1),
            lambda a: a.update(specId=1, partition=[]),  # same manifest as local position file
            lambda a: a.update(manifest=0),
            lambda a: a.update(extra="invalid"),
        ):
            changed = deepcopy(doc)
            mutate(changed["inventory"]["equalityDeletes"][0])
            bind(changed)
            with self.assertRaises(ValueError):
                validate_snapshot(changed)
        doc["format"] = SNAPSHOT
        with self.assertRaises(ValueError):
            validate_snapshot(doc)
        doc = case()
        doc["inventory"]["equalityDeletes"] = []
        bind(doc)
        with self.assertRaises(ValueError):
            validate_snapshot(doc)
        doc = case()
        doc["inventory"]["equalityDeletes"][0]["rows"] *= 2000
        doc["inventory"]["files"][1]["rows"] *= 6
        bind(doc)
        with self.assertRaisesRegex(ValueError, "comparison budget"):
            validate_snapshot(doc)


if __name__ == "__main__":
    unittest.main()
