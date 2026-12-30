"""Check a frozen snapshot against one or more observations. No database required."""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date
from hashlib import sha256
import json
import operator
import os
from pathlib import Path
import subprocess

from upgrade_format import (
    DECIMAL, EQUALITY, MAX_BYTES, parse, typed, validate_result, validate_snapshot,
)
from verify import ROOT, _read, require

MAX_CERTIFICATE = 32 << 20
COMPARE = dict(eq=operator.eq, lt=operator.lt, le=operator.le, gt=operator.gt, ge=operator.ge)


def reference(doc, types, *, origins=None):
    """Evaluate ordinary Python values at physical positions. No engine masks or file stats."""
    inv, q = doc["inventory"], doc["query"]
    select = [list(types).index(name) for name in q["columns"]]
    predicates = [(list(types).index(p["column"]), types[p["column"]], p["op"],
                   typed(types[p["column"]], p["value"])) for p in q["predicates"]]

    def accepts(row):
        for i, kind, op, value in predicates:
            x = typed(kind, row[i])
            if op == "isNull":
                ok = x is None
            elif op == "notNull":
                ok = x is not None
            else:
                ok = x is not None and COMPARE[op](x, value)
            if not ok:
                return False
        return True

    masked = set()
    for d in inv["deletes"]:
        for index, pos in d["targets"]:
            f = inv["files"][index]
            if f["seq"] <= d["seq"] and f["partition"] == d["partition"]:
                masked.add((index, pos))
    # This reference uses hash sets and explicit physical ordinals. Lean
    # separately resolves each field ID and scans every applicable key.
    indexes = {c["id"]: i for i, c in enumerate(inv["columns"])}
    rules = [(d, [indexes[k] for k in d["equalityIds"]], set(map(tuple, d["rows"])))
             for d in inv.get("equalityDeletes", [])]
    answer, hidden = Counter(), defaultdict(list)
    for index, f in enumerate(inv["files"]):
        local = [(ids, keys) for d, ids, keys in rules if f["seq"] < d["seq"] and
                 (not d["partition"] or
                  (d["specId"] == inv["specId"] and d["partition"] == f["partition"]))]
        for pos, row in enumerate(f["rows"]):
            if accepts(row):
                y = tuple(row[i] for i in select)
                if (index, pos) in masked or any(tuple(row[j] for j in ids) in keys for ids, keys in local):
                    hidden[y].append([index, pos])
                else:
                    answer[y] += 1
                    if origins is not None:
                        origins[y].append([index, pos])
    return answer, hidden


def seq(items):
    return "[" + ", ".join(items) + "]"


def cell(n):
    return "none" if n is None else f"some ({n})"


def literal(values):
    return seq(map(cell, values))


def pack(rows, width):
    """Lossless, bounded-width little-endian row blocks. Lean unpacks before execution."""
    if not rows:
        return "[]"
    words = [[0 if x is None else 2*x+1 if x >= 0 else -2*x for x in row] for row in rows]
    bits = max(1, max(v for row in words for v in row).bit_length())
    block_size = max(1, min(64, 4096 // (bits * width)))
    blocks = []
    for start in range(0, len(words), block_size):
        chunk = words[start:start+block_size]
        payload = 0
        for row in reversed(chunk):
            for digit in reversed(row):
                payload = (payload << bits) | digit
        blocks.append(f"({len(chunk)}, 0x{payload:x})")
    return f"unpack {1 << bits} {width} {seq(blocks)}"


class Encoding:
    """Strings share sorted ranks. Other types use exact integers in their native domains."""

    def __init__(self, doc, results, types):
        inv, q = doc["inventory"], doc["query"]
        names = list(types)
        self.types = types
        self.names, self.select, self.part = names, q["columns"], inv["partitionBy"]
        self.by_id = {c["id"]: c["name"] for c in inv["columns"]}
        strings = set()

        def collect(columns, row):
            for k, x in zip(columns, row, strict=True):
                if types[k] == "string" and x is not None:
                    strings.add(x)

        for f in inv["files"]:
            for row in f["rows"]:
                collect(names, row)
        for f in inv["files"] + inv["deletes"]:
            collect(self.part, f["partition"])
        for d in inv.get("equalityDeletes", []):
            if d["partition"]:
                collect(self.part, d["partition"])
            for key in d["rows"]:
                collect([self.by_id[i] for i in d["equalityIds"]], key)
        for p in q["predicates"]:
            collect([p["column"]], [p["value"]])
        for result in results:
            for row in result["rows"]:
                collect(self.select, row)
        self.ranks = {k: i for i, k in enumerate(sorted(strings))}

    def scalar(self, name, value):
        if value is None:
            return None
        kind = self.types[name]
        if kind == "string":
            return self.ranks[value]
        if kind == "date":
            return date.fromisoformat(value).toordinal()
        if DECIMAL.fullmatch(kind):
            return int(value.replace(".", ""))
        return int(value)

    def row(self, names, cells):
        return [self.scalar(k, v) for k, v in zip(names, cells, strict=True)]

    def table(self, names, rows):
        return pack([self.row(names, row) for row in rows], len(names))

    def snapshot(self, doc):
        inv, q = doc["inventory"], doc["query"]

        def partition(node):
            by = self.part if node["partition"] else []
            spec = node.get("specId", inv["specId"])
            return f'⟨{spec}, {literal(self.row(by, node["partition"]))}⟩'

        def term(pred):
            column = self.names.index(pred["column"])
            value = cell(self.scalar(pred["column"], pred["value"]))
            return f'⟨{column}, .{pred["op"]}, {value}⟩'

        select = seq(str(self.names.index(k)) for k in self.select)
        tests = seq(map(term, q["predicates"]))
        files = seq(f'⟨{i}, {f["seq"]}, {partition(f)}, {self.table(self.names, f["rows"])}⟩'
                    for i, f in enumerate(inv["files"]))
        # The global declaration is a permutation of all delete records. Sorting
        # by target and position permits a verified cursor on each file.
        positions = [(j, pos, d) for d in inv["deletes"] for j, pos in d["targets"]]
        positions.sort(key=lambda x: x[:2])
        deletes = seq(f'⟨{j}, {pos}, {d["seq"]}, {partition(d)}⟩' for j, pos, d in positions)
        if doc["format"] == EQUALITY:
            def equality(d):
                ids = seq(map(str, d["equalityIds"]))
                keys = self.table([self.by_id[i] for i in d["equalityIds"]], d["rows"])
                return f'⟨{d["seq"]}, {partition(d)}, {ids}, {keys}⟩'

            return f"""def inventory : Mixed where
  base := ⟨⟨{select}, {tests}⟩, {files}, {deletes}⟩
  fields := {seq(map(str, self.by_id))}
  equality := {seq(map(equality, inv["equalityDeletes"]))}

def sample : Snapshot := inventory.snapshot

theorem layout : inventory.Layout := by decide +kernel
theorem exactCounts (observed : List Row) :
    check sample observed = true ↔ ∀ y, observed.count y = (inventory.origins y).length :=
  Mixed.criterion layout.1 observed
"""
        return f"""def sample : Snapshot where
  query := ⟨{select}, {tests}⟩
  files := {files}
  deletes := {deletes}
"""


def issue(doc, results):
    types = validate_snapshot(doc)
    require(1 <= len(results) <= 8, "expected 1..8 observed readers")
    for result in results:
        validate_result(result, doc, types)
    enc = Encoding(doc, results, types)
    origins = defaultdict(list) if doc["format"] == EQUALITY else None
    answer, hidden = reference(doc, types, origins=origins)
    count_rewrite = "← scan_eq, ← hiddenKeys_eq"
    size_rewrite = "← scan_eq"
    verify_rows = "decide +kernel"
    projection = enc.snapshot(doc)
    if origins is not None:
        # Reconstruct source order from the independent hash-set evaluation.
        # Check it once in Lean, then reuse the equality for every reader.
        by_position = sorted((pos, row) for row, positions in origins.items() for pos in positions)
        expected = enc.table(enc.select, [row for _, row in by_position])
        projection += f"""
def expected : List Row := {expected}

theorem answerEq : sample.answer = expected := by
  have direct : (inventory.scan == expected) = true := by decide +kernel
  exact (Mixed.scan_eq layout.1).symm.trans (beq_iff_eq.mp direct)
theorem hiddenEq (y : Row) : suppressed sample y = inventory.hiddenKeys y :=
  (Mixed.hiddenKeys_eq layout.1 y).symm
"""
        count_rewrite = "answerEq, hiddenEq"
        size_rewrite = "answerEq"
        verify_rows = "unfold check; rw [scan_eq, answerEq]; decide +kernel"
    engines = []
    source = f"""open Iceberg.Upgrade
set_option maxRecDepth 65536
set_option maxHeartbeats 96000000
namespace Replay

{projection}
theorem expectedSize : sample.answer.length = {answer.total()} := by
  rw [{size_rewrite}]
  decide +kernel
"""
    # Emit every measured order independently, even if two engines return identical bytes.
    passing = []
    for i, result in enumerate(results):
        rows = result["rows"]
        actual = Counter(map(tuple, rows))
        body = enc.table(enc.select, rows)
        source += f"\ndef observed{i} : List Row := {body}\n"
        witness = None
        if actual == answer:
            source += f"""
theorem checked{i} : check sample observed{i} = true := by {verify_rows}
theorem result{i} : Valid sample observed{i} := sound checked{i}
theorem observedSize{i} : observed{i}.length = {len(rows)} :=
  (List.Perm.length_eq result{i}).trans expectedSize
theorem frequency{i} (y : Row) : observed{i}.count y = multiplicity sample y := result{i}.frequency y
"""
            if passing:
                j = passing[0]
                source += f"theorem agree{i} : observed{j}.Perm observed{i} := result{j}.compare result{i}\n"
            if origins is not None:
                source += f"""theorem physicalCount{i} (y : Row) :
    observed{i}.count y = (inventory.origins y).length := (exactCounts _).mp checked{i} y
"""
            passing.append(i)
        else:
            # Prefer a row with a matching suppressed physical occurrence.
            keys = [key for key in dict.fromkeys([*answer, *actual]) if answer[key] != actual[key]]
            key = next((x for x in keys if hidden.get(x)), keys[0])
            if origins is not None:
                key = max(keys, key=lambda x: abs(answer[x] - actual[x]))
            locations = hidden.get(key, [])[:8]
            witness = dict(row=list(key), expected=answer[key], observed=actual[key],
                           suppressedPositions=locations)
            pos = seq(f"({j}, {k})" for j, k in locations)
            source += f"""
def key{i} : Row := {literal(enc.row(enc.select, key))}
theorem observedSize{i} : observed{i}.length = {len(rows)} := by decide +kernel
theorem counts{i} :
    observed{i}.count key{i} = {actual[key]} ∧ sample.answer.count key{i} = {answer[key]} ∧
    (suppressed sample key{i}).take 8 = {pos} := by
  rw [{count_rewrite}]
  decide +kernel
theorem refuted{i} : ¬ Valid sample observed{i} := by
  apply mismatch (y := key{i})
  rw [counts{i}.1, counts{i}.2.1]
  decide
theorem rejected{i} : check sample observed{i} = false :=
  Bool.eq_false_iff.mpr fun ok => refuted{i} (sound ok)
"""
            if origins is not None:
                kept = origins[key][:8]
                witness["survivingPositions"] = kept
                live = seq(f"({j}, {k})" for j, k in kept)
                source += f"""
theorem surviving{i} : (inventory.origins key{i}).take 8 = {live} := by decide +kernel
theorem survivingSound{i} {{id offset : Nat}} (h : (id, offset) ∈ {live}) :
    ∃ f ∈ inventory.base.files, ∃ r, f.id = id ∧ f.rows[offset]? = some r ∧
      inventory.base.query.accepts r = true ∧ ¬ inventory.Hidden f r offset ∧
      inventory.base.query.view r = key{i} := by
  rw [← surviving{i}] at h
  exact Mixed.origins_sound (List.mem_of_mem_take h)
theorem suppressedSound{i} {{id offset : Nat}} (h : (id, offset) ∈ {pos}) :
    ∃ f ∈ inventory.base.files, ∃ r, f.id = id ∧ f.rows[offset]? = some r ∧
      inventory.base.query.accepts r = true ∧ inventory.Hidden f r offset ∧
      inventory.base.query.view r = key{i} := by
  rw [← counts{i}.2.2] at h
  exact Mixed.suppressed_sound layout.1 (List.mem_of_mem_take h)
"""
            if locations and actual == answer + Counter({x: len(v) for x, v in hidden.items()}):
                source += f"""
theorem withoutDeletes{i} : Valid {{sample with deletes := []}} observed{i} :=
  sound (by decide +kernel)
theorem omittedRefutes{i} : ¬ Valid sample observed{i} := by
  apply missed_deletes (y := key{i}) withoutDeletes{i}
  intro empty
  have hit := counts{i}.2.2
  rw [empty] at hit
  contradiction
"""
        engines.append(dict(engine=result["engine"], version=result["version"], accepted=witness is None,
                            observedRows=len(rows), witness=witness))
    report = dict(accepted=len(passing) == len(results), binding=doc["binding"],
                  expectedRows=answer.total(), engines=engines)
    return report, source + "\nend Replay\n"


def replay(inputs, candidate=None):
    doc, *results = map(parse, inputs)
    report, body = issue(doc, results)
    binding = "".join(f"-- input-{i}-sha256 {sha256(raw).hexdigest()}\n" for i, raw in enumerate(inputs))
    module = "Iceberg.Equality" if doc["format"] == EQUALITY else "Iceberg.Upgrade"
    source = (f"import {module}\n" + binding + body).encode()
    require(len(source) <= MAX_CERTIFICATE, "proof too large")
    if candidate is not None:
        require(candidate == source, "certificate mismatch")
    proc = subprocess.run(
        ["lake", "env", "lean", "--trust=0", "-s128000", "-DwarningAsError=true", "--stdin"],
        cwd=ROOT, input=source, capture_output=True, timeout=900,
        env={**os.environ, "LEAN_NUM_THREADS": os.environ.get("LEAN_NUM_THREADS", "4")})
    require(proc.returncode == 0, "kernel replay failed: " +
            (proc.stdout + proc.stderr).decode(errors="replace")[-2000:])
    return dict(report, verified=True), source


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("observations", type=Path, nargs="+")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", type=Path, metavar="NEW.lean")
    mode.add_argument("--verify", type=Path, metavar="PROOF.lean")
    args = parser.parse_args()
    try:
        require(len(args.observations) <= 8, "at most eight observations")
        inputs = [_read(p, MAX_BYTES) for p in [args.snapshot] + args.observations]
        require(sum(map(len, inputs)) <= 2*MAX_BYTES, "combined input budget exceeded")
        candidate = None if args.verify is None else _read(args.verify, MAX_CERTIFICATE)
        report, source = replay(inputs, candidate)
        if args.write:
            with args.write.open("xb") as out:
                out.write(source)
        print(json.dumps(report, sort_keys=True, allow_nan=False))
        return 0 if report["accepted"] else 1
    except (ValueError, OSError, TypeError, KeyError, IndexError, ArithmeticError, AttributeError,
            RuntimeError, subprocess.TimeoutExpired) as exc:
        parser.error(str(exc))


if __name__ == "__main__":
    raise SystemExit(main())
