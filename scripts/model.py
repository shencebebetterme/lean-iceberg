"""Bounded wire format, independent row calculation and typed Lean emission."""
from collections import Counter
import re

from verify import array, fields, integer, require

FORMAT = "iceberg-v2-positions-v1"
MAX_FILES = 8
MAX_ROWS = 64
I64_MIN = -(2**63)
GATES = ("snapshot", "attached", "execution", "fullScan", "page", "duck", "duckPage")


def file_name(name):
    require(isinstance(name, str) and len(name) <= 160 and
            re.fullmatch(r"(?:[A-Za-z0-9_-][A-Za-z0-9_.-]*/)*[A-Za-z0-9_-][A-Za-z0-9_.-]*\.parquet", name),
            "expected a table-relative parquet name")
    return name


def query_fields(q):
    fields(q, "minimum", "fromFile", "limit", "pushdown")
    integer(q["minimum"], I64_MIN)
    integer(q["fromFile"])
    integer(q["limit"], 0, MAX_ROWS)
    require(type(q["pushdown"]) is bool, "expected boolean pushdown")


def validate(t):
    fields(t, "format", "source", "snapshot", "query", "files", "deletes", "tasks",
           "loaded", "scan", "page", "duck", "duckPage")
    require(t["format"] == FORMAT, "expected " + FORMAT)
    for version in fields(t["source"], "pyiceberg", "pyarrow", "duckdb", "fastavro").values():
        require(type(version) is str and re.fullmatch(r"[0-9]{1,4}(?:\.[0-9]{1,4}){2}", version),
                "expected numeric producer version")
    snapshot = fields(t["snapshot"], "id", "sequence")
    integer(snapshot["id"])
    integer(snapshot["sequence"])
    query_fields(t["query"])
    files = array(t["files"], 1, MAX_FILES)
    deletes = array(t["deletes"], 0, MAX_FILES)
    for group in (files, deletes):
        paths = [file_name(f["path"]) for f in group]
        require(paths == sorted(set(paths)), "paths must be unique in ascending order")
    require({f["path"] for f in files}.isdisjoint(d["path"] for d in deletes),
            "data and delete paths must be disjoint")
    for f in files:
        fields(f, "path", "seq", "values")
        integer(f["seq"])
        for x in array(f["values"], 1, MAX_ROWS):
            if x is not None:
                integer(x, I64_MIN)
    require(sum(len(f["values"]) for f in files) <= MAX_ROWS, "too many physical rows")

    def key(file, pos):
        integer(file, 0, len(files) - 1)
        integer(pos, 0, len(files[file]["values"]) - 1)

    for d in deletes:
        fields(d, "path", "seq", "targets")
        integer(d["seq"])
        for pos in array(d["targets"], 1, MAX_ROWS):
            key(*array(pos, 2, 2))
        require(d["targets"] == sorted(d["targets"]), "position deletes must be sorted by file and pos")
    require(sum(len(d["targets"]) for d in deletes) <= MAX_ROWS, "too many position deletes")
    for task in array(t["tasks"], 0, len(files)):
        fields(task, "file", "deletes")
        integer(task["file"], 0, len(files) - 1)
        ids = array(task["deletes"], 0, len(deletes))
        for d in ids:
            integer(d, 0, len(deletes) - 1)
        require(ids == sorted(set(ids)), "expected distinct sorted task delete IDs")
    require(len({task["file"] for task in t["tasks"]}) == len(t["tasks"]), "duplicate file task")
    for pos in array(t["loaded"], 0, MAX_ROWS):
        key(*array(pos, 2, 2))
    for name in ("scan", "page", "duck", "duckPage"):
        for row in array(t[name], 0, MAX_ROWS):
            file, pos, amount = array(row, 3, 3)
            key(file, pos)
            integer(amount, I64_MIN)


def bag(xs):
    return Counter(map(tuple, xs))


def audit(t):
    """Calculate from physical offsets before filtering. Don't use planner version as a verdict."""
    validate(t)
    q, files, deletes = t["query"], t["files"], t["deletes"]
    scheduled = {task["file"] for task in t["tasks"]}
    opened = {d for task in t["tasks"] for d in task["deletes"]}
    attached = [p for j, d in enumerate(deletes) if j in opened for p in d["targets"]]
    masked = {(i, j) for d in deletes for i, j in d["targets"] if files[i]["seq"] <= d["seq"]}
    candidates = [[i, j, amount] for i, f in enumerate(files) for j, amount in enumerate(f["values"])
                  if amount is not None and amount >= q["minimum"]
                  and (not q["pushdown"] or i >= q["fromFile"])]
    handoffs = []
    for i, j, _ in candidates:
        if (i, j) in masked and i in scheduled and not any(
                task["deletes"] for task in t["tasks"] if task["file"] == i):
            sources = [task["file"] for task in t["tasks"] if task["file"] != i and any(
                [i, j] in deletes[d]["targets"] for d in task["deletes"])]
            handoffs.append([i, j, sources])
    full = [r for r in candidates if tuple(r[:2]) not in masked]
    planned = [r for r in candidates if r[0] in scheduled and r[:2] not in t["loaded"]]
    answer = [r for r in full if r[0] >= q["fromFile"]]
    outcome = [r for r in t["scan"] if r[0] >= q["fromFile"]]
    page = answer[:q["limit"]]
    leaked = [r for r in outcome if tuple(r[:2]) in masked]
    checks = {
        "snapshot": all(f["seq"] <= t["snapshot"]["sequence"] for f in files + deletes),
        "attached": bag(t["loaded"]) == bag(attached),
        "execution": bag(t["scan"]) == bag(planned),
        "fullScan": bag(t["scan"]) == bag(full),
        "page": t["page"] == page,
        "duck": bag(t["duck"]) == bag(answer),
        "duckPage": t["duckPage"] == page,
    }
    return dict(accepted=all(checks.values()), failed=[k for k in GATES if not checks[k]],
                tasks=t["tasks"], loaded=t["loaded"], handoffs=handoffs,
                observed=outcome, expected=answer, resurrected=leaked, page=t["page"], expectedPage=page,
                sameAmounts=[r[2] for r in t["page"]] == [r[2] for r in page])


def seq(xs, render=str):
    return "[" + ", ".join(map(render, xs)) + "]"


def key(p):
    return f"({p[0]}, {p[1]})"


def handoff(h):
    return f"(({h[0]}, {h[1]}), {seq(h[2])})"


def row(r):
    return f"⟨{r[0]}, {r[1]}, {r[2]}⟩"


def data_file(f):
    cells = seq(f["values"], lambda x: "none" if x is None else f"some ({x})")
    return f'⟨{f["seq"]}, {cells}⟩'


def delete_file(d):
    return f'⟨{d["seq"]}, {seq(d["targets"], key)}⟩'


def task(x):
    return f'⟨{x["file"]}, {seq(x["deletes"])}⟩'


def sample(t):
    # Only bounded integers, closed constructors and boolean literals enter Lean.
    q = t["query"]
    return f"""def sample : Iceberg.Trace where
  sequence := {t["snapshot"]["sequence"]}
  minimum := {q["minimum"]}
  fromFile := {q["fromFile"]}
  limit := {q["limit"]}
  pushdown := {str(q["pushdown"]).lower()}
  files := {seq(t["files"], data_file)}
  deletes := {seq(t["deletes"], delete_file)}
  tasks := {seq(t["tasks"], task)}
  loaded := {seq(t["loaded"], key)}
  scan := {seq(t["scan"], row)}
  page := {seq(t["page"], row)}
  duck := {seq(t["duck"], row)}
  duckPage := {seq(t["duckPage"], row)}
"""


def issue(data):
    report = audit(data)
    source = f"""import Iceberg
set_option maxRecDepth 65536
set_option maxHeartbeats 20000000
namespace Replay

{sample(data)}
theorem diagnostics :
    sample.tests = {seq(GATES, lambda g: str(g not in report["failed"]).lower())} ∧
    sample.handoffs = {seq(report["handoffs"], handoff)} ∧
    sample.outcome = {seq(report["observed"], row)} ∧
    sample.answer = {seq(report["expected"], row)} ∧
    sample.outcome.filter sample.masked = {seq(report["resurrected"], row)} ∧
    sample.answer.take sample.limit = {seq(report["expectedPage"], row)} ∧
    (sample.page.map Iceberg.Row.amount ==
      (sample.answer.take sample.limit).map Iceberg.Row.amount) = {str(report["sameAmounts"]).lower()} :=
  by decide +kernel
"""
    if report["accepted"]:
        source += """
theorem checked : Iceberg.check sample = true := by decide +kernel

theorem result : Iceberg.Valid sample := Iceberg.sound checked

theorem unique : (sample.outcome.map Iceberg.Row.key).Nodup := result.unique_keys
"""
    else:
        source += """
theorem rejected : Iceberg.check sample = false := by decide +kernel
"""
        if report["resurrected"]:
            source += f"""
def leak : Iceberg.Row := {row(report["resurrected"][0])}

theorem seen : leak ∈ sample.outcome := by decide +kernel
theorem masked : sample.masked leak = true := by decide +kernel

theorem refuted : ¬ Iceberg.Valid sample := Iceberg.leak_invalid seen masked
"""
        else:
            source += """
theorem refuted : ¬ Iceberg.Valid sample := by
  intro ok
  have h := Iceberg.complete ok
  rw [rejected] at h
  contradiction
"""
        if report["page"] != report["expectedPage"]:
            source += """
theorem pageMismatch : sample.page ≠ sample.answer.take sample.limit := by decide +kernel
"""
    if report["handoffs"]:
        # Specialize the cross-file obligation independently from the verdict.
        i, j, providers = next((h for h in report["handoffs"] if not h[2]), report["handoffs"][0])
        observed = [i, j, data["files"][i]["values"][j]]
        source += f"""
def borrowed : Iceberg.Row := {row(observed)}
theorem needsProvider (ok : Iceberg.Valid sample) : sample.providers borrowed ≠ [] :=
  ok.needs_provider (by decide +kernel) (by decide +kernel)
"""
        if not providers:
            source += """
theorem uncovered : ¬ Iceberg.Valid sample :=
  fun ok => needsProvider ok (by decide +kernel)
"""
    return report, source + "\nend Replay\n"
