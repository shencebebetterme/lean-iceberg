"""Check whether a candidate reader preserved an accepted query's rows and ordered page."""
import argparse
import json
import os
from pathlib import Path
import subprocess

from verify import MAX_INPUT, ROOT, _read, replay, require


def wrap(namespace, source):
    # Only freshly regenerated, already kernel-verified certificates enter here.
    lines = source.decode().splitlines()
    require(lines[1] == "import Iceberg", "unexpected certificate layout")
    return "\n".join([f"namespace {namespace}", lines[0], *lines[2:], f"end {namespace}"])


def compare(reference, candidate):
    left, a = replay(reference)
    require(left["accepted"], "reference failed verification")
    right, b = replay(candidate)
    x, y = map(json.loads, (reference, candidate))
    for name in ("snapshot", "files", "deletes"):
        require(x[name] == y[name], f"different {name}")
    for name in ("minimum", "fromFile", "limit"):
        require(x["query"][name] == y["query"][name], f"different query {name}")

    same_amounts = [r[2] for r in left["page"]] == [r[2] for r in right["page"]]
    same_rows = sorted(left["observed"]) == sorted(right["observed"])
    same_page = left["page"] == right["page"]
    source = f"""import Iceberg
{wrap("Before", a)}

{wrap("After", b)}

namespace Compare
def old := Before.Replay.sample
def newRun := After.Replay.sample

theorem same_query : old.inputs = newRun.inputs := by decide +kernel
theorem observations :
    (old.outcome.isPerm newRun.outcome) = {str(same_rows).lower()} ∧
    (old.page == newRun.page) = {str(same_page).lower()} ∧
    (old.page.map Iceberg.Row.amount == newRun.page.map Iceberg.Row.amount) = {str(same_amounts).lower()} :=
  by decide +kernel
"""
    if right["accepted"]:
        source += """
theorem agree : old.outcome.Perm newRun.outcome ∧ old.page = newRun.page :=
  Before.Replay.result.compare After.Replay.result same_query
"""
    elif not same_page:
        source += """
theorem page_refutes : ¬ Iceberg.Valid newRun := by
  intro ok
  have eq := (Before.Replay.result.compare ok same_query).2
  exact absurd eq (show old.page ≠ newRun.page by decide +kernel)
"""
    source += "\nend Compare\n"
    proc = subprocess.run(
        ["lake", "env", "lean", "--trust=0", "-s64000", "-DwarningAsError=true", "--stdin"],
        input=source.encode(), cwd=ROOT, timeout=180, capture_output=True,
        env={**os.environ, "LEAN_NUM_THREADS": os.environ.get("LEAN_NUM_THREADS", "4")},
    )
    require(proc.returncode == 0, "comparison failed: " +
            (proc.stdout + proc.stderr).decode(errors="replace")[-2000:])
    return dict(accepted=right["accepted"], verified=True, sameRows=same_rows,
                samePage=same_page, sameAmounts=same_amounts, referencePage=left["page"],
                candidatePage=right["page"], failed=right["failed"]), source


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("reference", type=Path)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--write", type=Path, metavar="NEW.lean")
    args = parser.parse_args()
    try:
        report, proof = compare(_read(args.reference, MAX_INPUT), _read(args.candidate, MAX_INPUT))
        if args.write:
            with args.write.open("xb") as out:
                out.write(proof.encode())
        print(json.dumps(report, sort_keys=True))
        return 0 if report["accepted"] else 1
    except (OSError, ValueError, TypeError, KeyError, IndexError, ArithmeticError, RuntimeError,
            AttributeError, subprocess.TimeoutExpired) as error:
        parser.error(str(error))


if __name__ == "__main__":
    raise SystemExit(main())
