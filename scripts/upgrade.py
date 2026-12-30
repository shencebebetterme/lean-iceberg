"""Freeze a local v2 table and measure independent readers against that snapshot."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

from freeze import assert_unchanged, freeze
from upgrade_format import (
    MAX_BYTES, RESULT, canonical, parse, read, validate_result, validate_snapshot,
)
from verify import require

READER = Path(__file__).resolve().with_name("upgrade_reader.py")


class Unavailable(ValueError):
    """A requested reader cannot produce a supported observation for this table."""


def run_python(python, metadata, doc, types):
    request = dict(q=doc["query"], types=types, binding=doc["binding"],
                   hasEquality=bool(doc["inventory"].get("equalityDeletes")))
    p = subprocess.run([str(python), "-I", str(READER), str(metadata)], input=canonical(request),
                       capture_output=True, timeout=300)
    if p.returncode == 3:
        raise Unavailable(dict(status="unavailable", verified=False, binding=doc["binding"], **parse(p.stdout)))
    require(p.returncode == 0, "PyIceberg reader failed: " + p.stderr.decode(errors="replace")[-1600:])
    return parse(p.stdout)


def run_duckdb(metadata, doc, types, reader=None):
    if reader is None:
        from duckdb_reader import collect
        return collect(metadata, doc["query"], types)
    request = canonical(dict(q=doc["query"], types=types))
    p = subprocess.run([str(reader.absolute()), "-I", str(READER.with_name("duckdb_reader.py")), str(metadata)],
                       input=request, capture_output=True, timeout=300)
    require(p.returncode == 0, "DuckDB reader failed: " + p.stderr.decode(errors="replace")[-1600:])
    return parse(p.stdout)


def collect(metadata, query, reader=None, freeze_only=False, *, duckdb_only=False, duckdb_reader=None):
    metadata = metadata.absolute()
    doc = freeze(metadata, query)
    types = validate_snapshot(doc)
    root = metadata.parent.parent
    out = {"snapshot": doc}
    if not freeze_only:
        jobs = [("duckdb", None)]
        if not (duckdb_only or duckdb_reader):
            jobs.insert(0, ("pyiceberg", sys.executable))
        if reader is not None:
            jobs.append(("candidate", reader.absolute()))
        if duckdb_reader is not None:
            jobs.append(("candidate", None))
        for label, python in jobs:
            alternate = duckdb_reader if label == "candidate" else None
            measured = (run_duckdb(metadata, doc, types, alternate) if python is None
                        else run_python(python, metadata, doc, types))
            result = dict(format=RESULT, binding=doc["binding"], columns=query["columns"], **measured)
            validate_result(result, doc, types)
            assert_unchanged(root, doc)
            out[label] = result
    return out


def publish(out, docs):
    blobs = {key: canonical(value) + b"\n" for key, value in docs.items()}
    require(all(len(b) <= MAX_BYTES for b in blobs.values()), "capture exceeds per-file byte limit")
    out.mkdir(exist_ok=True, parents=True)
    require(not any(out.iterdir()), "expected an empty output directory")
    for label, blob in blobs.items():
        with (out / f"{label}.json").open("xb") as f:
            f.write(blob)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--metadata", type=Path, required=True, help="local *.metadata.json")
    parser.add_argument("--query", type=Path, required=True, help="snapshot ID, projection and predicates")
    parser.add_argument("--out", type=Path, help="new directory for snapshot and engine files")
    parser.add_argument("--certify", action="store_true",
                        help="run kernel verification and write acceptance.lean and verdict.json")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--reader", type=Path, help="trusted Python interpreter for another PyIceberg release")
    mode.add_argument("--duckdb-only", action="store_true", help="measure the pinned DuckDB without PyIceberg")
    mode.add_argument("--duckdb-reader", type=Path,
                      help="measure current DuckDB and the DuckDB in this trusted Python environment")
    mode.add_argument("--freeze-only", action="store_true", help="export only the independent inventory")
    mode.add_argument("--recheck", type=Path, help="require the same snapshot bytes and physical inventory")
    args = parser.parse_args()
    if (args.recheck is None) == (args.out is None):
        parser.error("use --out or --recheck")
    if args.certify and (args.recheck is not None or args.freeze_only):
        parser.error("--certify needs at least one engine run")
    try:
        q = read(args.query)
        docs = collect(args.metadata, q, args.reader, args.freeze_only or args.recheck is not None,
                       duckdb_only=args.duckdb_only, duckdb_reader=args.duckdb_reader)
        snap = docs["snapshot"]
        if args.recheck:
            require(canonical(snap) == canonical(read(args.recheck)), "frozen snapshot no longer matches")
        else:
            publish(args.out, docs)
        if args.certify:
            from accept import replay
            report, source = replay([(args.out / f"{k}.json").read_bytes() for k in docs])
            assert_unchanged(args.metadata.absolute().parent.parent, snap)
            with (args.out / "acceptance.lean").open("xb") as f:
                f.write(source)
            with (args.out / "verdict.json").open("xb") as f:
                f.write(canonical(report) + b"\n")
            print(json.dumps(report, sort_keys=True))
            return 0 if report["accepted"] else 1
        print(json.dumps(dict(captured=True, binding=snap["binding"],
                              physicalRows=sum(len(f["rows"]) for f in snap["inventory"]["files"]),
                              results={k: len(v["rows"]) for k, v in docs.items() if k != "snapshot"}),
                         sort_keys=True))
    except Unavailable as exc:
        print(json.dumps(exc.args[0], sort_keys=True))
        return 2
    except Exception as exc:
        parser.error(f"capture incomplete: {exc}")


if __name__ == "__main__":
    raise SystemExit(main())
