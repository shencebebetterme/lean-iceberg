"""Freeze a local v2 table and measure independent readers against that snapshot."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

from freeze import assert_unchanged, freeze
from upgrade_format import (
    MAX_BYTES, RESULT, canonical, parse, read, typed, validate_result, validate_snapshot, wire,
)
from verify import require

READER = Path(__file__).resolve().with_name("upgrade_reader.py")


def run_python(python, metadata, doc, types):
    request = dict(q=doc["query"], types=types, binding=doc["binding"])
    p = subprocess.run([str(python), "-I", str(READER), str(metadata)], input=canonical(request),
                       capture_output=True, timeout=300)
    require(p.returncode == 0, "PyIceberg reader failed: " + p.stderr.decode(errors="replace")[-1600:])
    return parse(p.stdout)


def run_duckdb(metadata, doc, types):
    import duckdb
    from capture import EXTENSIONS, load_extensions

    config = {"threads": 1, "autoinstall_known_extensions": "false", "autoload_known_extensions": "false"}
    q = doc["query"]
    args = [str(metadata), q["snapshotId"]]
    sql = ("SELECT " + ", ".join('"' + name + '"' for name in q["columns"]) +
           " FROM iceberg_scan(?, snapshot_from_id = ?)")
    ops = dict(eq="= ?", lt="< ?", le="<= ?", gt="> ?", ge=">= ?", isNull="IS NULL", notNull="IS NOT NULL")
    terms = []
    for p in q["predicates"]:
        name = p["column"]
        terms.append('"' + name + '" ' + ops[p["op"]])
        if p["value"] is not None:
            args.append(typed(types[name], p["value"]))
    if terms:
        sql += " WHERE " + " AND ".join(terms)
    with duckdb.connect(config=config) as con:
        load_extensions(con)
        result = con.execute(sql, args)
        require([c[0] for c in result.description] == q["columns"], "unexpected DuckDB column mapping")
        rows = [[wire(v) for v in r] for r in result.fetchall()]
    return dict(engine="duckdb", version=duckdb.__version__ + "+iceberg." + EXTENSIONS["iceberg"], rows=rows)


def collect(metadata, query, reader=None, freeze_only=False):
    metadata = metadata.absolute()
    doc = freeze(metadata, query)
    types = validate_snapshot(doc)
    root = metadata.parent.parent
    out = {"snapshot": doc}
    if not freeze_only:
        jobs = [("pyiceberg", sys.executable), ("duckdb", None)]
        if reader is not None:
            jobs.append(("candidate", reader.absolute()))
        for label, python in jobs:
            measured = (run_duckdb(metadata, doc, types) if python is None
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
    mode.add_argument("--freeze-only", action="store_true", help="export only the independent inventory")
    mode.add_argument("--recheck", type=Path, help="require the same snapshot bytes and physical inventory")
    args = parser.parse_args()
    if (args.recheck is None) == (args.out is None):
        parser.error("use --out or --recheck")
    if args.certify and (args.recheck is not None or args.freeze_only):
        parser.error("--certify needs at least one engine run")
    try:
        q = read(args.query)
        docs = collect(args.metadata, q, args.reader, args.freeze_only or args.recheck is not None)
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
    except Exception as exc:
        parser.error(f"capture incomplete: {exc}")


if __name__ == "__main__":
    raise SystemExit(main())
