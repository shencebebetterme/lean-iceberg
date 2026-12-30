"""Capture four reproducible v2 scans or one trusted instrumented local table."""
import argparse
import json
from importlib.util import find_spec
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

import duckdb
import fastavro
import pyarrow as pa
import pyiceberg

import fixture
from inventory import current
from model import FORMAT, audit, query_fields
from verify import ROOT, require

READER = ROOT / "scripts/reader.py"
LEGACY = Path(sys.prefix) / "legacy/bin/python"
EXTENSIONS = {"httpfs": "77392a7207", "avro": "345c3f4e82", "iceberg": "4c0c0874c4"}
QUERY = dict(minimum=7, fromFile=1, limit=2, pushdown=True)


def load_extensions(con):
    # Use the packaged binaries; DuckDB verifies their signatures on LOAD.
    for name in EXTENSIONS:
        package = find_spec(f"duckdb_extension_{name}")
        require(package is not None, f"missing duckdb-extension-{name}")
        path = Path(package.origin).parent / "extensions" / ("v" + duckdb.__version__) / f"{name}.duckdb_extension"
        con.execute("LOAD '" + str(path).replace("'", "''") + "'")
    loaded = dict(con.execute("SELECT extension_name, extension_version FROM duckdb_extensions() WHERE loaded").fetchall())
    require(EXTENSIONS.items() <= loaded.items(), "unexpected DuckDB extension revisions")


def duckdb_scan(con, metadata, snapshot, q):
    # Explicit snapshot, wholly independent Iceberg reader. Also execute LIMIT directly.
    sql = ("SELECT file_id, ordinal, amount FROM iceberg_scan(?, snapshot_from_id = ?) "
           "WHERE amount >= ? AND file_id >= ? ORDER BY file_id, ordinal")
    args = [str(metadata), snapshot["id"], q["minimum"], q["fromFile"]]
    rows = con.execute(sql, args).fetchall()
    page = con.execute(sql + " LIMIT ?", [*args, q["limit"]]).fetchall()
    return list(map(list, rows)), list(map(list, page))


def observe(con, metadata, python, q):
    query_fields(q)
    snapshot, files, deletes, ids, dids = current(metadata)
    command = [str(python), "-I", str(READER), str(metadata), json.dumps(q)]
    proc = subprocess.run(command, stdin=subprocess.DEVNULL, capture_output=True, timeout=120)
    require(proc.returncode == 0, "PyIceberg failed: " + proc.stderr.decode(errors="replace")[-2000:])
    observed = json.loads(proc.stdout)
    require(observed["snapshot"] == snapshot["id"] and observed["pyarrow"] == pa.__version__,
            "reader snapshot or PyArrow release mismatch")
    source = dict(pyiceberg=observed["pyiceberg"], pyarrow=pa.__version__, duckdb=duckdb.__version__,
                  fastavro=fastavro.__version__)
    tasks = [dict(file=ids[path], deletes=sorted(dids[d] for d in ds)) for path, ds in observed["tasks"]]
    loaded = sorted([ids[path], p] for path, p in observed["loaded"])
    duck, page = duckdb_scan(con, metadata, snapshot, q)
    require(current(metadata) == (snapshot, files, deletes, ids, dids), "snapshot changed during capture")
    t = dict(format=FORMAT, source=source, snapshot=snapshot, query=q, files=files, deletes=deletes,
             tasks=tasks, loaded=loaded, scan=observed["scan"], page=observed["page"], duck=duck, duckPage=page)
    audit(t)
    return t


def examples(con, work):
    require(pyiceberg.__version__ == "0.12.0" and duckdb.__version__ == "2.0.0" and
            pa.__version__ == "27.0.0" and fastavro.__version__ == "1.15.0", "use requirements.txt")
    together = fixture.build(work / "same", same_commit=True)
    later = fixture.build(work / "later", same_commit=False)
    data = {
        "good": observe(con, together, LEGACY, dict(QUERY, pushdown=False)),
        "alternate": observe(con, together, sys.executable, QUERY),
        "bad": observe(con, together, LEGACY, QUERY),
        "baseline": observe(con, later, LEGACY, QUERY),
    }
    for name, t in data.items():
        version = "0.12.0" if name == "alternate" else "0.10.0"
        require(t["source"]["pyiceberg"] == version, f"expected PyIceberg {version}")
    return data


def save(output, cases):
    output.mkdir(exist_ok=True, parents=True)
    paths = {name: output / (name + ".json") for name in cases}
    require(not any(p.exists() or p.is_symlink() for p in paths.values()), "capture names must be new")
    reports = {}
    for name, trace in cases.items():
        reports[name] = audit(trace)
        with paths[name].open("x", encoding="utf-8") as stream:
            json.dump(trace, stream, indent=2)
            stream.write("\n")
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("output", type=Path)
    parser.add_argument("--metadata", type=Path, help="trusted local v2 metadata JSON")
    parser.add_argument("--reader", type=Path, help="interpreter in the PyIceberg environment to test")
    parser.add_argument("--post-filter", action="store_true")
    parser.add_argument("--minimum", type=int)
    parser.add_argument("--from-file", type=int)
    parser.add_argument("--limit", type=int)
    args = parser.parse_args()
    q = dict(QUERY, pushdown=not args.post_filter)
    for name, value in (("minimum", args.minimum), ("fromFile", args.from_file), ("limit", args.limit)):
        if value is not None:
            q[name] = value
    if not args.metadata and (args.reader or args.post_filter or any(
            x is not None for x in (args.minimum, args.from_file, args.limit))):
        parser.error("custom queries require --metadata")
    try:
        config = {"threads": 1, "autoinstall_known_extensions": "false", "autoload_known_extensions": "false"}
        with duckdb.connect(config=config) as con:
            load_extensions(con)
            if args.metadata:
                reader = args.reader.absolute() if args.reader else sys.executable
                cases = {"scan": observe(con, args.metadata.resolve(strict=True), reader, q)}
            else:
                with TemporaryDirectory() as tmp:
                    cases = examples(con, Path(tmp).resolve())
        print(json.dumps(save(args.output, cases), sort_keys=True))
    except Exception as error:
        parser.error(f"capture failed: {error}")


if __name__ == "__main__":
    main()
