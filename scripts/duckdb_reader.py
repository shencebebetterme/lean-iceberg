"""Run the same projected Iceberg query on pinned current and historical DuckDB releases."""
from importlib.util import find_spec
import json
from pathlib import Path
import sys

import duckdb

if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parent))
from upgrade_format import typed, wire
from verify import require

LEGACY = {"httpfs": "13e18b3", "avro": "a73b60d", "iceberg": "11fea8ed"}


def load_extensions(con):
    if duckdb.__version__ == "2.0.0":
        import capture
        capture.load_extensions(con)
        return capture.EXTENSIONS["iceberg"]
    require(duckdb.__version__ == "1.5.2", "unsupported DuckDB candidate release")
    for name in LEGACY:
        package = find_spec("duckdb_extension_" + name)
        require(package is not None, "missing DuckDB extension package")
        path = Path(package.origin).parent / "extensions" / "v1.5.2" / (name + ".duckdb_extension")
        con.execute("LOAD '" + str(path).replace("'", "''") + "'")
    loaded = dict(con.execute(
        "SELECT extension_name, extension_version FROM duckdb_extensions() WHERE loaded").fetchall())
    require(LEGACY.items() <= loaded.items(), "unexpected DuckDB extension revisions")
    return LEGACY["iceberg"]


def collect(metadata, q, types):
    config = {"threads": 1, "autoinstall_known_extensions": "false", "autoload_known_extensions": "false"}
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
        revision = load_extensions(con)
        result = con.execute(sql, args)
        require([c[0] for c in result.description] == q["columns"], "unexpected DuckDB column mapping")
        rows = [[wire(v) for v in r] for r in result.fetchall()]
    return dict(engine="duckdb", version=duckdb.__version__ + "+iceberg." + revision, rows=rows)


if __name__ == "__main__":
    print(json.dumps(collect(Path(sys.argv[1]), **json.load(sys.stdin)), allow_nan=False))
