"""Use the DuckDB dbgen generator and PyIceberg SQL catalog for a real two-commit table."""
import argparse
from importlib.util import find_spec
import json
from pathlib import Path
from urllib.parse import urlsplit

import duckdb
from pyiceberg.catalog.sql import SqlCatalog

from verify import require


def generate():
    config = {"threads": 1, "autoinstall_known_extensions": "false", "autoload_known_extensions": "false"}
    with duckdb.connect(config=config) as conn:
        package = find_spec("duckdb_extension_tpch")
        require(package is not None, "install requirements.txt including duckdb-extension-tpch")
        binary = Path(package.origin).parent / "extensions/v2.0.0/tpch.duckdb_extension"
        conn.execute("LOAD '" + str(binary).replace("'", "''") + "'")
        revision = conn.execute("SELECT extension_version FROM duckdb_extensions() "
                                "WHERE loaded AND extension_name = 'tpch'").fetchone()
        require(revision == ("v2.0.0",), "unexpected tpch extension")
        conn.execute("CALL dbgen(sf=0.001)")
        source = conn.sql("SELECT * FROM lineitem ORDER BY l_orderkey, l_linenumber").to_arrow_table()
        require(len(source) == 6005, "unexpected generator output")
        return source


def build(root):
    source = generate()
    catalog = SqlCatalog("local", uri="sqlite:///:memory:", warehouse=(root / "warehouse").as_uri())
    try:
        catalog.create_namespace("bench")
        table = catalog.create_table("bench.lineitem", schema=source.schema,
                                     properties={"format-version": "2"})
        table.append(source.slice(0, 3000))
        table.append(source.slice(3000))
        location = Path(urlsplit(table.metadata_location).path)
        query = dict(snapshotId=table.current_snapshot().snapshot_id,
                     columns=["l_returnflag", "l_shipmode", "l_quantity"], predicates=[
                         dict(column="l_shipdate", op="ge", value="1997-01-01"),
                         dict(column="l_discount", op="ge", value="0.05"),
                     ])
        with (root / "query.json").open("x") as f:
            f.write(json.dumps(query, indent=2) + "\n")
        return location
    finally:
        catalog.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("root", type=Path)
    args = parser.parse_args()
    if args.root.exists():
        parser.error("expected a new directory")
    print(build(args.root.resolve()))
