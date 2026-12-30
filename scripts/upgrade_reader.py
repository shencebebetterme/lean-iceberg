"""Execute just one PyIceberg reader, under the interpreter being tested."""
import json
from pathlib import Path
import sys

import pyarrow
import pyiceberg
from pyiceberg.expressions import (
    AlwaysTrue, And, EqualTo, GreaterThan, GreaterThanOrEqual, IsNull, LessThan,
    LessThanOrEqual, NotNull,
)
from pyiceberg.table import StaticTable

sys.path.insert(0, str(Path(__file__).resolve().parent))
from upgrade_format import typed, wire


def collect(metadata, q, types, binding):
    table = StaticTable.from_metadata(metadata.as_uri())
    if str(table.metadata.table_uuid) != binding["tableUuid"] or table.snapshot_by_id(q["snapshotId"]) is None:
        raise ValueError("reader opened a different snapshot")
    ops = dict(eq=EqualTo, lt=LessThan, le=LessThanOrEqual, gt=GreaterThan, ge=GreaterThanOrEqual,
               isNull=IsNull, notNull=NotNull)
    filters = []
    for p in q["predicates"]:
        name, op = p["column"], ops[p["op"]]
        value = typed(types[name], p["value"])
        filters.append(op(name) if value is None else op(name, value))
    expr = And(*filters) if len(filters) > 1 else filters[0] if filters else AlwaysTrue()
    scan = table.scan(snapshot_id=q["snapshotId"], selected_fields=tuple(q["columns"]), row_filter=expr)
    # A scan may return selected columns in physical schema order. Bind by name.
    result = scan.to_arrow()
    if set(result.column_names) != set(q["columns"]) or len(result.column_names) != len(q["columns"]):
        raise ValueError("reader returned different projected columns")
    return dict(engine="pyiceberg", version=pyiceberg.__version__ + "+arrow." + pyarrow.__version__,
                rows=[[wire(r[k]) for k in q["columns"]] for r in result.to_pylist()])


if __name__ == "__main__":
    request = json.load(sys.stdin)
    has_equality = request.pop("hasEquality", False)
    try:
        result = collect(Path(sys.argv[1]), **request)
    except (ValueError, NotImplementedError) as exc:
        if not has_equality or "support equality deletes" not in str(exc):
            raise
        result = None
    # A pruned query may never visit the unsupported delete manifest.
    if result is None or (has_equality and pyiceberg.__version__ in ("0.10.0", "0.12.0")):
        print(json.dumps(dict(engine="pyiceberg", version=pyiceberg.__version__,
                              reason="equality-deletes-unsupported")))
        raise SystemExit(3)
    print(json.dumps(result, allow_nan=False))
