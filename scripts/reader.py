"""Run one installed PyIceberg release and observe its actual Arrow scan."""
import json
from pathlib import Path
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyiceberg
from pyiceberg.expressions import And, GreaterThanOrEqual
from pyiceberg.io.pyarrow import _read_all_delete_files
from pyiceberg.table import StaticTable


def rows(table):
    return [[r["file_id"], r["ordinal"], r["amount"]] for r in table.to_pylist()]


def observe(metadata, q):
    t = StaticTable.from_metadata(metadata.as_uri())
    predicate = GreaterThanOrEqual("amount", q["minimum"])
    if q["pushdown"]:
        predicate = And(predicate, GreaterThanOrEqual("file_id", q["fromFile"]))
    scan = t.scan(row_filter=predicate)
    calls = []
    masks = []

    def profile(frame, event, value):
        if event != "return":
            return
        if frame.f_code is scan.plan_files.__code__ and frame.f_locals.get("self") is scan:
            calls.append(value)
        elif frame.f_code is _read_all_delete_files.__code__:
            masks.append(value)

    # Read both return values from the *same* scan. No edits to the planner,
    # files, Arrow reader, iterator or result. Re-run with profiling disabled.
    old = sys.getprofile()
    sys.setprofile(profile)
    try:
        result = scan.to_arrow()
    finally:
        sys.setprofile(old)
    if len(calls) != 1 or not isinstance(calls[0], list):
        raise RuntimeError("expected one list of FileScanTasks")
    if len(masks) != 1:
        if not calls[0] and not masks and not len(result):
            masks = [{}]
        else:
            raise RuntimeError("expected one Arrow position delete map")
    if sorted(rows(result)) != sorted(rows(t.scan(row_filter=predicate).to_arrow())):
        raise RuntimeError("unprofiled repeat differed from observed scan")
    selected = result.filter(pc.field("file_id") >= q["fromFile"])
    page = selected.sort_by([("file_id", "ascending"), ("ordinal", "ascending")]).slice(0, q["limit"])
    return dict(
        pyiceberg=pyiceberg.__version__, pyarrow=pa.__version__,
        snapshot=t.current_snapshot().snapshot_id,
        tasks=[[task.file.file_path, [d.file_path for d in task.delete_files]] for task in calls[0]],
        loaded=[[path, p] for path, arrays in masks[0].items() for a in arrays for p in a.to_pylist()],
        scan=rows(result), page=rows(page),
    )


if __name__ == "__main__":
    print(json.dumps(observe(Path(sys.argv[1]), json.loads(sys.argv[2]))))
