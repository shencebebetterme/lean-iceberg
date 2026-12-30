"""Write ordinary partitioned retail rows with mixed position deletes and three snapshots."""
import argparse
import json
from pathlib import Path
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import PyArrowFileIO, parquet_file_to_data_file, schema_to_pyarrow
from pyiceberg.manifest import (
    DataFile, DataFileContent, FileFormat, ManifestEntry, ManifestEntryStatus,
    ManifestWriterV2, write_manifest_list,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.metadata import new_table_metadata
from pyiceberg.table.refs import SnapshotRef
from pyiceberg.table.snapshots import Operation, Snapshot, SnapshotLogEntry, Summary
from pyiceberg.table.sorting import SortOrder
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record
from pyiceberg.types import BooleanType, IntegerType, LongType, NestedField, StringType

from fixture import DELETE_SCHEMA, DeleteWriter

SCHEMA = Schema(
    NestedField(1, "region", StringType(), required=True),
    NestedField(2, "store_id", IntegerType(), required=True),
    NestedField(3, "sku", StringType()),
    NestedField(4, "quantity", LongType()),
    NestedField(5, "shipped", BooleanType()),
)
SPEC = PartitionSpec(PartitionField(1, 1000, IdentityTransform(), "region"))
QUERY = dict(snapshotId=202, columns=["sku", "quantity", "shipped"], predicates=[
    dict(column="region", op="eq", value="west"),
    dict(column="store_id", op="ge", value=20),
    dict(column="quantity", op="ge", value=2),
    dict(column="shipped", op="notNull", value=None),
])
ITEMS = [
    ("tea", None, True), ("tea", 5, None), ("tea", 5, True), ("tea", 5, True),
    (None, 0, False), ("cocoa", 9, False), (None, 7, True), ("茶", 12, True),
]


def write_table(root, size):
    if not 8 <= size <= 1_000_000:
        raise ValueError("expected 8..1000000 rows per file")
    data, meta = root / "data", root / "metadata"
    data.mkdir(parents=True)
    meta.mkdir()
    io = PyArrowFileIO()
    table = new_table_metadata(
        schema=SCHEMA, partition_spec=SPEC, sort_order=SortOrder(), location=root.as_uri(),
        properties={"format-version": "2"}, table_uuid=UUID(int=4701),
    )
    files = []
    for i, (region, shop) in enumerate((("west", 10), ("east", 25), ("west", 25), ("east", 60))):
        path = data / f"region-{region}" / f"orders-{i}.parquet"
        path.parent.mkdir(exist_ok=True)
        rows = [dict(region=region, store_id=shop, sku=sku, quantity=n, shipped=done)
                for sku, n, done in (ITEMS[j % len(ITEMS)] for j in range(size))]
        pq.write_table(pa.Table.from_pylist(rows, schema=schema_to_pyarrow(SCHEMA)), path,
                       row_group_size=31, compression="snappy")
        files.append(parquet_file_to_data_file(io=io, table_metadata=table, file_path=path.as_uri()))

    # One delete file applies to data files from two commits in the same partition.
    # At position 2 the deleted row is identical to the survivor at position 3.
    path = data / "west-deletes.parquet"
    targets = [(files[0].file_path, 1), (files[2].file_path, 2)]
    if size > 34:
        targets.append((files[2].file_path, 34))
    pq.write_table(pa.table({"file_path": [u for u, _ in targets], "pos": [i for _, i in targets]},
                            schema=schema_to_pyarrow(DELETE_SCHEMA)), path)
    delete = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES, file_path=path.as_uri(),
        file_format=FileFormat.PARQUET, partition=Record("west"), record_count=len(targets),
        file_size_in_bytes=path.stat().st_size, spec_id=0,
    )
    commits = [[*files[:2]], [files[2], delete], [files[3]]]
    manifests, snapshots, log = [], [], []
    parent = None
    for seq, batch in enumerate(commits, 1):
        sid, ts = seq * 101, 1770000000000 + 100 * seq
        for j, f in enumerate(batch):
            writer = DeleteWriter if f is delete else ManifestWriterV2
            output = meta / f"manifest-{seq}-{j}.avro"
            with writer(SPEC, SCHEMA, io.new_output(output.as_uri()), sid, "null") as w:
                w.add_entry(ManifestEntry.from_args(
                    status=ManifestEntryStatus.ADDED, snapshot_id=sid,
                    sequence_number=None, file_sequence_number=None, data_file=f,
                ))
            manifest = w.to_manifest_file()
            manifest.sequence_number = manifest.min_sequence_number = seq
            manifests.append(manifest)
        listing = meta / f"snap-{sid}.avro"
        with write_manifest_list(2, io.new_output(listing.as_uri()), sid, parent, seq, "null") as writer:
            writer.add_manifests(manifests)
        op = Operation.OVERWRITE if seq == 2 else Operation.APPEND
        snapshots.append(Snapshot(snapshot_id=sid, parent_snapshot_id=parent, sequence_number=seq,
                                  timestamp_ms=ts, manifest_list=listing.as_uri(), schema_id=0,
                                  summary=Summary(operation=op)))
        log.append(SnapshotLogEntry(snapshot_id=sid, timestamp_ms=ts))
        parent = sid
    table = table.model_copy(update={
        "snapshots": snapshots, "snapshot_log": log, "refs": {"main": SnapshotRef(snapshot_id=sid, type="branch")},
        "current_snapshot_id": sid, "last_sequence_number": seq, "last_updated_ms": ts,
    })
    metadata = meta / "v1.metadata.json"
    metadata.write_text(table.model_dump_json())
    (root / "query.json").write_text(json.dumps(QUERY, indent=2) + "\n")
    return metadata


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("root", type=Path)
    parser.add_argument("--rows-per-file", type=int, default=128)
    args = parser.parse_args()
    if args.root.exists():
        parser.error("expected a new table directory")
    print(write_table(args.root.resolve(), args.rows_per_file))
