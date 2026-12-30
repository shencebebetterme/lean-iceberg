"""Build a local unpartitioned Iceberg v2 table, including separate Avro delete manifests."""
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import PyArrowFileIO, parquet_file_to_data_file, schema_to_pyarrow
from pyiceberg.manifest import (
    DataFile, DataFileContent, FileFormat, ManifestContent, ManifestEntry, ManifestEntryStatus,
    ManifestWriterV2, write_manifest_list,
)
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.metadata import new_table_metadata
from pyiceberg.table.refs import SnapshotRef
from pyiceberg.table.snapshots import Operation, Snapshot, SnapshotLogEntry, Summary
from pyiceberg.table.sorting import SortOrder
from pyiceberg.typedef import Record
from pyiceberg.types import LongType, NestedField, StringType

SCHEMA = Schema(
    NestedField(1, "file_id", LongType(), required=True),
    NestedField(2, "ordinal", LongType(), required=True),
    NestedField(3, "amount", LongType()),
)
DELETE_SCHEMA = Schema(
    NestedField(2147483546, "file_path", StringType(), required=True),
    NestedField(2147483545, "pos", LongType(), required=True),
)
SPEC = PartitionSpec()


class DeleteWriter(ManifestWriterV2):
    """The 0.12 writer defaults to data manifests. Mark both Avro and list content."""

    def content(self):
        return ManifestContent.DELETES

    @property
    def _meta(self):
        return {**super()._meta, "content": "deletes"}


def build(root, *, same_commit):
    data = root / "data"
    metadata = root / "metadata"
    data.mkdir(parents=True)
    metadata.mkdir()
    io = PyArrowFileIO()
    table = new_table_metadata(
        schema=SCHEMA, partition_spec=SPEC, sort_order=SortOrder(), location=root.as_uri(),
        properties={"format-version": "2"}, table_uuid=UUID(int=37),
    )
    uris = []
    files = []
    for i, values in enumerate(([0, 42, None, 7, 51], [3, None, 8, 8, 8, 6, 8])):
        path = data / f"part-{i}.parquet"
        n = len(values)
        payload = pa.table({"file_id": [i] * n, "ordinal": range(n), "amount": values},
                           schema=schema_to_pyarrow(SCHEMA))
        pq.write_table(payload, path, row_group_size=2, compression="none")
        uris.append(path.as_uri())
        files.append(parquet_file_to_data_file(io=io, table_metadata=table, file_path=path.as_uri()))
    target = data / "deletes.parquet"
    tombstones = pa.table({"file_path": uris, "pos": [1, 2]}, schema=schema_to_pyarrow(DELETE_SCHEMA))
    pq.write_table(tombstones, target, compression="none")
    delete = DataFile.from_args(
        content=DataFileContent.POSITION_DELETES, file_path=target.as_uri(),
        file_format=FileFormat.PARQUET, partition=Record(), record_count=2,
        file_size_in_bytes=target.stat().st_size,
    )
    manifests = []
    snapshots = []
    log = []
    parent = None
    commits = [[files[0]], [files[1], delete]] if same_commit else [[files[0]], [files[1]], [delete]]
    for seq, batch in enumerate(commits, 1):
        sid = seq * 101
        ts = 1770000000000 + 100 * seq
        for file in batch:
            deletes = file.content == DataFileContent.POSITION_DELETES
            output = metadata / f"m{seq}-{'del' if deletes else 'data'}.avro"
            writer = DeleteWriter if deletes else ManifestWriterV2
            with writer(SPEC, SCHEMA, io.new_output(output.as_uri()), sid, "null") as w:
                w.add_entry(ManifestEntry.from_args(
                    status=ManifestEntryStatus.ADDED, snapshot_id=sid,
                    sequence_number=None, file_sequence_number=None, data_file=file,
                ))
            mf = w.to_manifest_file()
            mf.sequence_number = seq
            mf.min_sequence_number = seq
            manifests.append(mf)
        listing = metadata / f"snap-{sid}.avro"
        with write_manifest_list(2, io.new_output(listing.as_uri()), sid, parent, seq, "null") as writer:
            writer.add_manifests(manifests)
        op = Operation.APPEND if delete not in batch else (Operation.DELETE if len(batch) == 1 else Operation.OVERWRITE)
        snapshots.append(Snapshot(snapshot_id=sid, parent_snapshot_id=parent, sequence_number=seq,
                                  timestamp_ms=ts, manifest_list=listing.as_uri(), schema_id=0,
                                  summary=Summary(operation=op)))
        log.append(SnapshotLogEntry(snapshot_id=sid, timestamp_ms=ts))
        parent = sid
    table = table.model_copy(update={
        "snapshots": snapshots, "snapshot_log": log, "refs": {"main": SnapshotRef(snapshot_id=sid, type="branch")},
        "current_snapshot_id": sid, "last_sequence_number": seq, "last_updated_ms": ts,
    })
    file = metadata / "v1.metadata.json"
    file.write_text(table.model_dump_json())
    return file


if __name__ == "__main__":
    import argparse
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="new table directory")
    parser.add_argument("--defer", action="store_true", help="commit position deletes after both data files")
    args = parser.parse_args()
    if args.root.exists():
        parser.error("expected a new table directory")
    print(build(args.root.resolve(), same_commit=not args.defer))
