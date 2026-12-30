"""Write a v2 order ledger with composite, optional and overlapping delete keys."""
import argparse
from pathlib import Path
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import PyArrowFileIO, parquet_file_to_data_file, schema_to_pyarrow
from pyiceberg.manifest import (
    DataFile, DataFileContent, FileFormat, ManifestEntry, ManifestEntryStatus,
    ManifestWriterV2, data_file_with_partition, manifest_entry_schema_with_data_file, write_manifest_list,
)
from pyiceberg.partitioning import PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.metadata import new_table_metadata
from pyiceberg.table.refs import SnapshotRef
from pyiceberg.table.snapshots import Operation, Snapshot, SnapshotLogEntry, Summary
from pyiceberg.table.sorting import SortOrder
from pyiceberg.typedef import Record
from pyiceberg.types import IntegerType, ListType, LongType, NestedField, StringType, StructType

from fixture import DELETE_SCHEMA, DeleteWriter
from upgrade_fixture import SPEC
from upgrade_format import canonical

SCHEMA = Schema(
    NestedField(1, "region", StringType(), required=True),
    NestedField(2, "channel", StringType()),
    NestedField(3, "store", IntegerType(), required=True),
    NestedField(4, "coupon", StringType()),
    NestedField(5, "net", LongType(), required=True),
)
QUERY = dict(snapshotId=303, columns=["region", "net"], predicates=[
    dict(column="net", op="gt", value=0),
])
ORDERS = [
    (1, None, 100), (1, None, 100), (2, None, 110), (1, "tea", 120), (2, "tea", 130),
    (4, "sale", 140), (5, "full", 150), (7, "sale", 160), (1, None, -10),
]


class V2Schema:
    """Use the spec's list<int> for equality_ids, including in mixed manifests."""

    def _with_partition(self, format_version):
        data = data_file_with_partition(
            format_version=format_version, partition_type=self._spec.partition_type(self._schema))
        key_ids = ListType(element_id=136, element_type=IntegerType(), element_required=True)
        fields = [NestedField(135, "equality_ids", key_ids) if f.field_id == 135 else f
                  for f in data.fields]
        return manifest_entry_schema_with_data_file(format_version=format_version, data_file=StructType(*fields))


class DataWriter(V2Schema, ManifestWriterV2):
    pass


class DeletionsWriter(V2Schema, DeleteWriter):
    pass


def write_table(root, *, scope="partition", dense=False):
    """Scope controls the single-column key. It can use a separate global spec."""
    if scope not in ("partition", "global", "unpartitioned"):
        raise ValueError("unknown scope")
    data, meta = root / "data", root / "metadata"
    data.mkdir(parents=True)
    meta.mkdir()
    io = PyArrowFileIO()
    spec = PartitionSpec() if scope == "unpartitioned" else SPEC
    single = PartitionSpec(spec_id=1) if scope == "global" else spec
    table = new_table_metadata(
        schema=SCHEMA, partition_spec=spec, sort_order=SortOrder(), location=root.as_uri(),
        properties={"format-version": "2"}, table_uuid=UUID(int=4802),
    )
    if scope == "global":
        table = table.model_copy(update={"partition_specs": [spec, single]})

    def orders(name, region, values):
        rows = [dict(region=region, channel="online", store=n, coupon=c, net=v) for n, c, v in values]
        path = data / f"{name}.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema=schema_to_pyarrow(SCHEMA)), path,
                       row_group_size=1024 if len(rows) > 1024 else 3)
        return parquet_file_to_data_file(io=io, table_metadata=table, file_path=path.as_uri())

    def deletes(name, partition_spec, schema, rows, ids=None):
        path = data / f"{name}.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema=schema_to_pyarrow(schema)), path)
        return DataFile.from_args(
            content=DataFileContent.EQUALITY_DELETES if ids else DataFileContent.POSITION_DELETES,
            file_path=path.as_uri(), file_format=FileFormat.PARQUET,
            partition=Record("west") if partition_spec.fields else Record(),
            record_count=len(rows), file_size_in_bytes=path.stat().st_size, equality_ids=ids,
        )

    # The optional dense case fills the 65,536-row snapshot. Every added
    # physical row should disappear through one composite equality key.
    extra = [(1, None, 100)] * (65536 - 27) if dense else []
    west = orders("a-west", "west", ORDERS + extra)
    east = orders("b-east", "east", ORDERS)
    same = orders("c-same", "west", [(1, None, 25), (2, "tea", 26), (7, "sale", 27), (4, "sale", 28)])
    after = orders("d-after", "west", [(1, None, 35), (2, "tea", 36), (4, "sale", 38)])
    # Manifest ID order differs from Parquet order. Payload 'net' is not a delete key.
    pair = deletes("pair", spec, SCHEMA.select("store", "coupon", "net"),
                   [dict(store=n, coupon=c, net=-99) for n, c in
                    [(1, None), (2, "tea"), (1, None), (6, "茶")]], [4, 3])
    store = deletes("store", single, SCHEMA.select("store"), [dict(store=4)], [3])
    position = deletes("positions", spec, DELETE_SCHEMA, [
        dict(file_path=west.file_path, pos=0), dict(file_path=west.file_path, pos=7),
        dict(file_path=same.file_path, pos=2),
    ])
    # The west rewrite replaces a file without changing its logical data age.
    prior = orders("p-prior", "west", [(1, None, 100), (3, None, 300)])
    rewrite = orders("e-rewrite", "west", [(1, None, 100), (3, None, 300)])
    batches = [
        [(spec, [(west, None), (east, None)]), (spec, [(prior, None)])],
        [(spec, [(same, None)]), (spec, [(pair, None), (position, None)]), (single, [(store, None)])],
        [(spec, [(after, None), (rewrite, 1), (prior, 1)])],
    ]
    manifests, snapshots, log = [], [], []
    parent = None
    for seq, batch in enumerate(batches, 1):
        sid, ts = seq * 101, 1770000000000 + 100 * seq
        if seq == 3:
            # Replace the prior file's manifest with its explicit removal.
            del manifests[1]
        for j, (partition_spec, files) in enumerate(batch):
            kind = DataWriter if files[0][0].content == DataFileContent.DATA else DeletionsWriter
            output = meta / f"manifest-{seq}-{j}.avro"
            with kind(partition_spec, SCHEMA, io.new_output(output.as_uri()), sid, "null") as w:
                for f, data_seq in files:
                    removed = seq == 3 and f is prior
                    w.add_entry(ManifestEntry.from_args(
                        status=ManifestEntryStatus.DELETED if removed else ManifestEntryStatus.ADDED,
                        snapshot_id=sid, sequence_number=data_seq,
                        file_sequence_number=1 if removed else None, data_file=f,
                    ))
            manifest = w.to_manifest_file()
            manifest.sequence_number = seq
            manifest.min_sequence_number = min(ds or seq for _, ds in files)
            manifests.append(manifest)
        listing = meta / f"snap-{sid}.avro"
        with write_manifest_list(2, io.new_output(listing.as_uri()), sid, parent, seq, "null") as writer:
            writer.add_manifests(manifests)
        op = Operation.APPEND if seq == 1 else Operation.OVERWRITE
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
    (root / "query.json").write_bytes(canonical(QUERY) + b"\n")
    return metadata


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("root", type=Path)
    parser.add_argument("--scope", choices=("partition", "global", "unpartitioned"), default="partition")
    parser.add_argument("--dense", action="store_true", help="add 65,509 matching orders to the west file")
    args = parser.parse_args()
    if args.root.exists():
        parser.error("expected a new table directory")
    print(write_table(args.root.resolve(), scope=args.scope, dense=args.dense))
