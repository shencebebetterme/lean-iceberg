"""Independent, unfiltered snapshot read using JSON, fastavro and whole Parquet files."""
import json
from pathlib import Path
from urllib.parse import unquote, urlsplit

import fastavro
import pyarrow.parquet as pq
from pyiceberg.io.pyarrow import schema_to_pyarrow

from fixture import SCHEMA, DELETE_SCHEMA
from model import MAX_FILES, MAX_ROWS, file_name
from verify import integer, require


def local(root: Path, uri):
    parts = urlsplit(uri)
    path = Path(unquote(parts.path)).resolve(strict=True)
    require(uri == path.as_uri() and path.is_relative_to(root) and path.is_file(),
            "expected a canonical local file URI under table root")
    return path


def avro(path):
    with path.open("rb") as f:
        reader = fastavro.reader(f)
        require(reader.metadata.get("format-version") == "2", "expected Iceberg v2 Avro metadata")
        return reader.metadata, list(reader)


def current(metadata):
    """Check the current snapshot and read every live manifest entry, without pruning."""
    root = metadata.parent.parent
    table = json.loads(metadata.read_bytes())
    require(table["location"] == root.as_uri(), "table metadata must live under <root>/metadata")
    require(table["format-version"] == 2 and table["partition-specs"] == [{"spec-id": 0, "fields": []}]
            and table["default-spec-id"] == 0, "expected unpartitioned Iceberg v2")
    require(table["current-schema-id"] == 0 and table["schemas"] == [json.loads(SCHEMA.model_dump_json())],
            "expected the three audit columns with stable field IDs")
    sid = integer(table["current-snapshot-id"])
    (snap,) = [s for s in table["snapshots"] if s["snapshot-id"] == sid]
    sequence = integer(snap["sequence-number"], 0, table["last-sequence-number"])
    header, manifests = avro(local(root, snap["manifest-list"]))
    require(header["snapshot-id"] == str(sid) and header["sequence-number"] == str(sequence),
            "manifest list points to a different snapshot")
    files, deletes = {}, {}
    for m in manifests:
        path = local(root, m["manifest_path"])
        require(path.stat().st_size == m["manifest_length"], "manifest length mismatch")
        content = integer(m["content"], 0, 1)
        seq = integer(m["sequence_number"], 0, sequence)
        header, entries = avro(path)
        require(m["partition_spec_id"] == 0 and header["partition-spec-id"] == "0" and
                json.loads(header["partition-spec"]) == [], "partitioned manifest")
        require(header["content"] == ("data", "deletes")[content], "manifest content mismatch")
        for entry in entries:
            status = integer(entry["status"], 0, 2)
            if status == 2:  # removed file, not a live row-level delete
                continue
            age = entry["sequence_number"]  # data sequence, not file_sequence_number
            if age is None:
                require(status == 1, "only ADDED entries can inherit the manifest sequence number")
                age = seq
            integer(age, 0, seq)
            f = entry["data_file"]
            uri = f["file_path"]
            require(uri not in files and uri not in deletes, "duplicate live file path")
            require(f["content"] == content and f["file_format"] == "PARQUET" and f["partition"] == {},
                    "unsupported content, format or partition")
            file = local(root, uri)
            name = file_name(file.relative_to(root).as_posix())
            require(file.stat().st_size == f["file_size_in_bytes"], "file size differs from manifest")
            pf = pq.ParquetFile(file)
            require(pf.metadata.num_rows == integer(f["record_count"], 1, MAX_ROWS),
                    "physical row count differs from manifest")
            schema = schema_to_pyarrow(DELETE_SCHEMA if content else SCHEMA)
            require(pf.schema_arrow.equals(schema, check_metadata=True),
                    "unexpected columns, types or Parquet field IDs")
            target = deletes if content else files
            require(len(target) < MAX_FILES, "too many live files")
            target[uri] = (dict(path=name, seq=age), pf.read().to_pylist())

    file_ids = {uri: i for i, uri in enumerate(sorted(files))}
    delete_ids = {uri: i for i, uri in enumerate(sorted(deletes))}
    data_files = []
    for uri, i in file_ids.items():
        source, rows = files[uri]
        require(all(row["file_id"] == i and row["ordinal"] == p for p, row in enumerate(rows)),
                "file_id and ordinal must encode the path rank and zero-based physical position")
        data_files.append(dict(**source, values=[r["amount"] for r in rows]))
    delete_files = []
    for uri in delete_ids:
        source, rows = deletes[uri]
        # Match the exact full URI before stripping the transient root.
        targets = [[file_ids[r["file_path"]], r["pos"]] for r in rows]
        delete_files.append(dict(**source, targets=targets))
    return dict(id=sid, sequence=sequence), data_files, delete_files, file_ids, delete_ids
