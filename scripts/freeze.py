"""Read a local Iceberg v2 snapshot without an engine scan or metadata pruning."""
from __future__ import annotations

from datetime import date, timedelta
from hashlib import sha256
import json
from pathlib import Path
from urllib.parse import urlsplit

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq

from upgrade_format import (
    DECIMAL, EQUALITY, MAX_DELETES, MAX_FILES, MAX_PHYSICAL, SNAPSHOT, digest, key_fields,
    query_shape, read, relative, validate_columns, validate_snapshot, wire,
)
from verify import array, integer, require


def local_uri(uri):
    """Permit all three common local spellings. Decline encoded/ambiguous paths."""
    require(type(uri) is str and "%" not in uri and "\\" not in uri and
            all(ord(c) >= 32 for c in uri), "unsupported local path encoding")
    path = Path(urlsplit(uri).path)
    require(path.is_absolute() and uri in (str(path), "file:" + str(path), "file://" + str(path)),
            "expected an absolute local Iceberg path")
    return path


def fingerprint(root, path):
    require(path.is_relative_to(root) and path.resolve(strict=True) == path and path.is_file(),
            "expected a regular file under the table root without symlinks")
    h = sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            h.update(block)
    return dict(path=relative(path.relative_to(root).as_posix()), size=path.stat().st_size, sha256=h.hexdigest())


def assert_unchanged(root, doc):
    for stored in doc["inventory"]["artifacts"]:
        path = root / stored["path"]
        require(fingerprint(root, path) == stored, "Iceberg snapshot bytes changed during measurement")


def avro(path, limit):
    with path.open("rb") as stream:
        contents = fastavro.reader(stream)
        require(contents.metadata.get("format-version") == "2", "expected v2 manifest metadata")
        rows = []
        for r in contents:
            require(len(rows) < limit, "too many manifest records")
            rows.append(r)
        if any(r.get("status") in (0, 1) and r["data_file"]["content"] == 2 for r in rows):
            data, = [x for x in contents.writer_schema["fields"] if x["name"] == "data_file"]
            ids, = [x for x in data["type"]["fields"] if x["name"] == "equality_ids"]
            elem, = [x for x in ids["type"] if x != "null"]
            require(data["field-id"] == 2 and ids["field-id"] == 135 and elem["element-id"] == 136 and
                    elem["type"] == "array" and elem["items"] == "int",
                    "expected v2 equality_ids (field 135, list<136: int>)")
        return contents.metadata, rows


def columns_in(schema):
    lookup = {}
    ids = set()
    for f in schema["fields"]:
        name, field_id = f["name"], integer(f["id"], 1, 2**31-1)
        require(field_id not in ids and name.casefold() not in lookup, "ambiguous schema")
        ids.add(field_id)
        lookup[name.casefold()] = {k: f[k] for k in ("id", "name", "type", "required")}
    return {f["name"]: f for f in lookup.values()}


def partition_specs(table):
    """One data spec, optionally joined by a global equality-delete spec."""
    specs = array(table["partition-specs"], 1, 2)
    lookup = {integer(s["spec-id"], 0, 2**31-1): s for s in specs}
    primary = integer(table["default-spec-id"], 0, 2**31-1)
    require(len(lookup) == len(specs) and primary in lookup, "ambiguous partition spec")
    spec = lookup[primary]
    require(all(p["transform"] == "identity" for p in spec["fields"]),
            "only identity partitions supported")
    if len(specs) == 2:
        other, = [s for s in specs if s["spec-id"] != primary]
        require(spec["fields"] and other["fields"] == [],
                "only a global equality-delete spec may accompany the data spec")
    return spec, lookup


def selected_columns(table, snap, q, key_ids=()):
    sid = integer(snap.get("schema-id", table["current-schema-id"]))
    schema, = [s for s in table["schemas"] if s["schema-id"] == sid]
    now, = [s for s in table["schemas"] if s["schema-id"] == table["current-schema-id"]]
    cols, current = columns_in(schema), columns_in(now)
    names = {f["id"]: f["name"] for f in cols.values()}
    spec, _ = partition_specs(table)
    by = [names[p["source-id"]] for p in spec["fields"]]
    needed = set(q["columns"]) | set(by) | {p["column"] for p in q["predicates"]}
    require(set(key_ids) <= names.keys(), "unknown, dropped or nested equality field ID")
    needed.update(names[i] for i in key_ids)
    fields = [f for key, f in cols.items() if key in needed]
    validate_columns(fields, by, q, key_ids)
    require(all(current[f["name"]] == f for f in fields), "selected columns changed since snapshot")
    return sid, spec, fields, by


def compatible(dtype, kind):
    if kind == "string":
        return pa.types.is_string(dtype) or pa.types.is_large_string(dtype)
    m = DECIMAL.fullmatch(kind)
    if m:
        return dtype == pa.decimal128(int(m[1]), int(m[2]))
    return dtype == {"int": pa.int32(), "long": pa.int64(), "date": pa.date32(),
                     "boolean": pa.bool_()}[kind]


def physical(path, cols, count):
    """Use Parquet field IDs and read every selected column from every row group."""
    with pq.ParquetFile(path) as pf:
        require(pf.metadata.num_rows == count, "Parquet record count differs from manifest")
        fields = {}
        names = set()
        for f in pf.schema_arrow:
            fid = int((f.metadata or {}).get(b"PARQUET:field_id", b"-1"))
            require(fid > 0 and fid not in fields and f.name.casefold() not in names,
                    "missing or ambiguous Parquet field ID")
            fields[fid] = f
            names.add(f.name.casefold())
        selected = []
        for c in cols:
            require(c["id"] in fields, "missing selected Parquet field ID")
            f = fields[c["id"]]
            require(f.name == c["name"] and compatible(f.type, c["type"]),
                    "selected Parquet field name or type changed")
            selected.append(f.name)
        # ParquetFile.read avoids dataset/hive partition inference and filtering.
        result = pf.read(columns=selected, use_threads=False)
        values = [result[name].to_pylist() for name in selected]
        require(all(len(column) == count for column in values), "incomplete physical read")
        return [[wire(x) for x in row] for row in zip(*values, strict=True)]


DELETE_COLUMNS = [dict(name="file_path", id=2147483546, type="string"),
                  dict(name="pos", id=2147483545, type="long")]


def partition_values(partition, spec, by, types):
    names = [p["name"] for p in spec["fields"]]
    require(len(names) == len(set(names)) and set(partition) == set(names), "partition shape mismatch")
    values = []
    for key, name in zip(names, by, strict=True):
        value = partition[key]
        if types[name] == "date" and type(value) is int:
            value = date(1970, 1, 1) + timedelta(days=value)
        values.append(wire(value))
    return values


def freeze(metadata, q):
    query_shape(q)
    metadata = metadata.absolute()
    root = metadata.parent.parent
    require(metadata.parent.name == "metadata" and metadata.name.endswith(".metadata.json"),
            "expected <table>/metadata/*.metadata.json")
    artifacts = {}

    def register(path, size=None):
        info = fingerprint(root, path)
        key = info["path"]
        require(key not in artifacts, "duplicate file in snapshot")
        if size is not None:
            require(info["size"] == integer(size, 1), "manifest file size mismatch")
        artifacts[key] = info
        return key

    origin = register(metadata)
    table = read(metadata)
    require(local_uri(table["location"].rstrip("/")) == root, "metadata is not in the table root")
    require(integer(table["format-version"]) == 2, "only Iceberg format v2 is supported")
    require(not {"py-io-impl", "io-impl"}.intersection(table.get("properties", {})),
            "custom table file IO is unsupported")
    sid = q["snapshotId"]
    selected = [s for s in table["snapshots"] if s["snapshot-id"] == sid]
    require(len(selected) == 1, "snapshot ID is absent or ambiguous")
    snap = selected[0]
    sequence = integer(snap["sequence-number"], 0, integer(table["last-sequence-number"]))
    spec, specs = partition_specs(table)
    path = local_uri(snap["manifest-list"])
    listing = register(path)
    list_header, manifests = avro(path, MAX_FILES)
    require(list_header["snapshot-id"] == str(sid) and list_header["sequence-number"] == str(sequence),
            "manifest list is for a different snapshot")
    files, deletes, entries = {}, {}, []
    equality, pending, schemas = [], [], []
    key_ids = set()
    physical_rows = delete_rows = 0
    for index, m in enumerate(manifests):
        path = local_uri(m["manifest_path"])
        key = register(path, m["manifest_length"])
        header, records = avro(path, MAX_FILES * 4)
        label = ("data", "deletes")[integer(m["content"], 0, 1)]
        require(header["content"] == label, "manifest content mismatch")
        seq = integer(m["sequence_number"], 0, sequence)
        spec_id = integer(m["partition_spec_id"], 0, 2**31-1)
        require(spec_id in specs and header["partition-spec-id"] == str(spec_id) and
                json.loads(header["partition-spec"]) == specs[spec_id]["fields"],
                "manifest partition spec does not match metadata")
        schemas.append(columns_in(json.loads(header["schema"])))
        statuses = [integer(r["status"], 0, 2) for r in records]
        for status, field in enumerate(("existing_files_count", "added_files_count", "deleted_files_count")):
            if m.get(field) is not None:
                require(integer(m[field]) == statuses.count(status), "manifest file count mismatch")
        entries.append(dict(path=key, seq=seq, content=label, removed=statuses.count(2),
                            live=len(records) - statuses.count(2)))
        for entry in records:
            if entry["status"] == 2:
                continue
            data_seq = entry["sequence_number"]
            if data_seq is None:
                require(entry["status"] == 1, "only ADDED entries can inherit a sequence")
                data_seq = seq
            integer(data_seq, 0, seq)
            f = entry["data_file"]
            kind = integer(f["content"], 0, 2)
            require((kind == 0) == (label == "data") and f["file_format"] == "PARQUET",
                    "inconsistent manifest content or unsupported non-Parquet file")
            require(f.get("key_metadata") is None, "encrypted files are unsupported")
            require(spec_id == spec["spec-id"] or kind == 2,
                    "data and position deletes must share one stable partition spec")
            if kind == 2:
                key_ids.update(key_fields(f["equality_ids"]))
                require(f.get("referenced_data_file") is None, "unexpected equality delete reference")
            else:
                require(f.get("equality_ids") is None, "unexpected equality IDs on other file")
            uri = f["file_path"]
            path = local_uri(uri)
            name = register(path, f["file_size_in_bytes"])
            row = dict(path=name, seq=data_seq, manifest=index)
            count = integer(f["record_count"])
            if label == "data":
                physical_rows += count
                require(physical_rows <= MAX_PHYSICAL, "physical row budget exceeded")
            else:
                delete_rows += count
                require(delete_rows <= MAX_DELETES, "delete budget exceeded")
            pending.append((f, path, row, spec_id, count))
            require(len(pending) <= MAX_FILES * 2, "too many live files")

    # A delete manifest may appear after the data files whose hidden columns
    # must be read. Resolve every key dependency before opening any Parquet.
    schema_id, spec, columns, by = selected_columns(table, snap, q, key_ids)
    types = {c["name"]: c["type"] for c in columns}
    by_id = {c["id"]: c for c in columns}
    for manifest_cols in schemas:
        require(all(manifest_cols.get(c["name"]) == c for c in columns), "selected manifest schema changed")
    for f, path, row, spec_id, count in pending:
        partition_by = by if spec_id == spec["spec-id"] else []
        row["partition"] = partition_values(f["partition"], specs[spec_id], partition_by, types)
        uri = f["file_path"]
        if f["content"] == 0:
            files[uri] = dict(**row, rows=physical(path, columns, count))
        elif f["content"] == 1:
            targets = physical(path, DELETE_COLUMNS, count)
            require(targets == sorted(targets), "unsorted position delete file")
            ref = f.get("referenced_data_file")
            require(ref is None or all(t[0] == ref for t in targets), "inconsistent delete reference")
            deletes[uri] = dict(**row, targets=targets)
        else:
            ids = f["equality_ids"]
            keys = physical(path, [by_id[i] for i in ids], count)
            equality.append(dict(**row, specId=spec_id, equalityIds=ids, rows=keys))
    order = sorted(files, key=lambda k: files[k]["path"])
    ids = {uri: i for i, uri in enumerate(order)}
    for f in deletes.values():
        for target in f["targets"]:
            require(target[0] in ids, "position target does not exactly name a live data URI")
            target[0] = ids[target[0]]
    inv = dict(metadata=origin, manifestList=listing, sequence=sequence, schemaId=schema_id,
               specId=spec["spec-id"], columns=columns, partitionBy=by, manifests=entries,
               files=[files[k] for k in order], deletes=sorted(deletes.values(), key=lambda x: x["path"]),
               artifacts=[artifacts[k] for k in sorted(artifacts)])
    if equality:
        inv["equalityDeletes"] = sorted(equality, key=lambda x: x["path"])
    binding = dict(tableUuid=table["table-uuid"], snapshotId=sid, metadataSha256=artifacts[origin]["sha256"],
                   querySha256=digest(q), inventorySha256=digest(inv))
    doc = dict(format=EQUALITY if equality else SNAPSHOT, query=q, inventory=inv, binding=binding)
    validate_snapshot(doc)
    assert_unchanged(root, doc)
    return doc
