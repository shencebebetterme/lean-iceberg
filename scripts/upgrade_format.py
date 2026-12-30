"""The frozen snapshot and external observation protocol. Standard library only."""
from __future__ import annotations

from collections import Counter
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import PurePosixPath
import re
from uuid import UUID

from verify import _invalid_number, _object, _read, array, fields, integer, require

SNAPSHOT = "iceberg-snapshot-v1"
EQUALITY = "iceberg-snapshot-v2"
RESULT = "iceberg-result-v1"
MAX_PHYSICAL = 65536
MAX_ROWS = MAX_PHYSICAL * 2
MAX_CELLS = 262144
MAX_DELETES = 8192
MAX_EQUALITY_WORK = 1 << 20
MAX_FILES = 512
MAX_COLUMNS = 16
MAX_BYTES = 64 << 20
OPS = ("eq", "lt", "le", "gt", "ge", "isNull", "notNull")
DECIMAL = re.compile(r"decimal\(([1-9][0-9]?), *(0|[1-9][0-9]?)\)")


def parse(raw):
    doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_object,
                     parse_constant=_invalid_number, parse_float=_invalid_number)
    require(type(doc) is dict, "expected JSON object")
    return doc


def read(path):
    return parse(_read(path, MAX_BYTES))


def canonical(doc):
    return json.dumps(doc, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def digest(doc):
    return sha256(canonical(doc)).hexdigest()


def relative(value):
    require(type(value) is str and 0 < len(value) <= 4096 and "\x00" not in value and
            "\\" not in value and ":" not in value, "expected relative table path")
    path = PurePosixPath(value)
    require(path.parts and not path.is_absolute() and ".." not in path.parts and
            path.as_posix() == value, "non-canonical relative table path")
    return value


def identifier(name):
    require(type(name) is str and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,127}", name),
            "expected an unambiguous top-level column name")
    return name


def scalar(kind, x):
    """Validate one non-null JSON scalar with the Iceberg type and bounds."""
    if kind == "string":
        require(type(x) is str and len(x.encode("utf-8")) <= 65536 and "\x00" not in x,
                "expected UTF-8 string")
    elif kind == "boolean":
        require(type(x) is bool, "expected boolean")
    elif kind == "int":
        integer(x, -(2**31), 2**31-1)
    elif kind == "long":
        integer(x, -(2**63))
    elif kind == "date":
        require(type(x) is str and date.fromisoformat(x).isoformat() == x,
                "expected YYYY-MM-DD")
    else:
        m = DECIMAL.fullmatch(kind)
        require(m, "unsupported type")
        precision, scale = map(int, m.groups())
        suffix = r"\.[0-9]{" + str(scale) + "}" if scale else ""
        require(type(x) is str and len(x) <= 41 and
                re.fullmatch(r"-?(?:0|[1-9][0-9]*)" + suffix, x), "expected exact decimal string")
        amount = int(x.replace(".", ""))
        require(abs(amount) < 10**precision and (amount != 0 or not x.startswith("-")),
                "noncanonical or out-of-range decimal")


def typed(kind, x):
    if x is None:
        return None
    if kind == "date":
        return date.fromisoformat(x)
    if DECIMAL.fullmatch(kind):
        return Decimal(x)
    return x


def wire(value):
    if isinstance(value, Decimal):
        return format(value, "f")
    if type(value) is date:
        return value.isoformat()
    return value


def query_shape(q):
    fields(q, "snapshotId", "columns", "predicates")
    integer(q["snapshotId"], 1)
    names = [identifier(name) for name in array(q["columns"], 1, MAX_COLUMNS)]
    require(len(set(names)) == len(names), "duplicate projection")
    for p in array(q["predicates"], 0, 16):
        fields(p, "column", "op", "value")
        identifier(p["column"])
        require(p["op"] in OPS, "unsupported predicate")
        require((p["value"] is None) == (p["op"] in ("isNull", "notNull")),
                "null literals are reserved for null predicates")


def validate_columns(columns, by, q, key_ids=()):
    lookup, ids = {}, set()
    for c in array(columns, 1, MAX_COLUMNS):
        fields(c, "id", "name", "type", "required")
        name = identifier(c["name"])
        fid = integer(c["id"], 1, 2**31-1)
        kind = c["type"]
        require(type(kind) is str and type(c["required"]) is bool, "invalid column type")
        if kind not in ("int", "long", "string", "boolean", "date"):
            m = DECIMAL.fullmatch(kind)
            require(m and int(m[2]) <= int(m[1]) <= 38, "unsupported selected Iceberg type")
        require(fid not in ids and name.casefold() not in lookup, "ambiguous selected field")
        ids.add(fid)
        lookup[name.casefold()] = c
    types = {c["name"]: c["type"] for c in columns}
    partition = [identifier(name) for name in array(by, 0, MAX_COLUMNS)]
    require(len(set(partition)) == len(partition), "duplicate partition field")
    requested = set(partition) | set(q["columns"]) | {p["column"] for p in q["predicates"]}
    require(set(key_ids) <= ids, "unknown equality field ID")
    requested.update(c["name"] for c in columns if c["id"] in key_ids)
    require(requested == set(types), "projection, predicates and partition fields do not match inventory")
    for p in q["predicates"]:
        kind = types[p["column"]]
        if p["value"] is not None:
            scalar(kind, p["value"])
            require(kind != "boolean" or p["op"] == "eq", "boolean ordering is not portable")
    return types


def validate_row(r, types):
    array(r, len(types), len(types))
    for kind, x in zip(types, r):
        if x is not None:
            scalar(kind, x)


def key_fields(ids):
    ids = [integer(x, 1, 2**31-1) for x in array(ids, 1, MAX_COLUMNS)]
    require(len(set(ids)) == len(ids), "duplicate equality field ID")
    return ids


def validate_snapshot(doc):
    fields(doc, "format", "binding", "query", "inventory")
    require(doc["format"] in (SNAPSHOT, EQUALITY), "wrong snapshot format")
    q, inv, bind = doc["query"], doc["inventory"], doc["binding"]
    query_shape(q)
    fields(bind, "tableUuid", "snapshotId", "metadataSha256", "querySha256", "inventorySha256")
    require(type(bind["tableUuid"]) is str and str(UUID(bind["tableUuid"])) == bind["tableUuid"],
            "non-canonical Iceberg UUID")
    require(integer(bind["snapshotId"]) == q["snapshotId"] and bind["querySha256"] == digest(q),
            "query binding mismatch")
    require(bind["inventorySha256"] == digest(inv), "inventory binding mismatch")
    extension = ("equalityDeletes",) if doc["format"] == EQUALITY else ()
    fields(inv, "metadata", "manifestList", "sequence", "schemaId", "specId", "columns",
           "partitionBy", "manifests", "files", "deletes", "artifacts", *extension)
    eq = array(inv["equalityDeletes"], 1, MAX_FILES) if extension else []
    key_ids = set()
    for d in eq:
        fields(d, "path", "manifest", "seq", "partition", "specId", "equalityIds", "rows")
        key_ids.update(key_fields(d["equalityIds"]))
    types = validate_columns(inv["columns"], inv["partitionBy"], q, key_ids)
    by_id = {c["id"]: c for c in inv["columns"]}
    row_types = list(types.values())
    part_types = [types[name] for name in inv["partitionBy"]]
    indexes = [list(types).index(k) for k in inv["partitionBy"]]
    required = [i for i, c in enumerate(inv["columns"]) if c["required"]]
    seq = integer(inv["sequence"])
    integer(inv["schemaId"], 0, 2**31-1)
    integer(inv["specId"], 0, 2**31-1)
    artifacts = {}
    for a in array(inv["artifacts"], 2, 3*MAX_FILES + 2):
        fields(a, "path", "size", "sha256")
        name = relative(a["path"])
        require(type(a["sha256"]) is str and re.fullmatch("[0-9a-f]{64}", a["sha256"]), "invalid SHA-256")
        integer(a["size"], 1)
        require(name not in artifacts, "duplicate captured artifact")
        artifacts[name] = a["sha256"]
    require(artifacts.get(relative(inv["metadata"])) == bind["metadataSha256"] and
            relative(inv["manifestList"]) in artifacts, "missing or mismatched metadata binding")
    used = [inv["metadata"], inv["manifestList"]]
    manifests = array(inv["manifests"], 0, MAX_FILES)
    for m in manifests:
        fields(m, "path", "content", "seq", "live", "removed")
        used.append(relative(m["path"]))
        require(m["content"] in ("data", "deletes"), "unexpected manifest type")
        integer(m["seq"], 0, seq)
        integer(m["live"], 0, MAX_FILES)
        integer(m["removed"])
    live = Counter()
    nr = nd = equality_cells = 0
    manifest_specs = {}
    global_specs = set()
    for name in ("files", "deletes", *extension):
        data = name == "files"
        equality = name == "equalityDeletes"
        for f in array(inv[name], 0, MAX_FILES):
            if not equality:
                fields(f, "path", "manifest", "seq", "partition", "rows" if data else "targets")
            used.append(relative(f["path"]))
            m = integer(f["manifest"], 0, len(manifests)-1)
            require(manifests[m]["content"] == ("data" if data else "deletes"), "manifest type mismatch")
            integer(f["seq"], 0, manifests[m]["seq"])
            live[m] += 1
            spec = integer(f["specId"], 0, 2**31-1) if equality else inv["specId"]
            require(manifest_specs.setdefault(m, spec) == spec, "multiple specs in one manifest")
            if spec != inv["specId"]:
                global_specs.add(spec)
                require(part_types and f["partition"] == [] and len(global_specs) == 1,
                        "expected one additional global unpartitioned equality spec")
            else:
                validate_row(f["partition"], part_types)
                require(all(value is not None or not inv["columns"][j]["required"]
                            for j, value in zip(indexes, f["partition"])),
                        "null in required partition field")
            if data:
                rows = array(f["rows"], 0, MAX_PHYSICAL)
                nr += len(rows)
                for r in rows:
                    validate_row(r, row_types)
                    require(all(r[j] is not None for j in required), "null in required source field")
                    require([r[j] for j in indexes] == f["partition"], "row in wrong partition")
            elif equality:
                keys = [by_id[i] for i in f["equalityIds"]]
                rows = array(f["rows"], 0, MAX_DELETES)
                nd += len(rows)
                equality_cells += max(1, len(rows)) * len(keys)
                for key in rows:
                    validate_row(key, [field["type"] for field in keys])
                    require(all(x is not None or not c["required"] for x, c in zip(key, keys)),
                            "null in required equality field")
            else:
                targets = array(f["targets"], 0, MAX_DELETES)
                nd += len(targets)
                for target in targets:
                    i, pos = array(target, 2, 2)
                    integer(i, 0, len(inv["files"])-1)
                    integer(pos, 0, len(inv["files"][i]["rows"])-1)
        names = [f["path"] for f in inv[name]]
        require(names == sorted(names), "expected canonical file order")
    require(len(eq) + len(inv["deletes"]) <= MAX_FILES and nr <= MAX_PHYSICAL and
            nr * len(types) <= MAX_CELLS and nd <= MAX_DELETES,
            "snapshot exceeds file, row, cell or delete budget")
    require(nr * equality_cells <= MAX_EQUALITY_WORK, "equality comparison budget exceeded")
    require(all(live[i] == m["live"] for i, m in enumerate(manifests)),
            "manifest inventory is incomplete")
    require(len(used) == len(set(used)) and set(used) == set(artifacts),
            "snapshot artifacts do not match listed paths")
    return types


def validate_result(result, doc, types):
    fields(result, "format", "binding", "engine", "version", "columns", "rows")
    require(result["format"] == RESULT, "wrong result format")
    require(canonical(result["binding"]) == canonical(doc["binding"]), "engine binding mismatch")
    require(result["columns"] == doc["query"]["columns"], "engine projection mismatch")
    for k in ("engine", "version"):
        require(type(result[k]) is str and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.+ /:()-]{0,127}", result[k]),
                "expected a bounded engine name or version")
    projected = [types[k] for k in result["columns"]]
    rows = array(result["rows"], 0, MAX_ROWS)
    require(len(rows) * len(projected) <= MAX_CELLS * 2, "engine cell budget exceeded")
    for r in rows:
        validate_row(r, projected)
