# Accept an Iceberg reader upgrade

[中文](UPGRADE.zh-CN.md) · [Project](README.md) · [Snapshot checker](Iceberg/Upgrade.lean) · [Position scan](Iceberg/Positions.lean) · [Equality deletes](EQUALITY.md)

Given a frozen local Iceberg v2 snapshot, a projection and predicates, check that **each engine returned exactly the surviving rows, including their multiplicities**. No synthetic ID, ordinal or audit column is required. Results may arrive in different orders. This is useful when changing a reader version, toggling a scan optimization or testing an independent SQL engine.

The release decision applies to the supplied snapshot, query and observations. The adapter reads physical Parquet files, so it also works when a production table has deliberately duplicated rows and no unique business key. See [limits](#supported-envelope) before collecting a table.

## Replay the recorded upgrade without installing any engines

Use the [pinned Lean toolchain](lean-toolchain), Lake and Python 3.10+ in the repository root.

```sh
lake build
s=upgrades/retail
proofs=$(mktemp -d)
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/duckdb.json" \
  --write "$proofs/accepted.lean"
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/duckdb.json" \
  --verify "$proofs/accepted.lean"

# The historical candidate is rejected with exit 1. Its proof can still be saved.
rc=0
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/candidate.json" \
  --write "$proofs/rejected.lean" || rc=$?
test "$rc" -eq 1
```

The [retail snapshot](upgrades/retail/snapshot.json) contains three Parquet data files, 384 physical rows and one position-delete file. The table is partitioned by region. Snapshot 202 was read explicitly even though the table had advanced to 303. Quantity, product and delivery status can be null. The [query](upgrades/query.json) excludes the east partition, filters out one west file, and projects away the store and partition keys.

| Reader | Rows | Copies of `["tea", 5, true]` | Verdict |
|---|---:|---:|---|
| Independent physical scan | 78 | 30 | Reference |
| PyIceberg 0.12.0 | 78 | 30 | Pass |
| DuckDB 2.0.0 Iceberg extension | 78 | 30 | Pass |
| PyIceberg 0.10.0 | 80 | 32 | Reject |

The historical reader returns exactly the projected bag obtained with the deletes removed. Its two extra copies have the same values as legitimate sales. The proof identifies two matching suppressed positions in file 2 at offsets 2 and 34, in different row groups. Look up file 2 in `inventory.files[2].path`. Projection discards row identity, so those positions are possible explanations of the excess. No claim is made about the provenance of one particular identical output copy.

The [fixture writer](scripts/upgrade_fixture.py) uses ordinary business columns. The mixed delete file also targets an older file. Offset 2 has an identical survivor at offset 3. The sequence of the other two deletes equals that of their data file. The [Iceberg scan planning rule](https://iceberg.apache.org/spec/#scan-planning) includes that equality. This is an observed historical failure with unmodified readers and a constructed table.

For mixed equality and position deletes, see the [equality-delete guide](EQUALITY.md). Use `--duckdb-only` for a DuckDB measurement or `--duckdb-reader` with the pinned historical environment for a release comparison. The default workflow blocks on an unavailable PyIceberg reader.

## Run on a local table

The live adapter was exercised on Linux x86-64 with CPython 3.13. It uses packaged, signature-checked DuckDB extensions with automatic installation disabled. The historical interpreter is needed only to reproduce the old reader.

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
python3.13 -m venv .venv/legacy
.venv/legacy/bin/python -m pip install -r requirements-legacy.txt

work=$(mktemp -d)
meta=$(.venv/bin/python scripts/upgrade_fixture.py "$work/orders")
query="$work/orders/query.json"
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --out "$work/healthy" --certify

# With --reader, another installed PyIceberg release executes in its own process.
rc=0
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --reader .venv/legacy/bin/python --out "$work/upgrade" --certify || rc=$?
test "$rc" -eq 1
```

For customer data, set `meta` to an immutable `<table>/metadata/*.metadata.json` file and point `query` to a new JSON file. Pass the real snapshot ID from that metadata. Keep the original local paths and preserve the exact URI strings referenced by the table. Mount an isolated read-only test copy if required. The adapter never writes to the source table. Choose an empty **separate** output directory for each run. Captures contain customer values, file names and query parameters. Treat them and generated proofs like the source data.

The fixture uses this query.

```json
{
  "snapshotId": 202,
  "columns": ["sku", "quantity", "shipped"],
  "predicates": [
    {"column":"region", "op":"eq", "value":"west"},
    {"column":"store_id", "op":"ge", "value":20},
    {"column":"quantity", "op":"ge", "value":2},
    {"column":"shipped", "op":"notNull", "value":null}
  ]
}
```

`predicates` is a conjunction. Use `[]` for an unfiltered scan. Each term supports `eq`, `lt`, `le`, `gt`, `ge`, `isNull` or `notNull`. The last two require JSON null. Ordinary comparisons reject null. Booleans permit equality and null tests. Use JSON integers for int and long, JSON booleans, unmodified UTF-8 strings, ISO `YYYY-MM-DD` dates and exact decimal strings with the specified scale, such as `"0.05"`. Do not round large integers through a JavaScript number or serialize decimals as floats.

With `--certify`, the default reader pair writes `snapshot.json`, `pyiceberg.json`, `duckdb.json`, optional `candidate.json`, `acceptance.lean` and `verdict.json`. Only exit **0** with `verified: true` and `accepted: true` clears every supplied observation. Exit **1** records a kernel-verified mismatch. Exit **2** means incomplete measurement, unsupported input, changed bytes, a mismatched certificate or tool failure. Keep the release blocked on 1 or 2. Without `--certify`, exit 0 only records successful capture. No failed or absent engine should be represented by an empty result.

## Bring another engine

Capture the same table and query first. `--freeze-only` runs just the independent physical reader. Without a reader selection flag the command requires both built-in engines.

```sh
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --freeze-only --out "$work/frozen"
# After executing the external queries, re-read and check every captured artifact.
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --recheck "$work/frozen/snapshot.json"
```

The [protocol](scripts/upgrade_format.py) uses JSON. Each engine must execute the explicit snapshot and the exact projection and predicates. Its adapter must check the table UUID, snapshot ID, metadata bytes and query against the frozen binding. Preserve all output rows, including repeated values, in projection order. A result has exactly the following fields, illustrated by [the measured DuckDB output](upgrades/retail/duckdb.json).

| Field | Value |
|---|---|
| `format` | `"iceberg-result-v1"` |
| `binding` | The complete checked binding from `snapshot.json` |
| `engine`, `version` | Nonempty labels for the measured engine and build |
| `columns` | Ordered query projection, without aliases |
| `rows` | Array of arrays with exactly one scalar per selected column, including JSON nulls |

The binding contains `tableUuid`, `snapshotId`, `metadataSha256`, `querySha256` and `inventorySha256`. Hash the original metadata bytes as stored. For the query object and the snapshot's `inventory` object, hash the bytes returned by this function with SHA-256 and use lowercase hex.

```python
def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")
```

For a practical adapter pattern, see [the PyIceberg subprocess](scripts/upgrade_reader.py) and [DuckDB parameter binding](scripts/duckdb_reader.py). The offline CLI accepts one to eight result paths. The following commands compare the engine reports `before.json` and `after.json`.

```sh
python3 -S scripts/accept.py "$work/frozen/snapshot.json" before.json after.json \
  --write "$work/engines.lean"
python3 -S scripts/accept.py "$work/frozen/snapshot.json" before.json after.json \
  --verify "$work/engines.lean"
```

The proof binds each original input byte sequence, in order. The verifier regenerates the full Lean source and checks a supplied certificate byte for byte. It never executes a supplied proof. An external adapter can misreport data or copy a label. Binding detects a stale or different capture and provides no authentication of a remote engine. Keep raw query logs and record the actual build and settings.

## Independent source and theorem boundary

1. [freeze.py](scripts/freeze.py) reads JSON metadata, the exact snapshot's Avro manifest list and every live Avro entry through fastavro. It checks counts and inherited data sequence numbers and skips entries marked removed. It reads **every row group** of the necessary columns by Parquet field ID and name without predicates or partition pruning. It checks identity partition values against physical rows. [Position deletes](https://iceberg.apache.org/spec/#position-delete-files) resolve through exact full path equality before emitting relative names.
2. The inventory includes selected field IDs, types, requiredness, partition specification, ordered file rows, delete targets and fingerprints of metadata, manifest list, manifests, data and delete files. Fingerprints are checked after freezing and after engine execution. The one-step CLI checks again after kernel replay. A fresh table usually has different URIs, Avro markers and hashes. Live tests compare the actual rows, masks and verdicts across captures. Never combine archives just because the rows look similar.
3. [accept.py](scripts/accept.py) computes a reference with a set of eligible file/position keys and a Python multiset. It encodes **all** measured rows and the full physical inputs separately in the Lean certificate. Int and long remain exact, decimal uses the unscaled integer, date uses the day ordinal and booleans use 0 or 1. Strings use an order-preserving dictionary over the union of the query, inventory and observations. Null is a separate value. The parser validates all types and bounds before encoding.
4. [Iceberg.Upgrade](Iceberg/Upgrade.lean) recomputes the query in the kernel. `unpack_block` proves bounded digit blocks round-trip. `Positions.walk_eq` proves that advancing a cursor through sorted delete positions gives the same rows as membership testing every offset. Unsorted inputs use the reference path. `sound` and `complete` relate checking to exact list permutation. `Valid.identify` recovers a contributing source position, and `Valid.frequency` counts **all** contributions, so duplicate values cannot hide a missing copy.
5. For two passing observations, `Replay.agree1` applies `Valid.compare` to prove bag equality. On rejection, `Replay.counts1` exhibits a concrete tuple with different counts and up to eight suppressed positions. `conservation` proves the unmasked count splits into the surviving count and the number of masked physical positions, even with repeated tombstones. When the entire result equals the unmasked scan, `withoutDeletes1` and `omittedRefutes1` supply a second rejection proof. Suffixes are zero-based engine indices.

The Lean kernel checks the typed, finite computation. JSON and Parquet decoding, URI and field resolution, dictionary construction, inventory completeness, external observation accuracy and source stability between reads remain trusted. An accepted bag does not establish a unique origin for duplicate rows, a physical read plan, page order or performance.

## Supported envelope

- Local, trusted, immutable Iceberg v2 metadata, v2 manifests and Parquet data. Ordinary absolute paths, `file:/` and `file:///` paths under the table root are supported. Remote or percent-encoded paths, symlinks and custom file-IO implementations fail closed. Rewriting only metadata paths can break delete identity.
- One fixed unpartitioned or identity partition spec for data and position deletes. [Equality deletes](EQUALITY.md) can also use an additional global unpartitioned spec. All position targets must exactly reference live files and valid offsets. Unsupported inputs include deletion vectors, encrypted files, dangling targets, missing field IDs, general partition evolution and changes to selected fields. Unselected fields may have types outside the projection envelope.
- Top-level, case-unambiguous ASCII identifiers. Supported fields are Iceberg int, long, boolean, string, date and fixed-scale decimal up to precision 38. No floating point, nested projection, timestamps, arbitrary SQL, collation overrides, joins, aggregation, ordering or LIMIT. Use the [instrumented profile](README.md#capture-a-table) for ordered pages and physical identity.
- Bounded per replay. At most 65,536 physical rows, 262,144 physical cells, 8,192 position and equality records combined, 512 manifests with up to 2,048 entries each, 512 live data files, 512 live delete files, 16 distinct fields including partition, equality and predicate dependencies, and 16 predicates. Equality comparisons have an additional [work bound](EQUALITY.md#protocol-and-proof-boundary). A reader may return up to 131,072 rows and 524,288 cells. The adapter limits each file to 64 MiB of JSON and the combined inputs to 128 MiB. Kernel timeout is 900 seconds. Resource failures block acceptance.

## Larger live cases

```sh
meta=$(.venv/bin/python scripts/lineitem.py "$work/bench")
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$work/bench/query.json" \
  --out "$work/bench-result" --certify
./scripts/check.sh --live
```

[The line-item generator](scripts/lineitem.py) runs DuckDB's packaged dbgen at scale factor 0.001, then appends two batches through PyIceberg's SQL catalog. A date and exact-decimal filter over 6,005 rows gives 882 results with 322 distinct projected tuples. This is generated integration data. The live suite also exercises 65,536 rows with 256 selected duplicates, rejects a 65,537th physical row, and checks both historical and current snapshots. The default `./scripts/check.sh` requires no engine downloads or database.
