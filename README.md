# Lean Iceberg

Check whether an Apache Iceberg v2 reader drops live rows or brings back deleted rows.

[中文](README.zh-CN.md) · [Lean proof](Iceberg.lean) · [Replay a pair](#replay-a-pair) · [Capture a table](#capture-a-table) · [LeanFactory](https://github.com/shencebebetterme/LeanFactory)

## Accept an upgrade on ordinary tables

The [external table guide](UPGRADE.md) covers explicit snapshots, PyIceberg,
DuckDB and third-party results. Use business columns directly, including nulls,
identity partitions, position and equality deletes, and projections. No audit columns are
required. In the [retail recording](upgrades/retail), a historical reader
returns 80 rows instead of 78. Both extra orders match legitimate duplicates.
The [Lean proof](Iceberg/Upgrade.lean) checks each tuple's multiplicity and
proves the faulty result equals the query with all deletes omitted.

```sh
lake build
s=upgrades/retail
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/duckdb.json"
# The historical candidate is rejected with exit 1.
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/candidate.json"
```

The [equality-delete case](EQUALITY.md) checks a nullable composite key,
a rewritten data file and overlapping position deletes. DuckDB 2.0.0 and Spark
3.5.8 with Iceberg 1.10.2 return 18 rows. DuckDB 1.5.2 returns 12 and loses
both copies of an east order. The [Lean proof](Iceberg/Equality.lean)
verifies why both source offsets must survive.

Live tests also commit 6,005 generated line items through PyIceberg's SQL
catalog and exercise the 65,536-row physical input boundary. For exact physical
row identity and ordered pages, the instrumented profile follows below.

## Diagnose ordered pages with audit columns

> **Both pages contain 8, 8. Pushing the same filter into PyIceberg 0.10.0 brings back position 2 and displaces position 4.**

The query selects `amount >= 7 AND file_id >= 1` from one snapshot. Sort by
`(file_id, ordinal)` and take two. In the table below every position is a
zero-based offset in `data/part-1.parquet`. The files are local fixtures.
Both PyIceberg releases ran unmodified. No returned row was edited.

| Recording | PyIceberg | Where the file predicate ran | Matching positions | First two | Exit |
|---|---|---|---|---|---|
| [Control](examples/good.json) | 0.10.0 | Arrow after scan | 3, 4, 6 | 3, 4 | 0 |
| [Failure](examples/bad.json) | 0.10.0 | Iceberg scan | **2**, 3, 4, 6 | **2**, 3 | 1 |
| [Other release](examples/alternate.json) | 0.12.0 | Iceberg scan | 3, 4, 6 | 3, 4 | 0 |
| [Later delete](examples/baseline.json) | 0.10.0 | Iceberg scan | 3, 4, 6 | 3, 4 | 0 |

The first three scans use snapshot 202. The fourth commits the delete one
step later, in snapshot 303 on a second table. DuckDB 2.0.0's Iceberg
extension and an independent full read of both Parquet files returned
positions 3, 4, 6 in every case.

## Replay a pair

Use [Lean 4.35.0](lean-toolchain), Lake and Python 3.10+ from the repository
root. Offline replay needs only the saved JSON and the standard libraries.

```sh
lake build
python3 -S scripts/verify.py examples/good.json
python3 -S scripts/compare.py examples/good.json examples/alternate.json

# Both commands below should exit 1.
python3 -S scripts/verify.py examples/bad.json
python3 -S scripts/compare.py examples/good.json examples/bad.json
```

The failure gives `resurrected = [[1, 2, 8]]`, meaning file 1, position 2,
amount 8. The failed checks are `fullScan` and `page`. The execution matches
the observed plan. The plan omits the delete.

The [comparison command](scripts/compare.py) checks the two certificates,
requires the same normalized files, snapshot and logical query, then proves
whether their output bags, ordered pages and projected amounts agree. Pass
`--write NEW.lean` to retain the joint proof. An invalid reference is a usage
error. To save and verify a single negative certificate, use a new path.

```sh
out=$(mktemp -d)
status=0
python3 -S scripts/verify.py examples/bad.json --write "$out/Leak.lean" || status=$?
test "$status" -eq 1
status=0
python3 -S scripts/verify.py examples/bad.json --verify "$out/Leak.lean" || status=$?
test "$status" -eq 1
```

Exit 0 accepts. Exit 1 records a kernel-checked violation. Exit 2 reports a
usage, format, certificate or tool error. `verified: true` means that the
kernel checked the reported verdict, including a rejection. The
[verifier](scripts/verify.py) binds the full original JSON bytes by SHA-256,
regenerates the proof, compares every byte during verification and passes
only regenerated code to `lean --trust=0`.

## Why the plan changes the answer

One delete file covers two physical positions in two different data files.

| File | Data sequence | Amounts before filtering | Deleted position |
|---|---|---|---|
| 0 | 1 | 0, 42, null, 7, 51 | 1 |
| 1 | 2 | 3, null, **8**, 8, 8, 6, 8 | 2 |

The delete has data sequence 2. [Iceberg's scope rule](https://github.com/apache/iceberg/blob/main/format/spec.md#scan-planning)
includes equal sequence numbers for position deletes. Each key uses the
[full file URI and original offset](https://github.com/apache/iceberg/blob/main/format/spec.md#position-delete-files).
The null at offset 1 still counts.

In PyIceberg 0.10.0, the [lookup uses `bisect_right`](https://github.com/apache/iceberg-python/blob/pyiceberg-0.10.0/pyiceberg/table/__init__.py#L1807-L1827)
on [entries ordered by sequence](https://github.com/apache/iceberg-python/blob/pyiceberg-0.10.0/pyiceberg/table/__init__.py#L1935).
The delete is attached to file 0's task only. The [Arrow reader pools deletes](https://github.com/apache/iceberg-python/blob/pyiceberg-0.10.0/pyiceberg/io/pyarrow.py#L1572-L1592)
across tasks. In the control, opening that one delete file supplies **both**
positions. The diagnostic `handoffs = [[1, 2, [0]]]` identifies task 0 as the
source of position 2's mask for file 1.

Pushing `file_id >= 1` into the reader removes file 0's task. The shared
mask is now empty, shown by `handoffs = [[1, 2, []]]`. With the later
delete the lookup includes it. PyIceberg 0.12.0 uses
[an inclusive boundary](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/table/delete_file_index.py#L50-L55)
and attaches the file directly in this example.

## Capture a table

Live reproduction was tested on Linux x86-64 with CPython 3.13. Install the
[current](requirements.txt) and [historical](requirements-legacy.txt) readers separately.
PyIceberg 0.10.0 may build from source on this Python version. The capture
loads the packaged DuckDB extensions with signature checking enabled and
automatic installation disabled. It checks the extension revisions.

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
python3.13 -m venv .venv/legacy
.venv/legacy/bin/python -m pip install -r requirements-legacy.txt

out=$(mktemp -d)
.venv/bin/python scripts/capture.py "$out/fresh"
diff -r examples "$out/fresh"
```

To try a different predicate, retain the local table, then run the same
query with the file predicate after and inside the scan. The [fixture
writer](scripts/fixture.py) also accepts `--defer` for the later delete.

```sh
out=$(mktemp -d)
meta=$(.venv/bin/python scripts/fixture.py "$out/table")
.venv/bin/python scripts/capture.py "$out/post" --metadata "$meta" \
  --reader .venv/legacy/bin/python --minimum 8 --from-file 1 --limit 2 --post-filter
.venv/bin/python scripts/capture.py "$out/pushed" --metadata "$meta" \
  --reader .venv/legacy/bin/python --minimum 8 --from-file 1 --limit 2
# Expected exit 1
python3 -S scripts/compare.py "$out/post/scan.json" "$out/pushed/scan.json"
```

For an instrumented pagination test table, supply a metadata file under
`<table>/metadata/`. Use unpartitioned v2, schema and spec ID 0,
one schema with required int64 `file_id` (field 1), required int64
`ordinal` (field 2) and nullable int64 `amount` (field 3).
These are instrumented columns. The [independent inventory](scripts/inventory.py)
checks them against lexicographic URI rank and physical offset before
filtering. It reads the current snapshot's manifest list and live entries
using fastavro, resolves inherited data sequence numbers, and reads whole
Parquet files with their field IDs. Delete files contain just `file_path`
and `pos`, sorted and referring to live files. All paths must be canonical
local file URIs in this table. Input [bounds](scripts/model.py) include up
to eight data and eight delete files, 64 physical rows total, 64 delete
entries total, one task per scheduled file and a page limit of 0 through 64.

The [reader probe](scripts/reader.py) records the return values of
`plan_files` and `_read_all_delete_files` during the same `to_arrow()` call.
It repeats the scan without profiling and compares bags. The page uses an
Arrow sort and slice. A [separate DuckDB connection](scripts/capture.py)
queries the same explicit snapshot twice, for the full selection and the
ordered SQL limit. Relative paths replace the temporary directory prefix
after full URI resolution. The snapshot inventory must also agree before
and after execution. A capture writes observations even when a check fails.
Use `verify.py` for the release verdict.

## What the proof establishes

[Iceberg.lean](Iceberg.lean) numbers physical rows before dropping nulls.
The reference applies the sequence rule directly to all file positions.
A second calculation reconstructs the task output with the observed shared
mask. `sound` and `complete` relate the row-by-row check to `Valid`,
which compares unordered scans with multiplicity and ordered pages exactly.

- `Valid.identify` characterizes membership by source cell, both predicates
  and absence of an applicable delete. `Valid.unique_keys` rules out duplicates.
- `Valid.needs_provider` requires another task to supply a masked position
  when its own scheduled file has no delete attachments. The failure proof
  refutes validity both by that missing task and by the returned deleted row.
- `Valid.compare` proves that valid reads of the same logical inputs have
  identical result bags and ordered pages under either predicate placement.

The kernel operates on a finite typed trace. File bytes, path resolution,
reader versions, snapshot ID, completeness of the inventory and accuracy
of the probes remain external. The pagination proof covers one unpartitioned snapshot
and this query family. It excludes equality deletes, partition or schema
evolution, deletion vectors and concurrent commits.

Run `./scripts/check.sh` for the axiom audit, Lean replay and offline tests.
`./scripts/check.sh --live` adds a byte-for-byte recapture, a custom table
and five further scans, including a zero-length page that hides a scan error.
