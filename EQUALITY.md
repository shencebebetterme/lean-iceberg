# Check an Iceberg v2 table with equality deletes

[中文](EQUALITY.zh-CN.md) · [Table and query requirements](UPGRADE.md) · [Lean definitions and proofs](Iceberg/Equality.lean) · [Captured inputs](upgrades/equality)

A reader upgrade can silently drop legitimate orders when two partitions share a business key. This example runs the **same frozen query** on three unmodified readers. The source is a generated local Iceberg table with real Avro manifests, Parquet files and three commits. The reference reads every physical row and every live delete file without asking a query engine to plan the scan.

| Reader on snapshot 303 | Rows | Copies of `["east",100]` | Decision |
|---|---:|---:|---|
| Independent physical scan | 18 | 2 | Reference |
| [DuckDB 2.0.0, extension 4c0c0874c4](upgrades/equality/duckdb.json) | 18 | 2 | Accept |
| [Spark 3.5.8, Iceberg 1.10.2 in row mode](upgrades/equality/spark.json) | 18 | 2 | Accept |
| [DuckDB 1.5.2, extension 11fea8ed](upgrades/equality/candidate.json) | 12 | 0 | Reject |
| PyIceberg 0.12.0 | Unavailable | Unavailable | Block |

The older DuckDB build returned a complete but different result. The counterexample identifies file 1, offsets 0 and 1, in `data/b-east.parquet`. Both rows match the query and neither delete rule removes them. The evidence concerns these reader builds on this table. It does not identify the internal cause of the discrepancy.

## Replay without a database

From the repository root, use Lake, the [pinned Lean toolchain](lean-toolchain) and Python 3.10+.

```sh
lake build
s=upgrades/equality
out=$(mktemp -d)
python3 -S scripts/accept.py "$s/snapshot.json" "$s/duckdb.json" "$s/spark.json" \
  --write "$out/pass.lean"
rc=0
python3 -S scripts/accept.py "$s/snapshot.json" "$s/duckdb.json" "$s/candidate.json" \
  --write "$out/failure.lean" || rc=$?
test "$rc" -eq 1
rc=0
python3 -S scripts/accept.py "$s/snapshot.json" "$s/duckdb.json" "$s/candidate.json" \
  --verify "$out/failure.lean" || rc=$?
test "$rc" -eq 1
```

Both the accepting and rejecting certificates run through the Lean kernel. The verification command checks the supplied certificate against a regeneration from the original input bytes. Reordering the inputs invalidates the certificate.

## Test a real table

Install the [live reader environments](UPGRADE.md#run-on-a-local-table). The historical environment now includes DuckDB 1.5.2 and its extensions. To try the example, generate a fresh table. For an existing table, set `meta` and `query` to its immutable local metadata and query paths and choose a separate output directory.

```sh
work=$(mktemp -d)
meta=$(.venv/bin/python scripts/equality_fixture.py "$work/ledger")
query="$work/ledger/query.json"
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --duckdb-only --out "$work/current" --certify

# Compare the two pinned DuckDB environments. The example fails with exit 1.
rc=0
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --duckdb-reader .venv/legacy/bin/python --out "$work/versions" --certify || rc=$?
test "$rc" -eq 1

# The default also requires PyIceberg. Its unsupported reader blocks this run.
rc=0
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --out "$work/unavailable" --certify || rc=$?
test "$rc" -eq 2
```

The last command emits `status="unavailable"`, `verified=false` and `reason="equality-deletes-unsupported"`. It publishes no fabricated rows or passing verdict. Use `--duckdb-only` only when DuckDB is the requested reader. If PyIceberg itself is being evaluated, the upgrade remains blocked. For other engines, [export the frozen inventory and bind the actual result](UPGRADE.md#bring-another-engine). Only exit 0 **with certification** and both `verified` and `accepted` true authorizes acceptance for the submitted observations.

The ledger's entire query is below. Neither equality column is in the projection.

```json
{"snapshotId":303,"columns":["region","net"],"predicates":[{"column":"net","op":"gt","value":0}]}
```

To repeat the Spark measurement, install the [LeanFactory Spark adapter](https://github.com/shencebebetterme/LeanFactory/tree/main/integrations/iceberg) in a sibling checkout. Run the following after the DuckDB-only capture. Use absolute paths when changing directories. Point `TMPDIR` at a local filesystem. Our NFS scratch directory produced a busy-file error while Spark was cleaning up its connector JAR.

```sh
(
  cd ../LeanFactory
  integrations/iceberg/.venv/bin/python -B -m integrations.iceberg.spark_export \
    --runtime 1.10.2 --mode row --metadata "$meta" \
    --snapshot "$work/current/snapshot.json" --out "$work/spark.json"
)
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --recheck "$work/current/snapshot.json"
python3 -S scripts/accept.py "$work/current/snapshot.json" \
  "$work/current/duckdb.json" "$work/spark.json" --write "$work/cross.lean"
```

The recorded Spark result is also available in the offline example. A fresh table changes paths and Avro bytes. Recollect all observations against that new binding. Never attach results from another capture, even if the projected rows happen to match.

## What the example exercises

The [fixture writer](scripts/equality_fixture.py) records 27 live physical rows, two equality-delete files and one position-delete file. Its first delete manifest mixes both kinds. A second file uses a single equality column. The [Iceberg scan rules](https://iceberg.apache.org/spec/#scan-planning) determine scope. The [equality-delete rules](https://iceberg.apache.org/spec/#equality-delete-files) define key comparison.

- **Strict age.** Equality deletes at data sequence 2 remove matching older data. Rows written at sequence 2 or 3 survive. A position delete at sequence 2 still removes a row at sequence 2. A rewritten file committed at 3 retains data sequence 1, so its matching row is removed.
- **Partition.** A local key applies only to the same spec and partition values. The west key leaves two east orders intact. An unpartitioned equality spec applies globally. A partition containing a null value is still a partition.
- **Field ID and null.** IDs `[4,3]` mean `[coupon,store]`. The Parquet order differs, and the extra payload `net` plays no role. The key `[null,1]` matches only store 1 with a null coupon. Store 2 with a null coupon and store 1 with a non-null coupon survive. Repeated matches and overlapping position deletes remove each physical row once.
- **Projection.** The captured columns have IDs `[1,3,4,5]`. Hidden key fields are read before applying the query. Every output copy counts even when rows are identical.

Use `--scope global` on the fixture writer to add an unpartitioned spec for the single-column delete. The query then yields 17 rows. Use `--scope unpartitioned` for a fully unpartitioned table with 14 results. With `--dense`, 65,509 additional west orders match one composite key. The default partitioned query still yields 18 rows from 65,536 physical rows. The live suite regenerates these cases and checks fresh DuckDB runs.

## Protocol and proof boundary

Only snapshots with live equality files use `iceberg-snapshot-v2`. Position-only snapshots retain `iceberg-snapshot-v1`. Results still use `iceberg-result-v1`. The new inventory adds `equalityDeletes`. Each file provides its relative path, manifest index, data sequence, spec ID, ordered partition values, ordered `equalityIds` and key `rows` in that ID order. Its contents and all hidden dependencies participate in the inventory binding. Treat these fields and certificates as customer data.

[The decoder](scripts/freeze.py) discovers all live key IDs before reading any data files, including keys listed after the data manifests. It verifies field 135 is a list of int with element ID 136, as specified for [manifest entries](https://iceberg.apache.org/spec/#manifests). The fixture overrides PyIceberg 0.12.0's default long element type when writing manifests. The Spark row reader rejected a long-typed key list in a local interoperability check. Reader code is unmodified.

The Python reference uses sets of typed key tuples. Independently, [Lean](Iceberg/Equality.lean) looks up IDs in each row. `keyTest_iff` equates the executable test with agreement on every key component. Missing fields stay distinct from present nulls. `Mixed.masked_iff` proves exactly the union of the two delete rules. `Mixed.scan_eq` verifies direct execution without materializing intermediate masks. `Mixed.criterion` equates acceptance with the exact number of surviving physical offsets for every projected row. The generated `Replay.layout` checks unique IDs and row dimensions. `survivingSound1` and `suppressedSound1` justify up to eight offsets of each kind for a mismatch at reader index 1. Projected duplicates cannot be assigned unique identities.

All [general limits and trust assumptions](UPGRADE.md#supported-envelope) apply. Data and position files share one fixed identity or unpartitioned spec. At most one additional unpartitioned spec can serve global equality deletes. This profile rejects dropped, newly absent, renamed or retyped selected fields, nested keys, floats, defaults for missing columns, general partition evolution and non-Parquet files. Equality and position records together are limited to 8,192. For each equality file multiply its key width by its record count, using one for an empty file. The sum times the physical row count may not exceed 1,048,576. Unsupported inputs and resource exhaustion block acceptance. Lean checks the frozen typed data. The manifest decoder, field mapping, source stability and actual engine observations remain trusted.
