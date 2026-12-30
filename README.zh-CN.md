# Lean Iceberg · 位置删除与等值删除验证

核验 Apache Iceberg v2 的过滤结果，定位正常行丢失和已删除行重新出现的问题。

[English](README.md) · [Lean 证明](Iceberg.lean) · [离线复验](#离线复验) · [重新采集](#重新采集) · [LeanFactory](https://github.com/shencebebetterme/LeanFactory)

## 普通表的引擎升级验收

[外部表接入手册](UPGRADE.zh-CN.md)介绍如何在固定快照上比较 PyIceberg、DuckDB 和第三方引擎。
直接使用业务列，支持 identity 分区、位置删除、等值删除、空值、谓词和投影。无需增加人工行号。
[零售记录](upgrades/retail)中，旧版引擎返回 80 行，正确结果为 78 行，两条额外的订单与正常订单完全相同。
[Lean 证明](Iceberg/Upgrade.lean)核对每种元组的出现次数，还能证明此处的故障结果等同于完全忽略删除文件后的查询结果。

```sh
lake build
s=upgrades/retail
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/duckdb.json"
# 历史版本应被拒绝，退出码 1
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/candidate.json"
```

[等值删除案例](EQUALITY.zh-CN.md)覆盖可空复合键、文件重写和位置删除重叠。DuckDB 2.0.0 与使用 Iceberg 1.10.2 的 Spark 3.5.8 都返回 18 行，DuckDB 1.5.2 只返回 12 行，其中一笔东部订单的两个副本都丢失了。[Lean 证明](Iceberg/Equality.lean)核验了两处物理来源均应保留。

实时测试还通过真实 PyIceberg 目录提交 6,005 行订单明细，并覆盖 65,536 行的物理输入边界。
需要精确核对物理行身份及有序分页时，可使用下方带审计列的原有模式。

## 带审计列的分页和删除定位

> **两页金额都是 8、8。将同一个条件下推到 PyIceberg 0.10.0 后，已删除的第 2 行重新出现，第 4 行被挤出首页。**

在同一快照上选出 `amount >= 7 AND file_id >= 1` 的记录，按 `(file_id, ordinal)` 升序取前两行。下表行号均从 `data/part-1.parquet` 的第 0 行开始计数。测试表在本地构造。两版 PyIceberg 都直接运行原始发行包，采集时保留实际返回结果。

| 记录 | PyIceberg | 文件条件的执行位置 | 命中行号 | 前两行 | 退出码 |
|---|---|---|---|---|---|
| [对照](examples/good.json) | 0.10.0 | 扫描后交给 Arrow | 3、4、6 | 3、4 | 0 |
| [反例](examples/bad.json) | 0.10.0 | 下推到 Iceberg | **2**、3、4、6 | **2**、3 | 1 |
| [另一版本](examples/alternate.json) | 0.12.0 | 下推到 Iceberg | 3、4、6 | 3、4 | 0 |
| [延后删除](examples/baseline.json) | 0.10.0 | 下推到 Iceberg | 3、4、6 | 3、4 | 0 |

前三次读取同一份快照 202。第四次使用另一张表的快照 303，将删除推迟到下一次提交。DuckDB 2.0.0 的 Iceberg 扩展和两份 Parquet 文件的独立全量复算，在四次实验中都给出行号 3、4、6。

## 离线复验

在仓库根目录使用 [Lean 4.35.0](lean-toolchain)、Lake 和 Python 3.10 以上版本。离线复验只需要仓库记录和标准库。

```sh
lake build
python3 -S scripts/verify.py examples/good.json
python3 -S scripts/compare.py examples/good.json examples/alternate.json

# 以下两条命令的预期退出码均为 1
python3 -S scripts/verify.py examples/bad.json
python3 -S scripts/compare.py examples/good.json examples/bad.json
```

查看反例中的 `resurrected = [[1, 2, 8]]`，即文件 1、物理位置 2、金额 8。失败项是 `fullScan` 和 `page`。实际输出符合记录中的计划，但计划漏用了删除记录。

[对照命令](scripts/compare.py)先复验两份证书，核对快照、归一化文件和逻辑查询是否相同，再证明两侧的行多重集、有序页面和金额序列是否相同。加上 `--write NEW.lean` 可保存联合证明。第一份记录必须通过核验。也可单独签发和核验一份反例证书。

```sh
out=$(mktemp -d)
status=0
python3 -S scripts/verify.py examples/bad.json --write "$out/Leak.lean" || status=$?
test "$status" -eq 1
status=0
python3 -S scripts/verify.py examples/bad.json --verify "$out/Leak.lean" || status=$?
test "$status" -eq 1
```

退出码 0 表示接受，1 表示内核已核实一项违例，2 表示用法、格式、证书或工具异常。`verified: true` 表示内核完成了判定复验，包括对反例的复验。[验证器](scripts/verify.py)用原始 JSON 的 SHA-256 摘要绑定输入，重新生成证书并逐字节比对，交给 `lean --trust=0` 的始终是本地重新生成的源码。

## 文件 0 的任务为什么会影响文件 1

同一个删除文件记录了两个物理位置。

| 文件 | 数据序列号 | 过滤前的金额 | 已删除的行号 |
|---|---|---|---|
| 0 | 1 | 0、42、null、7、51 | 1 |
| 1 | 2 | 3、null、**8**、8、8、6、8 | 2 |

删除文件的数据序列号为 2。按 [Iceberg 的扫描规则](https://github.com/apache/iceberg/blob/main/format/spec.md#scan-planning)，位置删除在数据序列号相等时仍然生效。[删除键](https://github.com/apache/iceberg/blob/main/format/spec.md#position-delete-files)由完整文件 URI 和原始行号组成。第 1 行的金额为空，它仍然占一个位置。

PyIceberg 0.10.0 [按序列号排列删除文件](https://github.com/apache/iceberg-python/blob/pyiceberg-0.10.0/pyiceberg/table/__init__.py#L1935)，再用 [`bisect_right` 查找](https://github.com/apache/iceberg-python/blob/pyiceberg-0.10.0/pyiceberg/table/__init__.py#L1807-L1827)。只有文件 0 的任务关联到删除文件。[Arrow 读取器](https://github.com/apache/iceberg-python/blob/pyiceberg-0.10.0/pyiceberg/io/pyarrow.py#L1572-L1592)跨任务收集删除位置。对照组打开一次删除文件就读到了两个位置，`handoffs = [[1, 2, [0]]]` 表示文件 1 第 2 行的删除信息由文件 0 的任务提供。

将 `file_id >= 1` 下推后，文件 0 的任务被剪去，共享删除掩码随之清空，诊断变为 `handoffs = [[1, 2, []]]`。如果将删除推迟一次提交，旧版也能找到它。PyIceberg 0.12.0 [采用包含等号的查找边界](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/table/delete_file_index.py#L50-L55)，在本例中直接把删除文件关联到文件 1 的任务上。

## 重新采集

已在 Linux x86-64 和 CPython 3.13 上验证。将[新版](requirements.txt)和[旧版](requirements-legacy.txt)分别安装。这个 Python 版本可能需要从源码构建 PyIceberg 0.10.0。采集器关闭 DuckDB 扩展自动安装，使用已安装的二进制包并保留签名检查，同时核对扩展版本。

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
python3.13 -m venv .venv/legacy
.venv/legacy/bin/python -m pip install -r requirements-legacy.txt

out=$(mktemp -d)
.venv/bin/python scripts/capture.py "$out/fresh"
diff -r examples "$out/fresh"
```

也可以保留表，修改金额条件后比较两种执行方式。[建表脚本](scripts/fixture.py)支持 `--defer`，用于把位置删除推迟一次提交。

```sh
out=$(mktemp -d)
meta=$(.venv/bin/python scripts/fixture.py "$out/table")
.venv/bin/python scripts/capture.py "$out/post" --metadata "$meta" \
  --reader .venv/legacy/bin/python --minimum 8 --from-file 1 --limit 2 --post-filter
.venv/bin/python scripts/capture.py "$out/pushed" --metadata "$meta" \
  --reader .venv/legacy/bin/python --minimum 8 --from-file 1 --limit 2
# 预期退出码 1
python3 -S scripts/compare.py "$out/post/scan.json" "$out/pushed/scan.json"
```

在此分页模式下接入带审计列的测试表时，用 `--metadata` 指定 `<表根目录>/metadata/` 下的元数据文件。限无分区 v2 表，模式编号和分区规范编号均为 0，只有一个模式。三个字段为必填 int64 `file_id`（字段 1）、必填 int64 `ordinal`（字段 2）和可空 int64 `amount`（字段 3）。前两列用于审计。[独立读取脚本](scripts/inventory.py)在过滤前按 URI 字典序和物理行号逐项检查它们。脚本使用 fastavro 直接读取当前快照的清单列表和有效条目，解析继承的数据序列号，再按字段编号读取完整 Parquet 文件。删除文件仅含有序的 `file_path`、`pos`，所有引用均指向存续的数据文件。所有路径需为表目录下规范的本地文件 URI。[输入范围](scripts/model.py)包括最多 8 个数据文件、8 个删除文件、共 64 行原始数据和 64 条删除记录。每个调度到的文件对应一个任务，页长为 0 至 64。

[采集探针](scripts/reader.py)在同一次 `to_arrow()` 调用中记录 `plan_files` 与 `_read_all_delete_files` 的返回值，然后关闭探针，重跑并核对行多重集。首页由 Arrow 排序和切片产生。[独立的 DuckDB 连接](scripts/capture.py)在指定快照上分别查询完整结果及带排序和行数限制的页面。采集器先按完整 URI 配对，再用相对路径去掉临时目录前缀。执行前后的快照内容也必须一致。采集会保存存在违例的记录，发布验收时用 `verify.py` 获取判定。

## 证明及边界

[Iceberg.lean](Iceberg.lean)先给物理行编号，再排除空值。参考计算按序列号规则从全部文件位置推导结果，另一条计算用任务和实测共享掩码重建执行结果。`sound`、`complete` 给出局部逐行检查与 `Valid` 的双向关系。无序扫描保留重复次数，有序页面逐项核对。

- `Valid.identify` 将结果中的每条记录追到源值、两个查询条件和适用删除条目。`Valid.unique_keys` 排除重复的物理位置。
- `Valid.needs_provider` 证明应删除的命中行在本文件任务没有关联任何删除文件时，必须由另一任务提供对应删除信息。本例同时通过缺失的任务和返回的已删除行证伪。
- `Valid.compare` 证明相同逻辑输入在两次有效读取中有相同的结果多重集和有序页面，无论文件条件放在哪里。

内核核验的是有限的类型化记录。原文件字节、路径归一化、版本、快照 ID、采集完整性与探针准确性仍依赖外部实现。此分页模式的证明限单个无分区快照和上述查询族，未覆盖等值删除、分区或模式演化、删除向量及并发提交。

运行 `./scripts/check.sh` 检查公理依赖、重放 Lean 声明并运行离线测试。`./scripts/check.sh --live` 另做逐字节重采集、自定义表测试和五项扫描，其中一项用页长 0 演示首页无法暴露的扫描错误。
