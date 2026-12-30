# 验收 Iceberg 读取引擎升级

[English](UPGRADE.md) · [项目首页](README.zh-CN.md) · [快照证明](Iceberg/Upgrade.lean) · [位置扫描](Iceberg/Positions.lean) · [等值删除](EQUALITY.zh-CN.md)

指定一个冻结的本地 Iceberg v2 快照、投影列和过滤条件，验证**每个引擎的返回行及其出现次数是否完全正确**。无需添加人工 ID、行号或审计列。结果顺序可以不同。这个流程适合验收读取引擎版本变更、查询优化开关或第三方 SQL 引擎。

验收结论仅覆盖所提供的快照、查询与观测记录。适配器读取物理 Parquet 文件，因此没有唯一业务键、允许完全重复行的表也能核验。使用客户数据前，请先看[适用范围](#适用范围)。

## 无需安装引擎即可离线复验

在仓库根目录使用[指定 Lean 版本](lean-toolchain)、Lake 和 Python 3.10+。

```sh
lake build
s=upgrades/retail
proofs=$(mktemp -d)
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/duckdb.json" \
  --write "$proofs/accepted.lean"
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/duckdb.json" \
  --verify "$proofs/accepted.lean"

# 历史版本返回错误结果，退出码应为 1，仍可导出否证。
rc=0
python3 -S scripts/accept.py "$s/snapshot.json" "$s/pyiceberg.json" "$s/candidate.json" \
  --write "$proofs/rejected.lean" || rc=$?
test "$rc" -eq 1
```

[零售快照](upgrades/retail/snapshot.json)包含三个 Parquet 数据文件、384 条物理记录和一个位置删除文件。表按地区分区。当前快照已更新到 303，实验明确读取历史快照 202。数量、商品和发货状态允许为空。[查询](upgrades/query.json)排除东部分区和西部的一个文件，投影结果不包含门店和分区键。

| 读取方式 | 返回行数 | `["tea", 5, true]` 出现次数 | 结论 |
|---|---:|---:|---|
| 独立物理扫描 | 78 | 30 | 参考值 |
| PyIceberg 0.12.0 | 78 | 30 | 通过 |
| DuckDB 2.0.0 Iceberg 扩展 | 78 | 30 | 通过 |
| PyIceberg 0.10.0 | 80 | 32 | 拒绝 |

旧版引擎的整个投影结果与取消删除文件后的查询结果一致。多出的两行和正常订单完全相同。证明还指出文件 2 内偏移 2 和 34 的两行本应被删除，且它们的投影恰好匹配多出的值。这两行位于不同的行组。通过 `inventory.files[2].path` 可以取得相对路径。投影丢弃了行身份，不能把某个完全相同的输出副本唯一归因于某条物理记录。

[测试表生成器](scripts/upgrade_fixture.py)只使用普通业务列。位置删除文件同时覆盖更早提交的另一个文件。偏移 2 和仍保留的偏移 3 包含相同的记录。针对当前文件的两条位置删除与数据文件属于同一个提交。[Iceberg 扫描规划规范](https://iceberg.apache.org/spec/#scan-planning)要求数据序列号相等时也应用位置删除。历史问题通过构造的本地表和未经修改的真实引擎版本复现。

同时存在等值删除和位置删除时，请查看[等值删除接入手册](EQUALITY.zh-CN.md)。单独核验 DuckDB 时使用 `--duckdb-only`，对比两个固定版本时使用 `--duckdb-reader`。默认流程要求 PyIceberg 也能读取目标快照。

## 接入自己的表

采集环境使用 Linux x86-64、CPython 3.13。DuckDB 扩展从固定版本的包加载，保留签名检查并关闭自动安装。仅复现旧版故障时需要额外安装历史解释器环境。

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

# --reader 在另一个解释器进程中运行待测 PyIceberg。
rc=0
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --reader .venv/legacy/bin/python --out "$work/upgrade" --certify || rc=$?
test "$rc" -eq 1
```

接入客户表时，将 `meta` 指向不可变的 `<table>/metadata/*.metadata.json`，将 `query` 指向自定义 JSON。使用元数据中的真实快照 ID。保留本地目录结构和表内引用的原始 URI 字符串。必要时挂载独立只读副本。适配器仅读取源表。每次选择一个单独的空目录保存输出。归档包含业务值、文件名和查询参数，生成的 Lean 证书也应按源数据的保护标准保管。

样例查询如下。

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

`predicates` 的条件全部以 AND 连接，空数组 `[]` 表示不过滤。支持 `eq`、`lt`、`le`、`gt`、`ge`、`isNull` 和 `notNull`。后两种必须使用 JSON null，普通比较遇到空值不会命中。布尔值支持相等和判空。int 与 long 使用 JSON 整数，布尔值使用 JSON 布尔类型，字符串保持原始 UTF-8 内容，日期使用 ISO `YYYY-MM-DD`，定点数用带指定小数位数的字符串，例如 `"0.05"`。避免将大整数经由 JavaScript 浮点数转换，也不要把定点数序列化为浮点数。

使用默认引擎组合并启用 `--certify` 时，目录包含 `snapshot.json`、`pyiceberg.json`、`duckdb.json`、可选的 `candidate.json`、`acceptance.lean` 和 `verdict.json`。只有退出码 **0** 且 `verified: true`、`accepted: true` 时全部提交的观测才通过验收。退出码 **1** 表示 Lean 内核已确认反例，**2** 表示采集不完整、输入不支持、文件发生变化、证书不匹配或工具失败。遇到 1 或 2 都应阻止上线。不带 `--certify` 时，退出码 0 只表示采集完成。引擎崩溃或无结果时不可用空数组充当成功返回的零行结果。

## 接入其他引擎

先取得同一张表、同一条查询的冻结记录。使用 `--freeze-only` 时仅运行独立物理扫描，未指定其他读取模式时，需要两个内置引擎都能完成采集。

```sh
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --freeze-only --out "$work/frozen"
# 外部引擎运行结束后，重新读取并核对冻结记录涉及的每个文件。
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --recheck "$work/frozen/snapshot.json"
```

[交换协议](scripts/upgrade_format.py)使用 JSON。每个引擎必须固定相同的快照，执行相同的投影和过滤条件。外部适配器需要用实际表 UUID、快照 ID、元数据字节和查询核对冻结记录。保留所有返回行，包括重复行，行内按投影列顺序排列。每份引擎记录恰好包含下列字段，参见 [DuckDB 实测输出](upgrades/retail/duckdb.json)。

| 字段 | 值 |
|---|---|
| `format` | `"iceberg-result-v1"` |
| `binding` | 已核对的 `snapshot.json` 完整绑定对象 |
| `engine`、`version` | 被测引擎及其版本的非空标识 |
| `columns` | 查询投影的有序列名，不允许别名 |
| `rows` | 二维数组，每行按投影顺序提供每一列的值，空值用 JSON null |

绑定字段为 `tableUuid`、`snapshotId`、`metadataSha256`、`querySha256` 和 `inventorySha256`。元数据直接取文件原始字节计算 SHA-256。查询对象和冻结记录的 `inventory` 对象分别用下面的函数取字节，再计算 SHA-256，结果统一使用小写十六进制。

```python
def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")
```

可参考 [PyIceberg 子进程](scripts/upgrade_reader.py)和 [DuckDB 参数绑定](scripts/duckdb_reader.py)。离线命令接受一至八份引擎结果。例如对比 `before.json` 和 `after.json` 两份独立实测输出。

```sh
python3 -S scripts/accept.py "$work/frozen/snapshot.json" before.json after.json \
  --write "$work/engines.lean"
python3 -S scripts/accept.py "$work/frozen/snapshot.json" before.json after.json \
  --verify "$work/engines.lean"
```

证书按给定顺序绑定每份输入的原始字节。验证器重新生成完整 Lean 声明，将外部证书逐字节比对，仅执行重新生成的内容。外部适配器仍然可能错误上报或复制标签。绑定能发现陈旧记录和文件混用，无法认证远端引擎身份。应保留原始查询日志、实际版本和运行参数。

## 独立扫描和证明边界

1. [freeze.py](scripts/freeze.py)读取 JSON 元数据，通过 fastavro 解码指定快照的清单列表与所有有效条目，核对统计数量及数据序列号继承关系，跳过已删除的文件条目。按 Parquet 字段 ID 与名称读取所需列的**全部行组**，不做谓词下推或分区裁剪。对 identity 分区逐行核对分区值。[位置删除](https://iceberg.apache.org/spec/#position-delete-files)先匹配完整 URI，再将路径转换为相对文件名。
2. 冻结记录保留字段 ID、类型、必需性、分区方案、各文件有序物理行、删除目标，以及元数据、清单列表、清单、数据和删除文件的内容指纹。冻结后和每个引擎运行后均核对指纹。一步验收命令还会在内核复验结束后再次核对。新建表通常有不同的 URI、Avro 同步标记和摘要，因此实时测试跨次核对实际内容、删除位置与结论。禁止仅因行值相同就混用两次采集。
3. [accept.py](scripts/accept.py)使用有效文件与位置的集合以及 Python 多重集独立复算。每个引擎实测的全部行和完整物理输入分别编码进 Lean。整数精确保留，定点数去掉小数点转为未缩放整数，日期转为日序号，布尔值转为 0 或 1。字符串使用查询、源数据和所有结果共享的保序字典。空值单独表示。解析器先验证类型和范围。
4. [Iceberg.Upgrade](Iceberg/Upgrade.lean)在内核中重新计算查询。`unpack_block` 证明有界数字块可无损解码。`Positions.walk_eq` 证明按序移动删除游标与逐个偏移检查完整删除集合等价。未排序的输入使用参考算法。`sound` 和 `complete` 证明检查与精确排列等价。`Valid.identify` 对应一条有效的物理来源，`Valid.frequency` 则核算每种投影结果的**全部**来源次数。
5. 两个引擎都通过时，`Replay.agree1` 使用 `Valid.compare` 证明两者多重集相等。拒绝时，`Replay.counts1` 给出次数不同的具体元组及最多八个匹配的被删除位置。`conservation` 证明未删除时的出现次数恰好分解为幸存次数与被删除物理位置数，重复的删除标记不会重复扣减。若整个结果恰好等于忽略所有删除文件时的结果，`withoutDeletes1` 和 `omittedRefutes1` 再给出一条独立的否证。后缀是从 0 开始的引擎序号。

Lean 内核验证有限的类型化计算。JSON 和 Parquet 解码、URI 与字段解析、字符串字典构建、清单完整性、引擎观测准确性及两次读取之间源文件的稳定性属于可信边界。多重集通过不能证明每条重复行有唯一物理来源，也不能证明查询计划、分页顺序或性能。

## 适用范围

- 可信、不可变的本地 Iceberg v2 元数据、v2 清单及 Parquet 文件。支持表根目录下普通绝对路径、`file:/` 和 `file:///` 路径。远程路径、百分号编码、符号链接和定制的文件 IO 实现均会被拒绝。仅修改元数据中的路径可能破坏删除目标的精确匹配。
- 数据和位置删除使用单一固定的不分区方案或 identity 分区。[等值删除](EQUALITY.zh-CN.md)可额外采用一套全局无分区方案。位置删除必须指向仍然有效的文件及合法偏移。不支持删除向量、加密文件、悬空位置、缺少字段 ID、一般分区演进或所选字段发生变更。未选中的字段可以使用投影范围以外的类型。
- 使用无大小写歧义的顶层 ASCII 标识符。支持 Iceberg 的 int、long、boolean、string、date 和最高精度 38 的定点 decimal。暂不覆盖浮点数、嵌套投影、时间戳、任意 SQL、自定义排序规则、连接、聚合、有序结果或 LIMIT。精确物理行身份和分页请使用[带审计列的原有模式](README.zh-CN.md#重新采集)。
- 每次复验上限为 65,536 个物理行、262,144 个物理单元格、两类删除合计 8,192 条、512 份清单、每份清单 2,048 个条目、512 个数据文件和 512 个删除文件、包含分区、等值删除和谓词依赖在内的 16 个字段、16 个谓词。等值删除还受[比较工作量上限](EQUALITY.zh-CN.md#协议和证明边界)约束。每个引擎最多返回 131,072 行、524,288 个单元格。每个 JSON 文件最大 64 MiB，合计最大 128 MiB。内核超时为 900 秒。资源不足时不会给出通过结论。

## 更大规模的实测

```sh
meta=$(.venv/bin/python scripts/lineitem.py "$work/bench")
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$work/bench/query.json" \
  --out "$work/bench-result" --certify
./scripts/check.sh --live
```

[订单明细生成器](scripts/lineitem.py)通过 DuckDB 自带的 dbgen 生成比例因子为 0.001 的集成数据，再通过 PyIceberg SQL 目录分两次提交。日期和精确定点数的组合过滤从 6,005 行得到 882 行，共 322 种不同的投影元组。实时测试还验证了 65,536 行中选出 256 个重复值、拒绝第 65,537 行，以及当前和历史快照的读取。默认 `./scripts/check.sh` 无需额外下载引擎或连接数据库。
