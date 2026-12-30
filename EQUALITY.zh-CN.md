# 验收含等值删除的 Iceberg v2 表

[English](EQUALITY.md) · [表和查询要求](UPGRADE.zh-CN.md) · [Lean 定义与证明](Iceberg/Equality.lean) · [冻结记录](upgrades/equality)

两个分区共用相同业务键时，引擎升级可能让正常订单从查询结果中消失。本例让三个未经修改的读取引擎执行**同一冻结快照上的同一查询**。数据来自本地生成的 Iceberg 表，包含真实 Avro 清单、Parquet 文件和三次提交。独立参考扫描读取每一条物理记录和每个有效的删除文件，不依赖被测引擎规划扫描。

| 快照 303 的读取方式 | 行数 | `["east",100]` 出现次数 | 结论 |
|---|---:|---:|---|
| 独立物理扫描 | 18 | 2 | 参考值 |
| [DuckDB 2.0.0，扩展 4c0c0874c4](upgrades/equality/duckdb.json) | 18 | 2 | 通过 |
| [Spark 3.5.8，Iceberg 1.10.2 行模式](upgrades/equality/spark.json) | 18 | 2 | 通过 |
| [DuckDB 1.5.2，扩展 11fea8ed](upgrades/equality/candidate.json) | 12 | 0 | 拒绝 |
| PyIceberg 0.12.0 | 无法读取 | 无法读取 | 阻止上线 |

旧版 DuckDB 成功执行了查询，但返回结果与参考扫描不同。反例指向文件 1，即 `data/b-east.parquet`，偏移 0 和 1 的两行均符合查询条件，且均不受两类删除影响。这些记录只能说明所测版本在该表上的行为，无法确认引擎内部的具体成因。

## 离线复验

在仓库根目录使用 Lake、[指定 Lean 工具链](lean-toolchain)和 Python 3.10+。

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

通过与拒绝两种结论都经过 Lean 内核验证。复验时，程序根据原始输入字节重新生成证书，核对外部提供的证书。颠倒输入顺序会导致证书失效。

## 接入真实业务表

先安装[采集环境](UPGRADE.zh-CN.md#接入自己的表)。历史环境额外包含 DuckDB 1.5.2 及配套扩展。首次试用可以生成新表。接入已有表时，将 `meta` 和 `query` 分别设为不可变的本地元数据和查询路径，另选独立目录保存输出。

```sh
work=$(mktemp -d)
meta=$(.venv/bin/python scripts/equality_fixture.py "$work/ledger")
query="$work/ledger/query.json"
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --duckdb-only --out "$work/current" --certify

# 对比两套固定的 DuckDB 环境。样例应被拒绝，退出码 1。
rc=0
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --duckdb-reader .venv/legacy/bin/python --out "$work/versions" --certify || rc=$?
test "$rc" -eq 1

# 默认流程要求 PyIceberg 也能读取此表。当前固定版本不支持等值删除。
rc=0
.venv/bin/python scripts/upgrade.py --metadata "$meta" --query "$query" \
  --out "$work/unavailable" --certify || rc=$?
test "$rc" -eq 2
```

最后一条命令返回 `status="unavailable"`、`verified=false` 和 `reason="equality-deletes-unsupported"`，不会生成虚构的零行结果或通过结论。验收对象只有 DuckDB 时，可以使用 `--duckdb-only`。验收对象包含 PyIceberg 时，应继续阻止上线。其他引擎可[导出冻结记录并绑定实测结果](UPGRADE.zh-CN.md#接入其他引擎)。仅当**启用证书检查**、退出码为 0 且 `verified` 和 `accepted` 同时为真，才表示本次提交的观测记录全部通过。

样例的完整查询如下。投影没有包含两个等值删除字段。

```json
{"snapshotId":303,"columns":["region","net"],"predicates":[{"column":"net","op":"gt","value":0}]}
```

复测 Spark 时，在同级目录按[主仓 Spark 适配器说明](https://github.com/shencebebetterme/LeanFactory/tree/main/integrations/iceberg)安装环境。完成上方 DuckDB 单引擎采集后执行以下命令。跨目录时使用绝对路径。建议将 `TMPDIR` 指向本地文件系统。测试中，使用 NFS 临时目录时 Spark 清理连接器 JAR 遇到了文件占用错误。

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

已有 Spark 实测记录也可以离线复验。新建表会改变路径和 Avro 文件字节，应对新表重新采集所有观测。即使投影行相同，也不能跨次混用结果。

## 样例覆盖的边界

[生成器](scripts/equality_fixture.py)创建 27 条有效物理记录、两个等值删除文件和一个位置删除文件。首份删除清单同时包含这两类文件，另一份只使用单列等值键。[扫描规划规则](https://iceberg.apache.org/spec/#scan-planning)确定适用范围，[等值删除规范](https://iceberg.apache.org/spec/#equality-delete-files)定义键比较。

- **严格的先后关系**。数据序列号为 2 的等值删除只影响更早的数据，序列号为 2 和 3 的匹配行均保留。位置删除在序列号相等时仍生效。一个文件在第 3 次提交时重写，数据序列号仍为 1，等值删除继续生效。
- **分区**。局部删除要求分区方案和分区值完全相同。西部键不会删除东部的两条订单。无分区方案的等值删除全局生效。含空值的分区依然是有分区的表。
- **字段 ID 与空值**。删除键 ID `[4,3]` 对应 `[coupon,store]`。Parquet 内列序不同，附加的 `net` 列不参与比较。键 `[null,1]` 只匹配优惠券为空的 1 号门店订单。优惠券为空的 2 号门店订单和有优惠券的 1 号门店订单均保留。重复键以及两类删除重叠时，每条被删物理行只扣一次。
- **投影**。实际采集字段 ID 为 `[1,3,4,5]`。系统会在查询之前读取隐藏删除键，投影后完全相同的结果仍逐条计数。

在生成器上使用 `--scope global`，让单列等值删除采用额外的无分区方案，查询返回 17 行。使用 `--scope unpartitioned` 创建整张无分区的表，查询返回 14 行。使用 `--dense`，额外写入 65,509 条命中复合键的西部订单。默认分区查询从 65,536 条物理记录中仍然得到 18 行。实时测试重建这些用例并核对真实 DuckDB 结果。

## 协议和证明边界

只有含有效等值删除文件的快照才使用 `iceberg-snapshot-v2`。仅含位置删除的快照继续使用 `iceberg-snapshot-v1`，观测格式仍是 `iceberg-result-v1`。新版清单新增 `equalityDeletes`。每个文件记录相对路径、清单序号、数据序列号、分区方案 ID、有序分区值、有序 `equalityIds` 和按这些 ID 排列的键 `rows`。这些内容和隐藏依赖都参与绑定。相关字段和证书应按客户数据保护。

[解码器](scripts/freeze.py)先遍历全部有效清单，再打开数据文件，因而能处理出现在数据清单之后的等值删除。它按[清单规范](https://iceberg.apache.org/spec/#manifests)校验字段 135 为整数列表，元素 ID 为 136。样例写入器将 PyIceberg 0.12.0 默认生成的 long 元素调整为规范要求的 int。本地互操作测试中，Spark 行模式拒绝了 long 类型列表。读取引擎代码均未修改。

Python 参考计算使用类型化元组集合。[Lean](Iceberg/Equality.lean)逐行按字段 ID 取值。`keyTest_iff` 证明可执行比较等价于所有键分量一致，缺失字段和存在的空值有所区分。`Mixed.masked_iff` 证明两类删除准确取并集。`Mixed.scan_eq` 验证直接执行的结果等同于显式构造删除位置后的扫描。`Mixed.criterion` 证明验收通过等价于每种投影元组的出现次数与全部有效物理来源数量相等。生成的 `Replay.layout` 检查 ID 唯一性和行宽。`survivingSound1` 和 `suppressedSound1` 分别验证第 1 号引擎反例对应的保留和删除位置，每种最多列出八条。投影重复值无法唯一归因到某个输出副本。

[总体上限和可信边界](UPGRADE.zh-CN.md#适用范围)仍适用。数据文件和位置删除共用一套固定 identity 或无分区方案，可额外使用一套只服务于全局等值删除的无分区方案。拒绝所选字段被删除、缺失、重命名、改变类型，以及嵌套键、浮点、为缺失字段补默认值、一般分区演进和非 Parquet 文件。两类删除记录合计最多 8,192 条。每个等值删除文件的键宽乘以记录数，空文件按一条计，求和后乘以物理行数，不得超过 1,048,576。输入不受支持或资源不足时阻止验收。Lean 核验冻结后的类型化数据。清单解码、字段映射、源文件稳定性和实际引擎观测仍属于可信边界。
