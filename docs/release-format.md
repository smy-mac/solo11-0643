# MLC1 发行目录与 MLD1 分片格式 v1

本文件是分片交付能力的独立格式说明：不阅读 `minimal_lexicon_dag` 源码，仅凭本文档即可实现目录解析、分片路由与校验。参考实现为包内 `minimal_lexicon_dag/release.py`（制片与调阅）和仅使用 Python 标准库的 `tools/catalog_tool.py`（独立目录读取器）。

## 1. 角色与信任边界

- **MLR1**：现有有序词表源格式（`MLR1` 魔数 + 若干记录；记录 = `u16` 词长 + 词字节 + `u64` 载荷；词按无符号字节序严格递增；词长 1..256；零记录表示空词表）。
- **MLD1**：现有规范最小 DAG 制品格式。本方案的**每个分片都是一个可被现有 `verify` / `decode` 独立接受的完整 MLD1 文件**，且完整文件长度 ≤ **131,072 字节**。
- **MLC1 发行目录**（本文档定义，文件名约定 `catalog.mlc`）：描述一次发行的全量词表、分片清单、每个分片的身份摘要、全局词段边界与词数。目录字节由工位从**可信渠道**取得；装载目录时**不得打开任何分片**。
- **发行目录**（目录对象）：一个目录，含 `catalog.mlc` 与 `shards/` 子目录；`shards/` 下是目录条目中 `name` 声明的分片文件。参考制片方按分片完整字节的 SHA-256 命名（`s-<64 位十六进制摘要>.mld`），使同名内容不可变；交付协议本身不强制文件名规则，只要求 `name` 是安全相对名并由调用方提供字节流。

分片按目录顺序承载原词表中**连续且互不重叠**的词段。按目录顺序对各分片解码出的记录依次拼接，必须与原 MLR1 的记录字节完全相同（即 `MLR1` 魔数之后的全部记录帧逐字节一致）。

## 2. MLC1 目录二进制布局

所有定宽整数为小端无符号。目录 = 固定头 + `N` 个条目 + `u32 CRC32` + `32 字节 SHA-256`，总长度由解析器严格限定，**不允许截断或尾部多余字节**。

### 2.1 固定头（60 字节）

| 偏移 | 长度 | 字段 | 取值/约束 |
|---:|---:|---|---|
| 0 | 4 | `magic` | ASCII `MLC1` |
| 4 | 1 | `version` | `1` |
| 5 | 1 | `flags` | `0`（未知标志拒收） |
| 6 | 2 | `reserved` | `0` |
| 8 | 8 | `total_words` | 全词表词数，`0..65536`；为 0 时 `shard_count` 必须为 0 |
| 16 | 8 | `source_length` | 原 MLR1 字节数，`4..16777216` |
| 24 | 32 | `source_sha256` | 原 MLR1 完整字节的 SHA-256 |
| 56 | 4 | `shard_count` | `N`，`0..65536`，按数组顺序编号 |

### 2.2 分片条目（每个变长）

按 `shard_id = 0,1,...,N-1` 顺序出现；条目中的 `shard_id` 必须等于其序号。

| 字段 | 长度 | 约束 |
|---|---:|---|
| `shard_id` | `u32` | 等于条目序号 |
| `name_len` | `u8` | `1..128` |
| `name` | `name_len` 字节 | ASCII，匹配正则 `[A-Za-z0-9][A-Za-z0-9._-]{0,127}`；同一目录内唯一；不含路径分隔符或 `..` |
| `length` | `u32` | 分片完整字节数，`1..131072` |
| `shard_sha256` | 32 | 分片**完整文件字节**的 SHA-256（目录声明的身份） |
| `start` | `u64` | 该词段在全词表中的零基起始序号；第 0 片必须为 0，后续各片必须等于此前各片 `count` 之和（连续、无空隙、无重叠） |
| `count` | `u32` | 该片词数，`1..65536`（`N=0` 时无条目） |
| `first_len` | `u16` | `1..256` |
| `first` | `first_len` | 该片第一个词的完整字节（词段下界） |
| `last_len` | `u16` | `1..256` |
| `last` | `last_len` | 该片最后一个词的完整字节（词段上界） |
| `segment_sha256` | 32 | 该片词段在原 MLR1 中全部记录帧（`u16 长度 + 词 + u64 载荷`）拼接字节的 SHA-256，即分片 MLD1 经 `decode`/`restore` 得到的 `MLR1` 去掉 4 字节魔数后的哈希 |

### 2.3 目录尾（36 字节）

- `crc32`：`u32`，对其之前的全部目录字节（固定头 + 全部条目）计算 CRC-32（与 MLD1 相同的 CRC 约定）。
- `sha256`：32 字节，对「CRC 字段之前的全部字节 + 4 字节 CRC」计算 SHA-256。

解析器必须先做边界检查（短缺即 `catalog-truncated`；条目结束后剩余不是恰好 36 字节时，多则 `catalog-trailing`、少则 `catalog-truncated`），再校验 CRC 与 SHA-256（`catalog-crc` / `catalog-sha256`），最后做语义校验。

### 2.4 语义拒收规则

以下任一不满足都必须拒收整个目录（`CatalogError`，非零退出 / 调阅层视为目录不可用）：

1. 魔数、版本、标志、保留字错误；
2. CRC 或 SHA-256 不匹配；
3. `shard_id` 与序号不符、`name` 非法或重复、长度/词长/计数越界；
4. 各片 `start` 不构成从 0 开始、步长为前片 `count` 的连续分区；`Σ count != total_words`；
5. 片内 `first > last`；相邻片 `previous.last >= current.first`（词段重叠或逆序）。

## 3. 分片内容与制片约束

- 分片由其词段记录按现有 `RawBuilder` → 规范 `write_pack` 流程生成，因此与整包 `encode` 产物格式完全一致：`MLD1` 头、`S/E/B`、`S+1` 目录偏移、CRC32、正文、32 字节 SHA-256，且通过 `PackLoader` 的全部结构与语义校验（含图可达性、后序编号、真实 EOF）。
- 分片大小硬上限 **131,072 字节（含全部头部与尾摘要）**。制片方用「对候选词段实际构建 MLD1 并测量字节数」的确定性二分/贪心切分选择边界；切分结果只依赖记录内容，与源流的读取分块（1 字节、64 KiB 或任意短读）无关。
- 允许输入满足 MLR1 全部限制、但整份建图会触发 MLD1 状态/边预算或超过 131,072 字节上限（例如 2,048 个 80 字节随机词在冻结整包构建中触发 `graph-budget`）；分片后每片图都在预算内。
- 必须保留：空词表（0 片目录 + 全量词数 0）、任意字节值的词（含 `0x00` 与 `0xFF`、长度 256）、零载荷与 `u64` 最大值载荷。

## 4. 工位调阅协议

### 4.1 装载与路由

1. 从可信渠道取得目录字节并 `load_catalog`；此阶段**不得调用分片打开器**。
2. 调用方为每个分片按需提供**顺序字节流**（文件、管道、内存流均可；协议同现有源：`read(n)` 返回 `bytes`，空字节表示 EOF，返回长度不得超过请求 `n`）。打开器只在某次请求需要某片时被调用，且**单次请求最多打开一个分片**。
3. 按完整字节词查载荷时，用各片 `first` 做二分：`i = bisect_right(firsts, word) - 1`。
   - `i < 0`（词小于第 0 片下界）：目录 alone 即可判定**确定未命中**，不打开任何分片。
   - 否则路由到第 `i` 片。片内 MLD1 查询返回 `None` 表示该词落在相邻词段之间的空隙，在分片完整校验通过后这是**确定未命中**。
4. 按全词表零基序号 `index` 取词时：先要求 `type(index) is int` 且 `0 <= index < total_words`，否则按现有约定抛 `index` 错误且不打开分片；再用各片 `start` 二分定位分片，片内局部序号为 `index - entry.start`，调用已验证图的 `select`。

### 4.2 单次调阅读取信封

对路由分片的顺序流，读取必须满足：

- 每次 `read` 请求 `n ≤ 65,536`（64 KiB）；
- 一次调阅实际取得的字节合计 **≤ 131,073**：先按至多 64 KiB 的块顺序读取，累计到 131,072 字节后，再用**恰好 1 字节**的读取确认是否存在超限尾部；该探测字节最多使合计达到 131,073；
- 流提前 EOF 即截断；读取中出现非字节、超长返回或 I/O 错误即该片不可用。

### 4.3 分片放行条件（全部满足后才可返回载荷/词条/未命中）

1. 实际字节数等于目录 `length`，且完整字节 SHA-256 等于 `shard_sha256`（身份一致；可识别「另一份合法 MLD1 替换」）；
2. 字节流确认 EOF（无尾垃圾、无超限尾部）；
3. 用现有 `PackLoader` 完整通过 MLD1 校验：魔数/头部预算、目录区间、CRC32、逐状态 ULEB 与语义（词数、死状态、扩展预算、等价状态、边数、根非终结、可达性、后序）、SHA-256 尾摘要；
4. 经校验图 `restore` 出的 MLR1 记录数等于 `count`、首/尾词等于 `first`/`last`，且记录帧哈希等于 `segment_sha256`；图词数与 `count` 一致。

任一条件失败，本次请求返回三态中的 **`unavailable`**（带分片号与原因类别，如 `shard-missing`、`shard-io`、`shard-length`、`shard-identity`、`shard-oversize`、`shard-truncated`（MLD1 类别透传为 `shard-<category>` 等）），**绝不能**返回载荷、词条或普通 `absent`。

### 4.4 三态语义与局部可用

- `found`：分片校验全部通过且词/序号命中，返回载荷（或词+载荷）。
- `absent`：目录足以判定的未命中（路由不到任何片），或所需分片完整校验通过后片内查询确认不存在。
- `unavailable`：所需分片缺席、截断、尾垃圾、被另一份合法 MLD1 替换、外层校验正确但图结构非法、I/O 或预算违规。调用方可稍后用同一已装载目录重试（不缓存失败），并可继续查询其他分片；其他已确认结果不受影响。

库 API（`minimal_lexicon_dag.release`）：

```python
from minimal_lexicon_dag import load_catalog, ReleaseView, DirectoryShardOpener, FetchMeter

catalog = load_catalog(b)          # 可信渠道取得的 catalog.mlc 字节
view = ReleaseView(catalog, DirectoryShardOpener('/path/to/release'))  # 装载时不打开分片
meter = FetchMeter()
outcome = view.lookup(b'\x00word', meter)   # status: found | absent | unavailable
print(outcome.status, outcome.payload, outcome.shard, outcome.reason,
      meter.bytes_read, meter.max_request)
row = view.select(123, meter)              # 全词表零基序号
```

调用方自定义流时传入 `opener(entry) -> file-like(read/close)`；也可用 `StaticShardOpener` 做测试。需要「整发行审计 + 恢复完整 MLR1」时显式调用 `verify_release(catalog, opener)`（它会依次打开全部片，属于维护操作，不是单次查询）。

### 4.5 命令行

```sh
python3 -B -m minimal_lexicon_dag release-produce words.mlr -o release/
python3 -B -m minimal_lexicon_dag release-info  release/catalog.mlc
python3 -B -m minimal_lexicon_dag release-verify release/catalog.mlc
python3 -B -m minimal_lexicon_dag release-lookup release/catalog.mlc 6162
python3 -B -m minimal_lexicon_dag release-select release/catalog.mlc 0
python3 -B tools/catalog_tool.py dump release/catalog.mlc
```

`release-lookup` / `release-select` 成功（found/absent）退出码 0；分片不可用输出 `{"status":"unavailable",...}` 且退出码 4；目录或查询参数非法走现有 JSON stderr + 退出码 1。原有 `encode/decode/verify/lookup/prefix/select` 命令行为不变，且可直接对任意分片文件使用 `verify` / `decode`。

## 5. 制片发布与故障语义

制片顺序保证：

1. 以可短读的顺序流读取源 MLR1，`MlrScanner` 按现有 MLR1 规则完整解析并确认记录边界 EOF（残缺/尾垃圾/乱序/超预算一律报错）；此时不创建发行目录、不写任何交付物。
2. 确定性规划词段并逐段构建规范 MLD1（每片 ≤ 131,072）。
3. 创建 `<release>/shards/`；每个分片先写同目录临时文件（`mkstemp`、`0644`、写后 `fsync`），再原子 `replace` 为内容命名的最终文件并 fsync 目录；随后**读回该文件**执行第 4.3 节全部校验。
4. 所有分片写入并读回校验成功后，才把 MLC1 目录经临时文件 + 原子替换发布为 `catalog.mlc`，并 fsync 发行目录。目录是提交标记。

因此：源流尾部残缺时在第 1 步失败；任一分片写入/读回失败时不会替换 `catalog.mlc`；对同一发行目录重新制片时，新片使用新的内容摘要名，旧目录仍引用旧片且保持可用。失败只可能留下带 `.tmp` 后缀的临时文件或未被目录引用的内容分片，不影响既有发行。

## 6. 离线验收

`tools/verify_shards.py` 用种子 `861307` 的三份 2,048 词基准输入（与 `tools/verify_baseline.py` 同一构造，并断言一致）加独立 `random.Random(861307)` 的 2,048 次 `randbytes(80)` 排序词与逐词 `getrandbits(64)` 载荷，在单进程串行、2 CPU / 2048 MiB / 128 PID 约束下预热一次、在三个新工作目录重复三轮（源读取上限分别为 1 / 4096 / 65536 字节），逐轮重新制片并核对：恢复 MLR1 字节、全部交界两侧词与序号、64 个种子点查与构造未命中、目录独立解析交叉核对、五类损坏矩阵、`坏片 A 失败 → 好片 B 成功 → 第三片缺失 → 补回 A 重试` 场景与读数计量。判定取三轮最大值：片数 `shared-suffix ≤ 1`、`prefix-chains ≤ 1`、`low-reuse ≤ 4`、`randbytes80 ≤ 16`；每片 ≤ 131,072 字节；单次调阅取字节 ≤ 131,073、单次读请求 ≤ 65,536。
