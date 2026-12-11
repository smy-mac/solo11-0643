# Minimal Lexicon DAG

这个 Python 3.11 标准库组件把离线字节词表编译成不可变最小有向无环图。词按无符号字典序严格递增，记录包含非空 `bytes` 和 `0…2⁶⁴−1` 的整数载荷。零是有效载荷，允许空词表。构建时合并右语言和终结载荷相同的状态。每条边仍代表独立的路径选择，因此共享状态可以在词表中贡献多个不同的词。

## 使用

```sh
python3 -B -m minimal_lexicon_dag encode words.mlr -o words.mld
python3 -B -m minimal_lexicon_dag verify words.mld
python3 -B -m minimal_lexicon_dag lookup words.mld 6162
python3 -B -m minimal_lexicon_dag prefix words.mld '' --limit 8
python3 -B -m minimal_lexicon_dag select words.mld 0
python3 -B -m minimal_lexicon_dag decode - -o restored.mlr < words.mld
python3 -B -m minimal_lexicon_dag handoff words.mlr -o words.mlh
python3 -B -m minimal_lexicon_dag receive words.mlh -o restored.mlr
```

`-` 代表单个 stdin 输入流，输出文件由 `-o` 指定。查词返回 `found` 和命中时的 `payload`。前缀返回 `records` 和 `more`，最多 1024 条。序号从零开始。写入及验证返回词数、状态数、边数、词字节数和制品尾摘要。写入还返回输出摘要，MLD1 使用其尾摘要，MLR1 使用整个原始流 SHA-256。错误以非零状态退出，stderr JSON 包含 `error` 和适用时的零基 `offset`。

`handoff` 把有序 MLR1 封装成紧凑交接文件 MLH1，`receive` 仅凭 MLH1 验收并恢复逐字节相同的 MLR1。交接不构建 DAG，因此无法生成 MLD1（例如触发 `graph-budget`）的合法词表仍可交接。同一份 MLR1 的交接字节与输入如何分块无关。对原本能生成 MLD1 的词表，对恢复文件再跑 `encode` 得到与直接处理原件逐字节相同的 MLD1，且可照常 `verify`、`lookup`、`prefix`、`select`。

```python
from minimal_lexicon_dag import HandoffLoader, HandoffPacker

with open('words.mlr', 'rb') as source, open('words.mlh', 'wb') as sink:
    HandoffPacker(sink.write).read(source)
with open('words.mlh', 'rb') as source, open('restored.mlr', 'wb') as sink:
    result = HandoffLoader(sink.write).read(source)
assert result['restored'] == open('words.mlr', 'rb').read()
```

```python
from minimal_lexicon_dag import PackLoader, RawBuilder

with open('words.mlr', 'rb') as source, open('scratch.mld', 'wb') as sink:
    RawBuilder(sink.write).read(source)
with open('scratch.mld', 'rb') as source:
    graph = PackLoader().read(source)
print(graph.lookup(b'ab'))
print(graph.prefix(b'a', limit=8))
for word, payload in graph.iter_prefix(b'a', limit=8):
    print(word, payload)
```

库也支持 `feed(bytes_like)` 后调用 `finish()` 来确认 EOF。`read(source, chunk_size)` 接受返回字节的同步源，空字节表示 EOF。接收器返回实际接收的字节数。短写会续写，零进度会报错。`PackLoader(sink)` 在完整验证及确认 EOF 后才调用接收器输出 MLR1。`Graph.restore(sink)` 可从已经验证的图直接恢复。每个解析器用于一个流，错误终止该实例，`reset(sink=None)` 重置状态并重新绑定接收器。图可以被多个查询迭代器复用。同步源和接收器应自行约束其阻塞时间。CLI 为整条命令设 90 秒期限，受操作系统是否能中断底层 I/O 影响。

## 二进制格式 v1

所有定宽字段是无符号小端整数。

- **MLR1** 为 `MLR1` 魔数及零条或多条记录。记录由 `u16` 词长、词字节和 `u64` 载荷组成。EOF 位于记录边界。
- **MLD1** 为 `MLD1` 魔数、`u32 S` 状态数、`u32 E` 总边数、`u32 B` 正文字节数、`S+1` 个 `u32` 目录偏移、`u32` CRC32、`B` 字节正文和 32 字节 SHA-256。CRC32 覆盖魔数至目录结尾，SHA-256 覆盖魔数至正文结尾并包含 CRC32。首偏移为零，末偏移为 `B`，中间严格递增。状态 `i` 占正文中 `[目录[i], 目录[i+1])`。
- 每个状态依次是一个 `u8` 终结标志、ULEB128 后缀词数、ULEB128 出度，以及终结时的 ULEB128 载荷。每条边是 ULEB128 标签正差和 ULEB128 目标 ID。标志只取 0 或 1。标签基准在每个状态从 −1 开始，累加后最多 255。ULEB128 必须最短，至多十字节，第十字节只允许最低位且禁止续位。各字段受其实际值域和当前状态末偏移限制。
- 目标 ID 须小于源 ID。根为 `S−1`，不能终结。每个状态均须可达，可通过零条或多条边到达终结状态，空词表的独根除外。词数等于终结贡献加每条出边目标词数。后缀词长之和按边累加目标词长之和与目标词数，终结贡献零。完整签名由终结载荷和有序标签、目标组成，非终结用独立标识。根按标签升序深度优先遍历，状态第一次完成时依次获得 ID。

诊断顺序为魔数和头部预算、目录区间、目录 CRC、按 ID 的状态字段和自底向上的语义、全图可达性与后序、尾摘要、真实 EOF。已确认的结构错误优先返回。读取合法结构所需的字节短缺时定位物理 EOF，尾垃圾定位首个额外字节。局部错误定位字段或状态末界。

### MLH1 紧凑交接格式 v1

MLH1 不构建 DAG，而是把 MLR1 的词与载荷重写为两条独立的原始 DEFLATE（RFC 1951，`wbits=-15`，无 zlib/gzip 封装）流。所有定宽字段为无符号小端整数。单个交接文件与其它制品一样受 16 MiB 流上限约束，单次 I/O 块至多 64 KiB。

按字节顺序，文件由定长头部、压缩词流、压缩载荷流和 32 字节 SHA-256 尾部组成：

| 偏移 | 宽度 | 字段 |
| --- | --- | --- |
| 0 | 4 | 魔数 `MLH1` |
| 4 | 1 | 版本，当前为 `1` |
| 5 | 4 | `N` 记录数（u32，0…65536） |
| 9 | 4 | `CW` 压缩词流字节数 |
| 13 | 4 | `UW` 词流解压后字节数 |
| 17 | 4 | `CP` 压缩载荷流字节数 |
| 21 | 4 | `UP` 载荷流解压后字节数，必须等于 `8N` |
| 25 | 4 | 头部 CRC32，覆盖偏移 0…24 |
| 29 | `CW` | 压缩词流（原始 DEFLATE） |
| 29+`CW` | `CP` | 压缩载荷流（原始 DEFLATE） |
| 29+`CW`+`CP` | 32 | SHA-256，覆盖从魔数到载荷流结尾的全部帧字节（不含本尾部） |

逻辑文件长度固定为 `29 + CW + CP + 32`，格式描述字段、校验字段与尾部全部计入交接空间。

- **词流（解压后 `UW` 字节）** 按 MLR1 的严格升序逐词编码。每词为一帧：一个 `u8` 与前一词的公共前缀长度 `C`（首词前一词视为空，故 `C=0`，且恒有 `C <= len(previous)`）、一个最短 ULEB128 后缀长度 `S`、随后 `S` 个后缀字节。重构词为 `previous[:C] + suffix`，长度 `C+S` 必须在 1…256，且严格大于前一词。ULEB128 至多十字节，第十字节只允许最低位且禁止续位，必须为最短编码。
- **载荷流（解压后 `UP=8N` 字节）** 是与词流同序的 `N` 个小端 `u64`，取值 `0…2⁶⁴−1`。
- 发送端使用固定 DEFLATE 级别 6，故同一份 MLR1 在任意短读切分下产生相同交接字节。
- 接收端在确认头部 CRC、两条流的声明长度与累计预算（解压不越过 `UW`/`UP`，词字节累计不超过 8 MiB，记录不超过 65536，恢复流不超过 16 MiB）后，逐帧重建词并校验严格升序、无重复、词长与计数，再按序拼回 `MLR1` 魔数、`u16` 词长、词和 `u64` 载荷。所有语义检查与真实 EOF 确认通过前，不向调用者交付任何恢复字节。
- 即使外层 CRC/SHA 正确，正文越过声明范围、解压超限，或恢复词表存在重复、倒序、残缺记录，仍予拒收。物理截断报真实 EOF 的零基偏移（`truncated`），尾后数据报第一个多余字节的偏移（`trailing`），诊断类别与输入切分无关。畸形压缩流报 `deflate`，展开越界报 `expansion-budget`，前置编码畸形报 `front-code`。
- 失败的接收实例在显式 `reset()` 后可接收下一份合法交接文件。

## 边界和文件发布

硬限为 65536 词、每词与最长路径各 256、总词字节 8 MiB、131072 状态、262144 边、正文 12 MiB、单输入或输出 16 MiB。单次 I/O 块至多 64 KiB。MLH1 交接沿用 16 MiB 单文件与 64 KiB 单 I/O 块限制，接收端在解压与展开时同时执行声明长度、解压长度、词字节、记录数和恢复流累计预算检查。构建按输入顺序关闭已离开公共前缀的分支，只保存活动路径、驻留状态和序列化元数据。加载逐状态验证，只保存目录、图和有界工作区。构建工作量随输入字节、出边和驻留状态增长，加载随制品大小增长，恢复随恢复记录总字节增长。点查每经过一个状态用二分匹配标签，前缀仅访问指定子图上的路径并前瞻一条，select 根据计数跳过整支。内存包括 Python 对象开销和重新编号时的图元数据。私有磁盘暂存每操作只有一个至多 16 MiB 的文件。合作进程对同目标持有非阻塞锁，零字节锁文件持久保留。

文件发布依赖由调用者控制的本地父目录、稳定输入、文件系统原子替换及文件和目录 fsync。输出拒绝符号链接、非普通文件及同输入 inode。编码先重载暂存、恢复并核对原输入摘要和计数，解码用原始读取器复验暂存长度、摘要和计数。暂存核验、同步后才替换目标，最后同步父目录。替换前失败保留原目标。下次持锁时可回收归属明确的残留。若收到 `publication-unconfirmed`，用 `verify` 或独立 MLR1 读取和摘要检查当前目标。要确认断电后的目录持久性，还需文件系统支持目录同步并重新同步父目录。

## 离线验收

```sh
python3 -B -m unittest discover -s tests -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_baseline.py --report-dir /tmp/mld-report
python3 -B tools/verify_handoff.py
python3 -B tools/verify_handoff.py --report-dir /tmp/mld-handoff-report
```

验证工具在临时区编译检查并运行测试。测试包含手算黄金字节、独立词数组和朴素 trie、重算校验的非法制品、短 I/O 和真实发布子进程的强杀及重跑。固定负载以两个直接子进程并发执行，每轮六个完整制品组。一次预热、三次实测，以放行至最后完成查询的墙钟时长计算吞吐。RSS 由 `wait4` 对确切工作 PID 取生命周期峰值，报告实测进程中的最大单值。末行 JSON 内嵌全量测试 stdout/stderr，`--report-dir` 另存报告、摘要及测试日志。

交接验收工具在固定 2 CPU、2048 MiB 内存、128 PID 的包装下（缺 `taskset`/`prlimit` 时退化为信任宿主），每次只运行一份转换。它先预热一次，再用三个全新工作目录各跑一轮，每轮对种子 861307 的 `shared-suffix`、`low-reuse`、`prefix-chains` 及独立 `random.Random(861307)` 的 2,048 个 96 字节随机词执行真实的 handoff、receive、逐字节恢复和（可建图时）再编码字节等价检查。按每份输入三轮产物的最大长度对照 768、59000、8000、218000 字节上限判定，三轮均须实际验收并恢复；随机词表的 217,092 字节 MLR1 必须先在冻结 `encode` 上触发 `graph-budget`，再由交接完整恢复。
