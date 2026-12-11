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
# 词尾工位：把 MLD1 转成键为源词逐字节倒序的标准 MLD1（键按无符号字节序排列）
python3 -B -m minimal_lexicon_dag reverse words.mld -o words-rev.mld
# 对发布件做原方向词尾查询（参数为词尾的十六进制，空串匹配全部）
python3 -B -m minimal_lexicon_dag suffix words-rev.mld 00ff --limit 16
```

`-` 代表单个 stdin 输入流，输出文件由 `-o` 指定。查词返回 `found` 和命中时的 `payload`。前缀/词尾返回 `records` 和 `more`，最多 1024 条；词尾清单顺序以制品中的键序为准，记录里的 `word` 已还原为原方向完整词。序号从零开始。写入及验证返回词数、状态数、边数、词字节数和制品尾摘要。写入还返回输出摘要，MLD1 使用其尾摘要，MLR1 使用整个原始流 SHA-256。错误以非零状态退出，stderr JSON 包含 `error` 和适用时的零基 `offset`。`reverse` 的别名有 `reverse-pack`、`reverse-encode`、`reverse-keys`、`suffix-pack`、`make-suffix`、`suffix-build`；`suffix` 查询的别名有 `suffix-query`、`query-suffix`，且 `suffix 源.mld -o 目标.mld` 这一形式同样执行制片转换。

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

词尾工位拿到 `reverse` 发布的制品后，只需打开一次即可反复查询，无需原始词典：

```python
from minimal_lexicon_dag import SuffixQuery, produce_reverse

# 制片：源 MLD1 -> 倒序键的标准 MLD1（沿用同一套本地发布约定）
with open('words.mld', 'rb') as source:
    produce_reverse(source, 'words-rev.mld')

# 查询装载会完整验收并确认真实 EOF；坏制品在实例交付前抛错
query = SuffixQuery.open('words-rev.mld')
records, more = query.suffix(b'\x00\xff', limit=16)  # 0..256 字节词尾，1..1024 上限
for original_word, payload in records:
    print(original_word.hex(), payload)
# records 是原方向完整词与载荷，顺序为制品键序；more 表示页外还有匹配
```

`SuffixQuery.suffix(suffix, limit=1024)` 接受零至 256 字节词尾（空词尾匹配全部；词本身等于词尾也计入），每次最多持有 `limit` 条完整记录加一条前瞻匹配。底层把词尾 `s` 转为制品前缀 `s[::-1]` 走已验证图的键序遍历，再把命中键倒回原方向。打开失败不会返回实例，已打开的其他 `SuffixQuery` 实例持有独立图，可继续查询。`SuffixQuery.open` 也接受二进制流；`SuffixIndex`、`SuffixReader`、`open_suffix`、`load_suffix` 是等价入口。

`reverse` 先以与 `verify` 完全相同的 `PackLoader` 路径验收源 MLD1（错误类别与从流起点的零基偏移一致，且与短读切分无关；每次读取至多 64 KiB 并确认 EOF），再从已验证图按键序恢复源词，逐字节倒序、保留载荷，用紧凑类型数组 trie 完成字典序排序（不把 8 MiB 词表物化成 Python `bytes` 列表），最后把排序后的独立词表送入**冻结版** `RawBuilder`/`write_pack`，因此制品字节与冻结 `encode` 对该倒序词表的结果逐字节相同。空词典、零载荷、`2^64-1` 载荷和全部字节值均保留。源与结果分别适用 v1 限额；合法源的倒序结果超出状态/边/正文/流等限额时，命令以 `result-budget` 明确报告结果超限（例如 96 个 `ff` 加序号 0..2047 两字节大端的 2048 词源制品可正常封装，倒序后约需 19.9 万状态，超过 131072 上限）。转换不创建额外数据文件；发布只使用约定的单个 `.mld-<tag>.stage` 暂存文件（≤16 MiB），输入拒收、结果超限、写入失败或替换前中断时旧目标逐字节保留，修正后重跑同一路径即可被新的 `SuffixQuery` 打开。

固定资源验收样本为 32768 词：词 `i` 是序号 `i` 的两字节大端表示加 254 个 `0x80`，载荷全零，累计词字节恰为 8 MiB；冻结版生成的源制品与倒序字节对照分别为 3901 和 4027 字节。运行 `python3 -B tools/measure_suffix.py`（默认预热一次、新进程新目录实测三次，`--rounds 1 --no-warmup` 可用于快速回归）会在计量区间外准备两份对照，用 `tools/trace_reverse.py` 以 `tracemalloc` 记录每个制片进程从启动到发布返回的 Python 分配峰值，并逐轮核对发布字节及空词尾、多页词尾、无匹配词尾三类查询（独立词表核对）；峰值上限 6 MiB，报告可经 `--report-dir` 保存。

库也支持 `feed(bytes_like)` 后调用 `finish()` 来确认 EOF。`read(source, chunk_size)` 接受返回字节的同步源，空字节表示 EOF。接收器返回实际接收的字节数。短写会续写，零进度会报错。`PackLoader(sink)` 在完整验证及确认 EOF 后才调用接收器输出 MLR1。`Graph.restore(sink)` 可从已经验证的图直接恢复。每个解析器用于一个流，错误终止该实例，`reset(sink=None)` 重置状态并重新绑定接收器。图可以被多个查询迭代器复用。同步源和接收器应自行约束其阻塞时间。CLI 为整条命令设 90 秒期限，受操作系统是否能中断底层 I/O 影响。

## 二进制格式 v1

所有定宽字段是无符号小端整数。

- **MLR1** 为 `MLR1` 魔数及零条或多条记录。记录由 `u16` 词长、词字节和 `u64` 载荷组成。EOF 位于记录边界。
- **MLD1** 为 `MLD1` 魔数、`u32 S` 状态数、`u32 E` 总边数、`u32 B` 正文字节数、`S+1` 个 `u32` 目录偏移、`u32` CRC32、`B` 字节正文和 32 字节 SHA-256。CRC32 覆盖魔数至目录结尾，SHA-256 覆盖魔数至正文结尾并包含 CRC32。首偏移为零，末偏移为 `B`，中间严格递增。状态 `i` 占正文中 `[目录[i], 目录[i+1])`。
- 每个状态依次是一个 `u8` 终结标志、ULEB128 后缀词数、ULEB128 出度，以及终结时的 ULEB128 载荷。每条边是 ULEB128 标签正差和 ULEB128 目标 ID。标志只取 0 或 1。标签基准在每个状态从 −1 开始，累加后最多 255。ULEB128 必须最短，至多十字节，第十字节只允许最低位且禁止续位。各字段受其实际值域和当前状态末偏移限制。
- 目标 ID 须小于源 ID。根为 `S−1`，不能终结。每个状态均须可达，可通过零条或多条边到达终结状态，空词表的独根除外。词数等于终结贡献加每条出边目标词数。后缀词长之和按边累加目标词长之和与目标词数，终结贡献零。完整签名由终结载荷和有序标签、目标组成，非终结用独立标识。根按标签升序深度优先遍历，状态第一次完成时依次获得 ID。

诊断顺序为魔数和头部预算、目录区间、目录 CRC、按 ID 的状态字段和自底向上的语义、全图可达性与后序、尾摘要、真实 EOF。已确认的结构错误优先返回。读取合法结构所需的字节短缺时定位物理 EOF，尾垃圾定位首个额外字节。局部错误定位字段或状态末界。

## 边界和文件发布

硬限为 65536 词、每词与最长路径各 256、总词字节 8 MiB、131072 状态、262144 边、正文 12 MiB、单输入或输出 16 MiB。单次 I/O 块至多 64 KiB。构建按输入顺序关闭已离开公共前缀的分支，只保存活动路径、驻留状态和序列化元数据。加载逐状态验证，只保存目录、图和有界工作区。构建工作量随输入字节、出边和驻留状态增长，加载随制品大小增长，恢复随恢复记录总字节增长。点查每经过一个状态用二分匹配标签，前缀仅访问指定子图上的路径并前瞻一条，select 根据计数跳过整支。内存包括 Python 对象开销和重新编号时的图元数据。私有磁盘暂存每操作只有一个至多 16 MiB 的文件。合作进程对同目标持有非阻塞锁，零字节锁文件持久保留。

文件发布依赖由调用者控制的本地父目录、稳定输入、文件系统原子替换及文件和目录 fsync。输出拒绝符号链接、非普通文件及同输入 inode。编码先重载暂存、恢复并核对原输入摘要和计数，解码用原始读取器复验暂存长度、摘要和计数。暂存核验、同步后才替换目标，最后同步父目录。替换前失败保留原目标。下次持锁时可回收归属明确的残留。若收到 `publication-unconfirmed`，用 `verify` 或独立 MLR1 读取和摘要检查当前目标。要确认断电后的目录持久性，还需文件系统支持目录同步并重新同步父目录。

## 离线验收

```sh
python3 -B -m unittest discover -s tests -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_baseline.py --report-dir /tmp/mld-report
```

验证工具在临时区编译检查并运行测试。测试包含手算黄金字节、独立词数组和朴素 trie、重算校验的非法制品、短 I/O 和真实发布子进程的强杀及重跑。`tests/test_suffix.py` 随同一套件运行，覆盖倒序制品与冻结编码的逐字节一致、独立词表词尾核对（共享状态、一词恰为另一词词尾、分页边界）、84 字节黄金制品的三类诊断及单字节流、`reverse` 的同文件/争用/强杀恢复/失败保目标/失败后重发布、坏制品拒发实例与多实例隔离，以及 `tools/measure_suffix.py` 的单轮资源协议。固定负载以两个直接子进程并发执行，每轮六个完整制品组。一次预热、三次实测，以放行至最后完成查询的墙钟时长计算吞吐。RSS 由 `wait4` 对确切工作 PID 取生命周期峰值，报告实测进程中的最大单值。末行 JSON 内嵌全量测试 stdout/stderr，`--report-dir` 另存报告、摘要及测试日志。词尾制片的独立内存验收见上文 `tools/measure_suffix.py`（`tracemalloc` 峰值 ≤ 6 MiB、32768 词固定样本、3901/4027 字节对照）。
