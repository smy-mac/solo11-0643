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
```

`-` 代表单个 stdin 输入流，输出文件由 `-o` 指定。查词返回 `found` 和命中时的 `payload`。前缀返回 `records` 和 `more`，最多 1024 条。序号从零开始。写入及验证返回词数、状态数、边数、词字节数和制品尾摘要。写入还返回输出摘要，MLD1 使用其尾摘要，MLR1 使用整个原始流 SHA-256。错误以非零状态退出，stderr JSON 包含 `error` 和适用时的零基 `offset`。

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

## 边界和文件发布

硬限为 65536 词、每词与最长路径各 256、总词字节 8 MiB、131072 状态、262144 边、正文 12 MiB、单输入或输出 16 MiB。单次 I/O 块至多 64 KiB。构建按输入顺序关闭已离开公共前缀的分支，只保存活动路径、驻留状态和序列化元数据。加载逐状态验证，只保存目录、图和有界工作区。构建工作量随输入字节、出边和驻留状态增长，加载随制品大小增长，恢复随恢复记录总字节增长。点查每经过一个状态用二分匹配标签，前缀仅访问指定子图上的路径并前瞻一条，select 根据计数跳过整支。内存包括 Python 对象开销和重新编号时的图元数据。私有磁盘暂存每操作只有一个至多 16 MiB 的文件。合作进程对同目标持有非阻塞锁，零字节锁文件持久保留。

文件发布依赖由调用者控制的本地父目录、稳定输入、文件系统原子替换及文件和目录 fsync。输出拒绝符号链接、非普通文件及同输入 inode。编码先重载暂存、恢复并核对原输入摘要和计数，解码用原始读取器复验暂存长度、摘要和计数。暂存核验、同步后才替换目标，最后同步父目录。替换前失败保留原目标。下次持锁时可回收归属明确的残留。若收到 `publication-unconfirmed`，用 `verify` 或独立 MLR1 读取和摘要检查当前目标。要确认断电后的目录持久性，还需文件系统支持目录同步并重新同步父目录。

## 分片发行（MLC1 目录 + MLD1 分片）

当一份完整 MLD1 超过工位的单片上限（硬上限每片完整文件 **131,072 字节**）或整份建图会触发状态预算时，可把一份有序 MLR1 制作成可分别移交的发行目录：

```sh
python3 -B -m minimal_lexicon_dag release-produce words.mlr -o release/
python3 -B -m minimal_lexicon_dag release-info    release/catalog.mlc
python3 -B -m minimal_lexicon_dag release-verify   release/catalog.mlc
python3 -B -m minimal_lexicon_dag release-lookup   release/catalog.mlc 6162
python3 -B -m minimal_lexicon_dag release-select   release/catalog.mlc 0
python3 -B tools/catalog_tool.py dump release/catalog.mlc   # 仅用标准库的独立目录读取器
```

发行目录含 `catalog.mlc`（MLC1 格式：全量词数、源 MLR1 摘要、每片身份 SHA-256、字节长度、全局起始序号/词数、首尾词与段记录哈希）和 `shards/<name>.mld`。**每个分片都是现有 `verify`/`decode` 能独立接受的规范 MLD1**，承载原词表连续且互不重叠的词段；按目录顺序解码各片记录拼接与原 MLR1 字节完全相同。空词表交付为零片目录；任意字节词、零载荷与 `2^64-1` 载荷均保留。

工位从可信渠道取得目录字节，装载目录不打开分片；调用方按需提供某一片的顺序字节流。查词按目录边界二分路由，**单次请求最多打开一个分片**；目录足以判定的未命中和序号越界不打开任何分片。分片读取请求每次 ≤ 64 KiB，单次调阅实际取字节合计 ≤ 131,073（含一个字节的超限尾部确认）。分片只有在身份、长度、EOF、完整 MLD1 校验、词段边界与词数全部一致后才出结果；缺片、截断、尾垃圾、被另一份合法 MLD1 替换、外层校验正确但图结构非法时返回 `unavailable`（CLI 退出码 4），与确定的 `absent` 区分，且不影响其他分片继续服务。

```python
from minimal_lexicon_dag import load_catalog, ReleaseView, DirectoryShardOpener, FetchMeter

catalog = load_catalog(open('release/catalog.mlc', 'rb').read())   # 可信渠道字节
view = ReleaseView(catalog, DirectoryShardOpener('release'))      # 构造时不打开分片
meter = FetchMeter()
outcome = view.lookup(b'ab', meter)          # status: found / absent / unavailable
if outcome.found:
    print(outcome.payload, outcome.shard, meter.bytes_read)
row = view.select(0, meter)                 # 全词表零基序号 -> (word, payload)
```

制片先完整顺序读入并确认源 MLR1 合法结束（支持只能短读的流，切分结果与读取分块无关），再逐片构建、写入、读回校验；目录最后原子发布，是提交标记。源流尾部残缺或分片写入失败时，既有发行目录仍可使用。完整格式说明见 [`docs/release-format.md`](docs/release-format.md)，离线回归见 `tools/verify_shards.py`。

## 离线验收

```sh
python3 -B -m unittest discover -s tests -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_baseline.py --report-dir /tmp/mld-report
python3 -B tools/verify_shards.py --work-dir /tmp/mld-shard-work --report-dir /tmp/mld-shard-report
```

验证工具在临时区编译检查并运行测试。测试包含手算黄金字节、独立词数组和朴素 trie、重算校验的非法制品、短 I/O 和真实发布子进程的强杀及重跑。固定负载以两个直接子进程并发执行，每轮六个完整制品组。一次预热、三次实测，以放行至最后完成查询的墙钟时长计算吞吐。RSS 由 `wait4` 对确切工作 PID 取生命周期峰值，报告实测进程中的最大单值。末行 JSON 内嵌全量测试 stdout/stderr，`--report-dir` 另存报告、摘要及测试日志。
