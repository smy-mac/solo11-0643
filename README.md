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

`files.publish` 的封装与恢复走 `minimal_lexicon_dag.compact` 的扁平数组引擎：构建器以 `array`/`bytearray` 保存驻留状态、边和签名表，按后序编号直接写出冻结字节，不再同时保留重编号后的第二张对象图；回读校验分别用紧凑 MLD1 验证恢复哈希和原始 MLR1 语法/摘要/计数。`core.RawBuilder`、`core.PackLoader` 仍是查询 CLI 与库 API 使用的参考对象图，二者的诊断顺序和偏移与紧凑引擎逐路一致（`tests/test_offline_regression.py` 对全部前缀、指定坏向量和重算校验图向量做了对照）。

文件发布依赖由调用者控制的本地父目录、稳定输入、文件系统原子替换及文件和目录 fsync。输出拒绝符号链接、非普通文件及同输入 inode。编码先重载暂存、恢复并核对原输入摘要和计数，解码用原始读取器复验暂存长度、摘要和计数。暂存核验、同步后才替换目标，最后同步父目录。替换前失败保留原目标。下次持锁时可回收归属明确的残留。若收到 `publication-unconfirmed`，用 `verify` 或独立 MLR1 读取和摘要检查当前目标。要确认断电后的目录持久性，还需文件系统支持目录同步并重新同步父目录。

## 离线验收

```sh
python3 -B -m unittest discover -s tests -v
python3 -B tools/verify_baseline.py
python3 -B tools/verify_baseline.py --report-dir /tmp/mld-report
```

验证工具在临时区编译检查并运行测试。测试包含手算黄金字节、独立词数组和朴素 trie、重算校验的非法制品、短 I/O 和真实发布子进程的强杀及重跑。固定负载以两个直接子进程并发执行，每轮六个完整制品组。一次预热、三次实测，以放行至最后完成查询的墙钟时长计算吞吐。RSS 由 `wait4` 对确切工作 PID 取生命周期峰值，报告实测进程中的最大单值。末行 JSON 内嵌全量测试 stdout/stderr，`--report-dir` 另存报告、摘要及测试日志。

`tests/test_offline_regression.py` 随既有 `unittest discover -s tests` 运行，覆盖种子 861307 的 `low-reuse`（MLR1 58,241 字节、冻结 MLD1 415,284 字节）逐字节交接、空词表与恰好 65536 词限额、共享后缀/词为前缀/零与最大 u64 载荷、四个指定坏向量在任意切分下的类别与零基偏移、读回词或载荷变化拒发、各类失败旧目标逐字节保留、单暂存文件 ≤16 MiB 以及进程内 tracemalloc 峰值上界。

内存对照工具 `tools/measure_memory.py` 按工位协议运行：同一种子 MLR1 与同一份冻结 MLD1、普通文件、8192 字节读取块、每轮单工作进程、导入/准备/打开在计量前完成，`tracemalloc` 从进入 `files.publish` 前测到成功返回（含暂存、读回校验与同步）；每版本每方向预热一次后交替新进程、新工作目录实测三次，取三次最大峰值，提交版每方向须 ≤ 冻结版同方向最大值的 65%。

```sh
python3 -B tools/measure_memory.py --frozen-root /tmp/mld-frozen \
    --report /tmp/mld-memory-report.json
```

其中 `/tmp/mld-frozen` 为基线提交 `3d7108f` 的独立 `git worktree`。当前紧凑实现的实测比值约为封装 0.36、恢复 0.32。
