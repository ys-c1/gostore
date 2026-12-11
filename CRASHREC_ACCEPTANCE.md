# 崩溃恢复（internal/crashrec）验收报告

- 题目：崩溃恢复把未提交的 1200 条日志当作已提交保留，重启后读到不存在的数据。
- 验收口径：只保留到最后一个已提交索引；多余条目为 0；恢复耗时 2 秒以内；
  常驻内存 16MB 以内；并发恢复观测到的索引一致；全部未提交边界不退化。
- 基线：`ys-c1/gostore@85a4c4c`（detached HEAD），Go `go1.26.8 linux/amd64`，
  `13th Gen Intel(R) Core(TM) i7-13620H`，16 核，WSL2 Ubuntu-26.04。
- 一键验收：`bash scripts/verify.sh`（gofmt → vet → 全仓库 `go test ./...`
  → crashrec `-race` → 量化门禁程序），退出码 0 即全部硬门通过。
- 机器可读证据：`reports/crashrec/accept.json`、完整输出 `reports/crashrec/verify.log`。

## 事故根因与修复

基线 `internal/crashrec` 只有 `Keep([]Entry)` / `TruncateTail([]Entry)` 两个纯判定
和一个 4 条目的单元测试，仓库里没有落盘日志，也没有重启后的恢复链路。提交边界只存在于
调用方传入的 `Committed` 字段上；一旦恢复路径把追加过的条目一律保留（或把未提交尾
当成已提交），1200 条未提交日志就会留在日志里，重启后状态机据此读出从未提交过的键值，
也就是题面说的“不存在的数据”。

修复没有改动原有 `Entry`、`Keep`、`TruncateTail` 的语义和原测试，而是在同一包内补齐
可运行的 WAL 恢复链路（`internal/crashrec/wal.go`）：

| 环节 | 实现 | 对应验收口径 |
|---|---|---|
| 落盘帧格式 | `GSWL` 魔数 + 小端长度 + kind/flags/index + CRC32-IEEE + 长度前缀负载；每帧一次 `Write` 写完，`WAL.Append` 互斥串行 | 重启后可重新解析；并发追加帧不交错 |
| 提交边界 | 帧标志位持久化 `Entry.Committed`；恢复第一遍流式扫描，用与 `Keep` 完全相同的规则取最大已提交索引及其帧尾偏移 `bestEnd` | 只保留到最后一个已提交索引 |
| 物理截断 | 第二遍计数后 `f.Truncate(bestEnd)` + `Sync` + 同步目录；未提交完整帧、写一半的撕裂帧都在截断点之后被删除 | 多余条目为 0；重启读不到幻影数据 |
| 有界内存 | `bufio.Reader` 固定 32KiB 缓冲，逐帧分配、逐帧校验，从不 `ReadAll`；单帧负载上限 1MiB 防损坏长度字段打爆内存 | 常驻内存 16MB 以内 |
| 耗时 | 两遍顺序扫描 + 一次截断，O(日志字节)，无排序、无全量载入 | 恢复 2 秒以内（实测亚毫秒~十几毫秒） |
| 并发一致 | 同一目录的恢复走 keyed mutex 串行；`Coordinator` 用 `sync.Once` 让并发调用者拿到同一个 `*Report`；`WAL.Recover` 与 Append/Close 互斥 | 并发恢复观测到的索引一致 |
| 边界 | 无 WAL 文件、空文件、1200 条全部未提交（截到 0、`LastCommitted=-1`）、5 万条全未提交、尾部撕裂帧 | 全部未提交这一边界不退化 |
| 幂等 | 恢复后再次 `RecoverDir` 得到同一索引、`Dropped=0` | 反复重启稳定 |

## 实测结果（`cmd/crashrecverify`，2026-12-12 03:32 运行）

量化程序构造 1000 条已提交前缀（键 `key-000001..key-001000`，64B 值）加恰好
1200 条未提交尾（索引 1001..2200），并在重启后逐条对账。`reports/crashrec/accept.json`
中 10 个 gate 全部 `pass=true`，进程退出码 0：

| 题面硬门 | 阈值 | 实测 | 结论 |
|---|---:|---:|---|
| 最后已提交索引 | = 1000 | `LastCommitted=1000` | 通过 |
| 多余条目 | 0 | 截断 `Dropped=1200`、`Kept=1000`；重扫条目数 1000，越界/未提交残留 0 | 通过 |
| 重启后数据 | 无不存在数据 | 1000 条已提交键值逐条一致；1200 个未提交键全部不可见 | 通过 |
| 恢复耗时（事故量） | ≤ 2s | **780 µs**（测试内另一次 637 µs / 489 µs） | 通过，约 2500 倍余量 |
| 常驻内存 | ≤ 16 MiB | 独立量化进程 `VmRSS=8.19 MiB`、`VmHWM=8.60 MiB`、`HeapAlloc=0.37 MiB` | 通过 |
| 并发恢复索引一致 | 所有观察者相同 | 32 路并发经 `Coordinator` 全部观测 `LastCommitted=1000` 且拿到同一 Report 指针，墙钟 532 µs；另 16 路直接 `RecoverDir` 索引全部 1000 | 通过 |
| 全部未提交边界 | 不退化 | 1200 条全未提交：`LastCommitted=-1`、`Dropped=1200`、文件截为 0、重扫 0 条，耗时 940 µs | 通过 |
| 压力边界（加测） | 2s / 16MiB | 1000 已提交 + 50000 未提交（8.17 MiB 日志）恢复 14.2 ms，丢弃 50000；测试进程 `VmHWM≈10.0 MiB` | 通过 |
| 撕裂尾（单测） | 崩溃中途写坏 | 500 提交 + 1200 未提交后追加半截帧：识别 `TornTail=true`，保留 500、丢弃 1200，重扫恰 500 条 | 通过 |
| 竞态 | 无 data race | `go test -race -count=1 ./internal/crashrec` ok 2.50s；`-count=3` ok 5.27s | 通过 |

全仓库 `go test -count=1 ./...`（43 个包，含原有 41 个模块）全部通过；
`gofmt -l` 与 `go vet ./...` 干净；新增代码只在 `internal/crashrec` 与
`cmd/crashrecverify`，未改动其它模块行为。

## 测试布局

- `internal/crashrec/crashrec.go`：原有 `Entry` / `Keep` / `TruncateTail` 与原测试
  语义不变，新增一个等价便捷入口 `Recover(es) (lastCommitted, dropped)`。
- `internal/crashrec/wal.go`：帧编解码、流式扫描、`WAL`、`RecoverDir`、
  `Coordinator`、`Report`、`ReadAll` / `ScanDir`。
- `internal/crashrec/crashrec_test.go`：题面原有测试，保持通过。
- `internal/crashrec/wal_test.go`：帧往返（含二进制/ NUL 负载）、截断与重启对账、
  全未提交、空/缺失日志、撕裂尾、16×100 并发追加帧完整性、并发恢复一致性。
- `internal/crashrec/acceptance_test.go`：`TestAcceptance_Gate1..Gate6` 把题面六条
  验收口径固化为 Go 测试，事故量与阈值（1200 / 2s / 16MiB）写死在常量里。
- `cmd/crashrecverify/main.go`：独立量化门禁，输出 JSON 报告，硬门失败退出 1。
- `scripts/verify.sh`：评分/复现可直接调用的一键验收。

## 复现命令

```bash
bash scripts/verify.sh                 # 全量验收（约 10s，含 -race）
go test -v -run TestAcceptance ./internal/crashrec/
go test -race -count=3 ./internal/crashrec/
go build -trimpath -o bin/crashrecverify ./cmd/crashrecverify
./bin/crashrecverify -report reports/crashrec/accept.json
```

## 设计取舍

提交状态用帧内持久化标志表达，与基线 `Entry.Committed` 模型一一对应，没有再引入
独立的提交标记文件或第二套机制，恢复判定直接复用 `Keep` 的规则，避免“内存判定”和
“磁盘判定”各说一套。截断采用就地 `Truncate` + fsync 而不是重写整个文件：恢复路径
两遍顺序扫描的内存占用与日志大小无关，事故规模（1200 条）下耗时亚毫秒；即使放大到
5 万尾、8 MiB 日志也只有十几毫秒。内存硬门在最小依赖的独立命令里用 `/proc/self/status`
的 `VmHWM` 把关（8.6 MiB），`go test` 二进制因含 testing 框架峰值约 10 MiB，同样低于
16 MiB，但测试内只对堆增量做结构性断言，进程 RSS 硬门交给独立命令，避免测试框架自身
的基线造成误判。
