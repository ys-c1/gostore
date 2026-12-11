# 多数派落盘提交 —— 事故修复与验收报告

## 1. 题面事故

> 五副本集群里只有两副本落盘就被判定提交，随后这两副本同时故障，1200 条记录丢失。
>
> 验收：只在多数派落盘后提交、丢失为 0、判定耗时 5 毫秒以内、常驻内存 16MB 以内；
> 并发提交观测到的索引一致，副本数恰好过半这一边界上不退化。

## 2. 根因

旧 `internal/commit.MatchIndex` 的判定有两处实质性错误：

```go
best := -1
for _, e := range entries {
    if e.OnDisk && e.Index > best { best = e.Index } // 只取“所有副本里出现过的最大落盘索引”
}
if len(entries) < majority { return -1 }              // 比的是“条目总数”，不是“持票副本数”
return best
```

- **把单副本高水位当成多数派结果**：只要有一个副本 fsync 到 1200，返回值就是 1200；
  它从不统计“有多少个副本的落盘水位覆盖该索引”。
- **门槛口径错位**：`len(entries) < majority` 比较的是切片长度（副本/条目数），
  与“多少副本已落盘”无关。事故形态等价于把五副本的多数派门槛错写成 `n/2 = 2`
  （整数除法漏掉 `+1`）：`durable=[1200,1200,0,0,0]` 在错误门槛 2 下判定提交 1200，
  在正确门槛 `quorum.Quorum(5)=3` 下提交水位为 0。

于是 1200 条记录只在 r0、r1 两个副本上真实落盘即向客户端确认；r0、r1 同时故障
（磁盘一并损毁）后，r2/r3/r4 从未持有这些记录，1200 条全部丢失。

## 3. 修复设计

### 3.1 判定核心（`internal/commit`，纯函数、无 IO）

- `DurableCommitIndex(durable []int, majority int) int`：`durable[r]` 是副本 r
  **已 fsync 的最大连续索引**。连续前缀语义下，索引 i 达到多数派等价于
  “至少 majority 个水位 ≥ i”，因此把水位升序后取第 `len-majority` 个
  （第 majority 大）即正确提交索引；值为 0 表示尚无索引达标。
- `MatchIndex(entries []Entry, majority int) int`：改为对每个候选索引统计
  `OnDisk && Index>=候选` 的副本票数，取满足 `votes>=majority` 的最大候选；
  `OnDisk=false` 的内存水位不计票。
- `CanCommit(replicated, majority, termMatches)` 保留并明确任期防护
  （`majority<=0` 或任期不符一律拒绝）。
- 多数派门槛统一使用 `internal/quorum.Quorum(n)=n/2+1`：`Quorum(5)=3`、
  `Quorum(4)=3`、`Quorum(3)=2`，奇偶副本同一判据。

### 3.2 真实磁盘复制集群（新增 `internal/duracluster`）

这不是测试里另写的一份判定，而是验收驱动与 CLI 演示共同调用的生产路径：

- `wal.go`：每个副本独立 `wal.log`，帧格式 `[u32 长度][u64 索引][u64 任期][载荷]`，
  每条记录 `Write` 后立即 `Sync`（真实 fsync）；`Replay` 解析全部完整帧并识别
  尾部半帧（`ErrTornTail`）；`Destroy` 删除文件模拟磁盘损毁。
- `cluster.go`：
  - `Propose` 分配连续索引并写领导 r0 的 WAL；`Submit` 串行化
    “分配索引 → 领导落盘 → 复制到存活副本 → 结算”，保证并发客户端拿到的索引与
    各副本 WAL 帧序严格一致（领导对提案的全序处理）。
  - `PersistOn(r, rec)` 是副本落盘应答的唯一入口：fsync 成功才推进该副本水位，
    随后调用唯一的判定函数 `commit.DurableCommitIndex` 重算提交水位，
    并统计生产判定的次数与最大耗时。
  - `Crash(r, destroyData)` / `Restart(r)` / `ReplayReplica(r)` 覆盖进程故障、
    毁盘、重启重放；`RecoverFromSurvivors` 从存活副本 WAL 重建
    `index→Record` 并逐条比对任期与载荷。

### 3.3 验收驱动与脚本

- `cmd/commitcheck`：8 道量化门禁，输出 `reports/commit/accept.json` 与
  `summary.json`，任一门失败退出码 1。
- `scripts/verify.sh`：gofmt → vet → `go test ./...` → 核心包 `-race -count=2`
  → 构建精简二进制 → `go run ./cmd/store commit` 冒烟 → 运行驱动 → 读 summary 判定。
- `cmd/store commit`：仓库自带 CLI 的 1200 条事故口径现场演示。

## 4. 验收结果（本机规范运行，2026-12-12 03:53 +08:00）

环境：Go go1.26.8 linux/amd64 · 13th Gen Intel Core i7-13620H · 16 核 ·
`go build -trimpath -ldflags="-s -w"` 精简二进制。完整日志：
`reports/commit/verify.log`、`reports/commit/go-test-all.log`、
`reports/commit/go-test-core-race.log`；结构化证据：`reports/commit/accept.json`
（生成时间 2026-12-12T03:53:13+08:00，8 门禁 `overall_pass=true`）。

| # | 验收口径 | 门禁 | 实测 | 结论 |
|---|---------|------|------|------|
| 1 | 只在多数派落盘后提交 | 2/5 时 commit=0；恰好 3/5 逐条推进到 1200 | 阶段一水位 `[1200 1200 0 0 0]`，commitIndex=0、提前提交 0 次；r2 补齐后 1200/1200 步全部等于该索引，最终 commit=1200，门槛 q=3 | ✅ |
| 2 | 丢失为 0（题面时间线） | r0/r1 双故障并毁盘后从 r2 恢复 1200/1200 | 恢复 1200/1200，missing=0，mismatch=0；存活副本帧数 `{r2:1200, r3:0, r4:0}` | ✅ |
| 3 | 判定耗时 ≤ 5ms | 30000 次纯判定 p99/max ≤ 5ms | p50=35ns，p99=68ns，p999=2.53µs，**max=29.7µs**（余量约 170 倍）；同一时间线生产路径 3601 次判定 max=30.0µs；`internal/commit` 单测 5000 次判定 max 7.3µs（`go test -v` 实测） | ✅ |
| 4 | 常驻内存 ≤ 16MB | 驱动二进制 `/proc/self/status` VmHWM ≤ 16MiB | **VmHWM=8.31MiB**，VmRSS=4.48MiB，HeapAlloc=0.39MiB，HeapSys=11.38MiB。驱动另连续 3 次复跑 VmHWM=7.93/8.05/8.18MiB、判定 max 14~87µs，均通过 | ✅ |
| 5 | 并发提交索引一致 | 16 生产者 ×75=1200，索引恰为 1..1200；观测无倒退；五副本 WAL 一致 | 不同索引 1200/1200，重复/空洞=0；观察者采样 9999 次终值 1200、倒退 0；五副本 WAL 各 1200 帧且逐索引载荷一致；`-race -count=2` 通过；并发用例单独 `-count=20` 与 `-race -count=5` 稳定通过；全仓库 `go test -race ./...` 零 DATA RACE | ✅ |
| 6 | 恰好过半边界不退化 | n=1..9 的 q-1/q/q+1 矩阵（25 个有效组合）；n=5 精确 3 票延迟不退化 | 25 个组合全部符合：q-1 不提交、恰好 q 提交 100、q+1 同；偶数 n=4 的恰好一半 2 票正确判为不达标（q=3）；n=5 精确 3 票 2000 次判定 max=3.38µs | ✅ |
| 7 | 事故基线可复现（有效性对照） | 旧门槛 n/2=2 下同一时间线必须复现 1200 丢失 | 旧规则误提交=1200/1200；r0/r1 毁盘后恢复=0，丢失=1200。证明验收能区分修复前后，不是“只跑绿路径” | ✅ |
| 8 | 任意两副本故障 | 五副本全落盘后崩溃并销毁 r1、r3，从 r0/r2/r4 恢复 | 恢复 1200/1200，missing=0，mismatch=0，帧数 `{r0:1200,r2:1200,r4:1200}` | ✅ |

`scripts/verify.sh` 端到端退出码 0，末尾 `summary.json`：`overall_pass = True`，
8 道门禁全部 `PASS`。`make test`（`go test ./...`）全仓库 44 个包通过。

## 5. 复现方式

```bash
# 一键：gofmt + vet + 全量测试 + 核心 race + 构建驱动 + 8 门禁 + JSON 报告
bash scripts/verify.sh
# 或
make acceptance

# 仅跑全仓库测试
make test

# 仅跑题面事故现场演示（1200 条，真实 WAL/fsync）
go run ./cmd/store commit

# 单独运行量化驱动（报告写到 reports/commit/）
go build -trimpath -ldflags="-s -w" -o bin/commitcheck ./cmd/commitcheck
./bin/commitcheck -report reports/commit/accept.json
```

## 6. 交付文件

| 文件 | 说明 |
|------|------|
| `internal/commit/commit.go` | 修复后的多数派落盘提交判定（`DurableCommitIndex`/正确的 `MatchIndex`/`CanCommit`） |
| `internal/commit/commit_test.go` | 修正旧的错误断言，新增事故形状、边界矩阵、入参不变性、5ms 耗时门禁与 Benchmark |
| `internal/duracluster/wal.go` | 带帧头、fsync、半帧检测、销毁的真实 WAL |
| `internal/duracluster/cluster.go` | 五副本集群：索引分配、复制落盘、多数派提交、故障/重启/恢复核对 |
| `internal/duracluster/cluster_test.go` | 事故时间线零丢失、旧基线复现、1200 并发索引一致、n=3..6 实盘边界、崩溃容错、重启重放、WAL 帧 |
| `cmd/commitcheck/main.go` | 8 道量化验收驱动，输出 `accept.json`/`summary.json` |
| `cmd/store/main.go` | 新增 `commit` 子命令现场演示 |
| `scripts/verify.sh`、`Makefile`、`.gitignore` | 一键验收入口、`make acceptance`、忽略 `bin/` |
| `reports/commit/` | 本次规范运行的 JSON 报告与全部日志 |

## 7. 范围与诚实声明

- 本仓库是模块级一致性骨架（无网络 RPC、无真实选举）。`duracluster` 以**进程内真实文件
  WAL + 真实 fsync + 真实文件删除/重放**确定性地建模“复制—落盘—多数派提交—故障恢复”
  这一事故链路；提交判定核心是生产代码，验收驱动与 CLI 都调用它，不存在测试内另写的
  判定副本（旧规则仅作为显式标注的对照模型出现在驱动/测试中，用于复现事故）。
- 5ms 门禁测量的是**提交判定本身**（纯计数/排序，不含 fsync 与网络），与题面
  “判定耗时”口径一致；fsync 端到端耗时在本机为亚毫秒~毫秒级，未计入该门禁。
- 内存口径为验收驱动精简二进制在完整场景后的 `/proc/self/status` VmHWM 峰值；
  Go 测试进程因含 testing 框架不采用该口径。
- 所有数字均来自本机实际运行，日志与 JSON 报告保存在 `reports/commit/`，可按第 5 节复跑核对。
