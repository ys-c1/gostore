# 批量管道（internal/pipe）验收报告

- 任务：进程运行中批量管道积压 8000 条时仍一次全取，下游被打满，超时 300 次。
- 基线：`ys-c1/gostore@85a4c4c`（detached HEAD），Go `go1.26.8 linux/amd64`，
  CPU `13th Gen Intel(R) Core(TM) i7-13620H`，`GOMAXPROCS=16`。
- 一键验收：`bash scripts/verify.sh`（gofmt → vet → 全仓库测试 → pipe 竞态测试
  → 量化验收程序），退出码 0 即全部硬门通过。
- 机器可读证据：`reports/pipe/accept.json`、`reports/pipe/summary.json`、
  完整输出 `reports/pipe/verify.log`、测试日志 `reports/pipe/go-test-*.log`。

## 1. 事故根因与修复

旧 `internal/pipe` 只有无状态纯函数 `Batch(pending, max)` / `Backpressure(...)`，
仓库里没有真正运行的批量管道：调用方可以把任意积压（事故中 8000 条）作为一个批
一次性交给下游，单批远超下游在超时预算内的处理容量，于是连续 300 轮全部超时。

修复在保留并沿用 `Batch` / `Backpressure` 语义（既有 `pipe_test.go` 不变）的基础上，
新增 `internal/pipe/pipeline.go` 通用有界并发批量管道 `Pipeline[T]`：

| 机制 | 实现 | 对应验收口径 |
|---|---|---|
| 单批硬上限 | 唯一分发协程按 `len(batch) >= Config.MaxBatch` 立即成批，任何 `Process` 收到的切片长度都 `<= MaxBatch`（默认 256） | 批大小受上限约束 |
| 有界队列 + 背压 | `queue chan T` 容量 `QueueCap`（默认 4096）；`Submit` 在队列满时阻塞并响应 ctx 取消/`Close` | 常驻内存有确定上界、不无限积压 |
| 尾批不饿死 | 未满批由 `Linger`（默认 2ms，自首批到达起算最大年龄）自动冲刷；`Flush()` 立即冲刷（冲刷前先非阻塞并入已排队条目）；`Close()` 排空队列并冲刷尾批 | 积压小于批上限边界不退化 |
| 下游超时 | 每次 `Process` 用 `context.WithTimeout(BaseContext, BatchTimeout)` 包裹；`IsTimeout` 识别 `DeadlineExceeded` / `ErrDownstreamTimeout`，原子计数 `Stats.Timeouts` | 下游超时为 0（修复配置下） |
| 并发安全 | 多生产者并发 `Submit`；单分发协程成批，热路径无锁、复用批底层数组；全部测试通过 `-race` 且 `-count=20` 重复无 flake | 并发提交批大小一致、不丢不重 |
| 生命周期 | `NewPipeline` 启动、`Close` 幂等且排空等待；`Stats()` 快照 | 可嵌入常驻进程 |

## 2. 验收口径与实测结果（`cmd/pipeverify`，最近一次 `scripts/verify.sh`）

| 题面硬门 | 阈值 | 实测 | 结论 |
|---|---:|---:|---|
| 批大小受上限约束 | 任意批 ≤ 上限 | 8000 积压在 max=64/256/1000 下切分序列与 `canonicalSizes` 完全一致；报告内最大观测批 = 256；cap=32 场景 10000 批全部 = 32 | ✅ |
| 事故基线复现 | 复现 300 次超时 | 300 轮 × 8000 条一次全取，下游容量模型（单批超时预算 1024）下超时 = **300** | ✅ 根因可复现 |
| 下游超时为 0 | 修复后 = 0 | 2,400,000 条（300×8000）经 MaxBatch=256 管道：9375 批、最大批 256、下游超时 **0**、管道超时计数 **0** | ✅ |
| 吞吐 | ≥ 50,000 条/秒 | 3 轮 × 500,000 条 / 16 生产者端到端：**3,093,671 / 3,097,649 / 3,243,108 条/秒**，min ≈ 309 万（约 62× 门槛）；`BenchmarkPipelineSubmit` ≈ 250 ns/op | ✅ |
| 常驻内存 | ≤ 32 MB | 验收负载后实测进程 `VmRSS = 5.23 MiB`、`VmHWM = 9.15 MiB`、`HeapInuse = 1.43 MiB`；管道确定性缓冲上界 ≈ 1.20 MiB | ✅ |
| 并发提交批大小一致 | 观测一致、可复现 | 5 轮 × 16 生产者 × 1024 = 每轮 16384 条 = 64 批，**每一批都恰好 256**，五轮大小序列逐批相同；默认 Linger 的 50 万饱和运行 max=256，1954 批中 1953 个满批 + 1 个 128 尾批（满批占比 0.9995，尾批为总量不整除的预期残差） | ✅ |
| 子上限边界不退化 | 边界正确且及时 | 255/256 → 精确 `[255]`；单条 → `[1]`；无 Flush 时 Linger 自动冲刷 255 条耗时 **≈2.3 ms**；8000/256 余数序列 = `[256×31, 64]` 精确匹配；cap=32 小批吞吐 ≈ 342 万条/秒且批批 = 32 | ✅ |

`scripts/verify.sh` 末尾的门禁摘要输出 `overall_pass = True`，七个 gate（含事故复现门）全部 `PASS`。

## 3. 测试布局

- `internal/pipe/pipe.go`：保留 `Batch` / `Backpressure` 纯函数与包文档（未改语义）。
- `internal/pipe/pipeline.go`：`Pipeline[T]`、`Config`、`Downstream[T]`、`Stats`、错误哨兵与默认常量。
- `internal/pipe/pipe_test.go`：题面原有测试（保持通过）。
- `internal/pipe/pipeline_test.go`：成批切分、Flush/Linger、并发不丢不重（16×5000，ID 唯一对账）、
  有界队列背压与 ctx 取消、下游超时计数、Close 语义、非法配置。
- `internal/pipe/acceptance_test.go`：`TestAcceptance_Gate1..6` 六道硬门的可重复 Go 测试，
  另含 `BenchmarkPipelineSubmit` / `BenchmarkBatchRules`。
- `cmd/pipeverify/main.go`：独立量化验收程序，输出 `reports/pipe/accept.json` + `summary.json`，
  任一硬门失败退出码 1。
- `scripts/verify.sh`：一键验收（CI/评分可直接调用）。

## 4. 复现命令

```bash
# 一键全部验收（约 20~30s，含 -race）
bash scripts/verify.sh

# 或只跑测试
go test -count=1 ./...
go test -race -count=1 ./internal/pipe

# 单独跑量化门禁（构建后）
go build -trimpath -o bin/pipeverify ./cmd/pipeverify
./bin/pipeverify -report reports/pipe/accept.json
# 可选基准
go test -bench=. -benchtime=1s ./internal/pipe
```

## 5. 设计说明与边界

- 批大小一致性是**结构性**的：单一分发协程按条数切批，生产者并发只影响条目到达顺序与
  ID 交织，不影响批大小边界；确定性一致性场景用长 Linger + 整除总量排除定时器尾批，
  真实默认配置下仅在流末尾出现一个余数尾批（已在报告中量化）。
- 超时模型在验收程序中用“下游单批超时预算容量 1024”确定性复现因果（8000 > 1024 必超时、
  256 ≤ 1024 永不超时）；Go 测试另用真实 `context.WithTimeout` + 阻塞下游验证了
  超时上下文确实由管道透传并计数（`TestPipeline_DownstreamTimeoutCounted`）。
- 内存口径取验收程序自身 `/proc/self/status` 的 `VmRSS`（常驻）与 `VmHWM`（峰值）；
  管道侧另有 `QueueCap*(sizeof(T)+负载预算) + MaxBatch*...` 的确定性上界。
  普通 `go test` 测试二进制峰值 RSS 抽样亦在约 10 MiB 量级。
- 既有 41 个模块的全部测试在修改后仍全部通过；`go test -race ./...` 全仓库通过。
