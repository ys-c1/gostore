# leaseread 本地读有效期缺陷修复与验收报告

- 任务 UID：`reczz28kB04xOyJV`
- 基线：`ys-c1/gostore@85a4c4cf`（detached HEAD 工作区）
- 目标包：`internal/leaseread`
- 验收脚本：`bash reports/leaseread/verify.sh`（退出码 0 = 全部通过，日志在 `logs/`）
- 复跑环境：Ubuntu 26.04 WSL2，go1.26.8，gcc 15.2，16 核（共享宿主机另有并行任务）

## 1. 事故根因

本地读是否命中缓存，取决于有效期截止时刻的比较口径。事故实现给截止边界
留了“最后 1 毫秒宽限”（典型写法 `now <= Until+1ms`、`nowMS+1 < UntilMS`
或毫秒刻度上的闭区间 `nowMS <= UntilMS`）。于是在 `now == Until`
（有效期正好剩 0 毫秒）以及截止后的 1ms 窗口内，闸门仍然放行缓存旧值；
而这 300 个键在权威侧已经被删除，本地缓存既没有随删除失效、边界判断又
错误地放行，业务连续 300 次读到已删键，表现为“数据复活”。

修复采用三层正确语义（`internal/leaseread/cache.go`）：

1. **严格边界，零宽限**：判据统一为 `now < until`（纳秒 `ValidAtNS`
   与毫秒 `Readable` 同一语义）。`now == until`（剩余 0）即过期，
   `LocalReadAt` 闸门关闭，`ReadAt` 必然回源；不存在最后 1ms 余量。
2. **删除感知与版本闸**：`DeleteAt/Delete` 安装本地墓碑，`Invalidate`
   硬淘汰；回源得到权威删除时合并为墓碑。若滞后源返回同版本或更旧的
   live 值，不得覆盖版本不更低的墓碑（同版本删除优先，与
   `internal/tomb.Merge` 一致），从机制上杜绝已删数据复活；更高版本的
   重建写入仍可正常替换墓碑。
3. **并发一致与零分配热路径**：槽位 map 由同一把 `sync.RWMutex`
   保护，截止时刻在槽位生命周期内不可变；计数用 `atomic.Int64`；
   时钟可注入（`FixedClock`），边界与并发用例把时刻钉死在精确点。

原有 API `Lease{UntilMS,Leader}`、`Readable`、`Extend` 签名与既有
`TestReadable` 完全保留并继续通过。

## 2. 验收项与实测对照

| 验收口径 | 门槛 | 实测 | 对应测试 / 证据 |
|---|---|---|---|
| 有效期一过就不再走本地读 | `now>=Until` 本地路径 0 次 | 300 个精确边界读 `Local=false`、`LocalHits=0`、`SourceReads=300` | `TestAcceptance300DeletedReadsZero`（`logs/03-...log`）；`TestCacheGateClosesAtExactBoundary` |
| 读到已删数据 | 0 次 | 修复主场景 300/300 全部删除态、旧值 0；删除失效路径 300×3 时刻 0 ；32 读者×4 轮×300 键并发 0 | `TestAcceptance300DeletedReadsZero`、`TestAcceptanceDeleteInvalidationInsideLastMillisecond`、`TestAcceptanceConcurrentReadsAtBoundary` |
| 事故可复现（测试有检出力） | 基线应复现 300 | 宽松 `+1ms` 闸门在剩 0 边界放行 **300/300** | `TestIncidentBaselineBuggyGateResurrects300` |
| 单次判断耗时 | ≤ 0.05ms（50000ns） | `Readable` 均值 ~0.8ns/op；`ValidAtNS` ~0.6ns/op；完整缓存闸门 `LocalReadAt` ~13.2ns/op、**0 alloc**；bench 50 万次 `Readable 0.14ns`、`ValidAtNS 0.14ns`、Gate `13.43ns 0B/op` | `TestAcceptanceJudgmentLatencyUnder50Microseconds`、`TestJudgmentZeroAlloc`、`Benchmark*`（`logs/05-bench.log`） |
| 常驻内存 | ≤ 8MB（8192KB） | 干净子进程跑 300 键全序列后 `VmHWM=4292KB`（约 4.19MiB，余量 48%） | `TestAcceptanceResidentMemoryUnder8MB`（子进程探针口径，见下） |
| 并发读有效期状态一致 | 0 不一致 | 64 goroutine 屏障 × 3 个纳秒边界点 + 毫秒边界，全员结论一致；并发压力 + `-race` 干净 | `TestAcceptanceConcurrentBoundaryVerdictConsistent`、`TestConcurrentReadDeleteStress` |
| 正好剩 0ms 边界不退化 | 相等即过期且稳定 | 纳秒表 `D-1` 真 / `D` 假 / `D+1` 假；毫秒 `999` 真 / `1000` 假 / `1001` 假；真实时钟 2ms TTL 冒烟通过 | `TestBoundaryExactlyZeroRemaining`、`TestCacheGateClosesAtExactBoundary`、`TestRealClockExpiryFallsBackToSource` |
| 全仓库回归 | `go test ./...` 全绿 | 41 个测试包全部 `ok`，无 FAIL | `logs/02-go-test-all.log` |
| 数据竞争 | `-race` 通过 | `go test -race ./internal/leaseread/` ok 1.12s，无 DATA RACE | `logs/04-race.log` |
| 静态检查 | vet/gofmt 干净 | `go vet ./...` 退出 0；`gofmt -l internal/leaseread/` 无输出 | verify.sh 步骤 0/01 |

## 3. 内存测量口径说明

`VmHWM` 是整个测试进程的常驻峰值，同包其它测试与 `-count=N` 重复
执行会抬高父进程读数（全量包内父进程峰值约 7.5MB，`-count=5` 时
会超过 8MB——这是测量污染，不是缓存自身占用）。因此
`TestAcceptanceResidentMemoryUnder8MB` 会重新执行当前测试二进制、
只运行 `TestLrMemoryProbeChild` 探针子用例，在干净进程中跑同一套
300 键 workload（写入、删除、三轮边界读、Sweep、再周转 300 键），
读取 `/proc/self/status` 的 `VmHWM` 并按 8MiB 硬门禁裁决；子进程
失败同样判定父测试失败。该测试带 `//go:build linux && !race`
（race 构建下内存门禁由非 race 的本用例承担，race 运行只验证并发）。

## 4. 改动文件

- `internal/leaseread/leaseread.go`：保留 `Lease/Readable/Extend`
  原签名与严格边界语义；新增 `ValidAtNS`、`RemainingNS`、`MSToNS`、
  `Lease.ValidAtMS` 与包级不变量文档。
- `internal/leaseread/cache.go`（新增）：`Clock/FixedClock/SystemClock`、
  `Source/LoadFunc`、`LocalCache`（`Read/ReadAt/LocalReadAt/Put/PutAt/
  Delete/DeleteAt/Invalidate/Sweep/Stats/Len`）、`ReadResult/Stats`、
  版本化墓碑裁决与原子计数。
- `internal/leaseread/*_test.go`（新增 6 个测试文件，既有
  `leaseread_test.go` 未改动）：边界表、300 事故基线与修复主场景、
  删除失效/版本闸/重建/淘汰、并发一致性与 race 压力、延迟门禁与
  benchmark、8MB 子进程内存门禁、内存假源夹具。
- `reports/leaseread/verify.sh` + `logs/` + `summary.json`：一键复跑
  验收与真实实测日志。

## 5. 复跑方式

```bash
bash reports/leaseread/verify.sh                         # 全部门禁
go test ./internal/leaseread/ -count=1 -v                 # 逐条验收
go test -race ./internal/leaseread/ -count=1              # 并发/竞争
go test ./internal/leaseread/ -run '^$' \
  -bench 'BenchmarkReadable|BenchmarkValidAtNS|BenchmarkLocalCacheGate' \
  -benchtime=1000000x                                     # 性能
go test ./internal/leaseread/ -run TestAcceptanceResidentMemoryUnder8MB -v
                                                          # 8MB 内存门禁
```
