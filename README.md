# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 跨地域复制滞后 / 积压 / 切换丢失修复（internal/crossdc）

事故口径：跨地域复制滞后 8 秒、积压 12000 条，健康检查仍判健康；故障切换后丢失 300 条。验收线：滞后 ≤ 1 秒、积压 ≤ 1000 条、切换零丢失、验收驱动常驻内存 ≤ 16MiB；并发复制观测到的滞后一致；网络中断边界不退化。

### 根因与对应修复

旧骨架只有纯函数阈值判断（`crossdc.Healthy`、`lagmon.ShouldAlert`、`replicate.Pipeline`、`failover.Switch`），没有把它们接进一条真实的复制/切换链路，事故里四个缺口同时存在：

1. 健康判定只看链路/进程在线，不看滞后与积压；采样陈旧时继续沿用旧结论。
   新增 `crossdc.Evaluate`（`internal/crossdc/crossdc.go`）作为唯一裁决口径：阈值非法 fail-closed；采样年龄超过 1500ms 判不健康；`LagMs > 1000` 或 `Pending > 1000` 判不健康；边界等值放行。事故读数 `{8000,12000}` 在验收阈值下必然不健康。`health.Gate`（`internal/health/health.go`）提供连续失败阈值与新鲜度闸门。
2. 复制是“一条一 RPC、停等 ACK”的慢管道，无批量、无窗口、无超时重传，突发 1500 条/s 持续 8s 即堆出 12000 条、队首老化 8000ms。
   `internal/crossdc/engine.go` 的 `Engine` 实现批量合并（`pipe.Batch`）+ 16 批滑动窗口流水线（`replicate.Pipeline.CanSend/OnAck`）+ 按序号连续应用（乱序批次缓冲）+ 每 tick 结算。虚拟链路参数取跨地域量级（单向 80ms、RTT 160ms、单批 256 条），同一份负载下全程实测最大滞后 304ms、最大积压 304 条。
3. 滞后观测由主/从两个裸计数器拼成，并发下会读到“新提交 + 旧应用”的撕裂对，不同观测者读数不一致。
   `lagmon.Gauge`（`internal/lagmon/lagmon.go`）在复制循环的同一结算点发布值类型 `Reading`（CommitSeq/AppliedSeq/Pending/LagMs 成对自洽，`Reading.Coherent` 可审计），`sync.RWMutex` 保护整体替换；32 个真实 goroutine 并发采样 + 屏障后同时读，不自洽与结算不一致均为 0，`go test -race` 通过。
4. 旧切换只按节点故障时长（`failover.Switch`）触发，直接提升落后副本，无追平屏障与内容校验，尾部 300 条丢失。
   `Engine.PromoteZeroLoss` 先跑排水屏障，再由 `failover.CanPromote`（`internal/failover/failover.go`）执行三道硬闸门：`applied >= committed`、序号连续（`RemoteContiguous`）、整日志 FNV-1a 校验和一致（`LogChecksum`）；任一不满足返回 `Promoted=false` 并带 `ErrNotCaughtUp` 原因，绝不提升落后副本。20 轮切换（其中 5 轮切换前注入断链）共 30000 条写入丢失 0；事故同构的 12000 条队列排水 481ms 后提升成功、丢失 0。

网络中断边界：`Engine.SetPartition(true)` 清空在途批次并把发送游标退回到已应用位置，主端日志完整保留；断链期间探测闸门 2ms 内判不健康、滞后裁决在积压越线时（实测 696ms）判不健康，此时调用切换被拒绝；恢复后从断点重发、排水 321ms 内追平并零丢失提升，恢复后负载窗口最大滞后 304ms / 积压 304。陈旧采样分支与事故读数分支均有专项断言。

### 验收命令

```bash
make acceptance        # 等价 bash scripts/acceptance.sh：vet + 全量 test + 核心包 -race + 构建 + 完整驱动
make test              # go test -count=1 ./...
make race              # 仅复制核心五个包的 -race
go test ./internal/crossdc/ -v                       # 七条验收编排的详细日志
go test -race ./internal/crossdc/...                 # 竞态检测
go run ./cmd/lagcheck --out artifacts/lagcheck-report.json   # 完整规模驱动 + JSON 报告
go run ./cmd/store lagcheck                           # 经仓库主入口跑缩小版验收冒烟
```

`cmd/lagcheck` 用 `-trimpath -ldflags="-s -w"` 构建，不设额外 GC 或内存上限调参，度量验收驱动进程的自然常驻；内存口径为该进程 `/proc/self/status` 的 VmHWM 峰值 RSS（`internal/crossdc/mem_linux.go`）。读取失败返回 0 时内存门控按不通过处理，另有 `TestReadProcessRSSPositive` 证明度量路径有效。`go test`/`-race` 测试二进制自身 RSS 远大于 16MiB，不代表该口径，因此内存门控只在独立驱动中启用。

### 实测结果（2026-12-12，WSL2 Ubuntu-26.04 / Go 1.26，共享负载机）

完整驱动 `artifacts/lagcheck-report.json` 七项检查全部 `pass: true`，重复运行阈值指标确定（maxLag=304ms、maxPending=304、事故排水=481ms）；未做内存调参时驱动 VmHWM 9.4–10.3MiB（`make acceptance` 当次 9.42MiB，上限 16MiB）。对照模型 `RunBaselineIncident` 确定性复现旧事故：旧停等管道积压 12000、队首年龄 8000ms、旧健康闸门误判 healthy、旧无屏障切换在 11700/12000 检查点丢失 300；同一 12000 条队列交给新引擎 481ms 排水、零丢失。除编排测试外，`property_test.go` 用固定种子做了 2 万组健康裁决随机对拍、1 万组切换闸门对拍和 90 个随机负载/断链场景的零丢失不变量断言。完整输出见 `artifacts/verify/acceptance-run.log` 与 `artifacts/verify/README.md`。

演练中的链路是确定性虚拟时间模型（无真实 socket、无第三方依赖、`go test` 不访问网络），并发一致性部分使用真实 goroutine 与 `-race`；这样阈值指标可重复、可在共享机器上稳定断言，同时并发安全与内存口径是真实的进程度量。
