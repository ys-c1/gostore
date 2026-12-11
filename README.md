# gostore

分布式一致性与复制骨架，43 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和；第二批含压缩、转移、只读、跨集群、健康、路由、恢复点，以及节点故障切换 `internal/failover`。

## 节点故障切换（internal/failover）

### 事故口径（题面）

节点故障后旧逻辑 **10 秒**才切换，检测窗口内 **1200** 个请求全部失败；
节点恢复后零迟滞**立即切回**，恢复抖动被放大成 **5 次**切回。

验收硬门：

| 验收项 | 门限 | 本实现实测 |
| --- | --- | --- |
| 故障→切换完成 | ≤ 3000ms | 确定性虚拟时钟 **100ms**（100ms 探测 × 连续 2 次失败）；真实墙钟并发演练数据面驱动 **0~1ms**、探测驱动 ≤75ms |
| 客户端可见失败请求 | = 0 | 同一 1200 请求负载 **0**（首个故障尝试被透明重试到备份吸收） |
| 切回次数 | ≤ 1 | 5 段假恢复抖动全部被 2000ms 稳定窗口吸收，最终稳定恢复后**恰好 1 次**切回（旧对照模型 = 5） |
| 常驻内存（VmHWM） | ≤ 16MiB | 精简验收驱动 **≈5.7MiB**；`go test` 进程含测试框架 **≈8.4MiB** |
| 并发故障观测切换计数 | 一致 | 32 流量协程 + 8 观测协程：不一致=0、终态快照全部一致、failover=1/failback=1；`-race` 干净 |
| 故障持续时间 = 0 边界 | 不退化 | 零长度区间 `[1000,1000)` 与同毫秒失败/恢复观测均 **0 切换、0 失败** |

### 缺陷对照（防止“自证通过”）

`LegacyRouter`（`internal/failover/legacy.go`）忠实复刻旧路径，直接组合骨架
谓词 `Switch(h, now, 10000)` 与 `Failback(h)=!h.Failed`，在同一份
`BuildIncidentTimeline()` 上必须精确复现：首次切换 @10000ms、
1200/1200 请求失败、切回 5 次。验收测试与报告先断言对照模型复现坏指标，
再要求修复路径达标。

### 修复设计

- **快速检测**：`Controller.ObserveProbe` 流式维护连续失败计数
  （`Policy.FailProbes=2`），约 100~200ms 完成主→备；数据面请求的
  节点级失败（`ErrNodeUnavailable`）同样并入失败信号，不必等下一次探测。
- **零客户端失败**：`Controller.ServeAt` 先打当前活跃节点；遇到节点级故障
  立即在另一节点透明重试一次，只有所有尝试节点都失败才计
  `ClientFailures`。被重试吸收的尝试失败单独计入 `AttemptFailures`。
- **迟滞切回**：切回要求连续 `FailbackProbes=21` 次健康探测且稳定满
  `FailbackSettleMs=2000ms`（100ms 周期下同时满足），恢复过程中
  1500ms 的假恢复窗口不会触发切回，全程至多一次。
- **并发一致**：所有角色迁移与计数在同一把 `sync.RWMutex` 写锁内按
  角色边沿触发一次；`Counts()` 返回锁内完整一致快照；不为每请求起 goroutine。
- **内存有界**：只保留定长计数与最多 32 条迁移轨迹，不累积请求/探测历史；
  唯一的后台 goroutine 是 `ProbeLoop`，随 `context` 取消退出。
- **可测时钟**：核心状态机只接收调用方传入的逻辑时间（毫秒），
  确定性事故用虚拟时钟；生产/实时演练用 `time.Now().UnixMilli()`。

### 一键验收

```bash
bash scripts/verify.sh                 # gofmt/vet + 全量测试 + failover -v + -race + 量化驱动 + 演示 + summary
# 或分步：
go test -count=1 ./internal/failover/           # 12 个验收/边界/并发/内存用例 + 既有 TestFailover
CGO_ENABLED=1 go test -race -count=1 ./internal/failover/...
go run ./cmd/failoververify --out artifacts/failover-report.json   # 8 项 JSON 门禁，任一失败退出码非 0
go run ./cmd/store failover                      # 事故回放演示（旧指标 vs 修复指标）
```

证据产物：

- `artifacts/failover-report.json`：8 项门禁的机器可读结果与全部计数/时序/内存；
- `reports/failover/summary.json`：门禁摘要（`overall_pass`）；
- `reports/failover/*.log`：全量测试、`-v` 用例、`-race`、验收驱动与演示日志。

验收驱动默认作业 UID 为 `reczz28kBH0VYgI3`，可用 `--uid` 覆盖；
内存口径读取 Linux `/proc/self/status` 的 `VmHWM`（峰值常驻，不会因 GC 回落），
`-race` 构建下内存用例显式跳过，16MiB 硬门由非竞态精简驱动测量。
