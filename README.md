# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 领导者转移（internal/transfer）验收实现

`internal/transfer` 在原有骨架谓词（`State` / `CanTransfer` / `Done`，测试 `TestTransfer` 保持不变）之上，补全了一条可判定、可并发、可复现的安全领导转移链路，对应一次真实事故口径：

> 领导转移发起后 30 秒仍未完成，旧领导还在收写，新领导已上任，两处各写 300 条。

### 事故对照模型（legacy.go）

`RunLegacyIncident` 忠实复刻缺陷实现，在确定性虚拟时间上回放，必须精确复现坏指标，证明验收负载有区分度：

- t=0 发起转移，目标立即自封领导，但协议没有 fence、不推进任期，旧领导继续以 term=1 收写；
- 转移确认路径从未接通，`State.Acked=false`；完成判定只靠骨架 `Done` 的超时语义：t=29999 仍未完成，t=30000 才按 `TimeoutMs` 判完成；
- 旧端点写 300、新端点写 300；term=1 下存在两个接受节点，独立台账归因双写 600 条、冲突任期 1 个。

### 修复设计（engine.go）

`Cluster` 用四步有序握手完成 1→2（可扩展到任意受管节点）的协调式转移：

1. **catch-up**：把旧领导日志前缀补齐到目标（数据面每条写已同步复制，通常新增 0 条，阶段仍是显式追赶屏障）；
2. **fence 旧领导**：旧领导原子进入更高任期的跟随者状态并关闭写门。这是双写防护的线性化点——此后它的写请求在落账前就被 `ErrFenced` 拒绝；
3. **promote 目标并发布任期纪元**：目标在新任期成为唯一领导，权威任期链原子追加 `{term+1, target}`；阶段 2 先于阶段 3，任何时刻都不可能有两个同任期领导；
4. **ack 核对**：回读链头与目标节点状态。

并发安全与口径对应：

- 所有 `Transfer` 在同一把 `transferMu` 上全序化，等价于领导变更的全序；任期号严格连续、每个任期唯一领导，观测者通过 `Snapshot()` 拿到一致链快照，这是“并发转移观测到的任期一致”的权威来源；
- 数据面 `NodeWrite` 只接受“本任期 Role=Leader 且未 fence”的写入，带 RequestID 幂等表，接受后同步复制到其余节点；双写由独立于节点自报计数的 `Ledger` 按 `(term, node)` 归因；
- `Client` 对 fence / NotLeader 做透明重试：每轮以集群权威链重新解析领导，所有领导类拒绝都退避后重试（不在切换间隙按可能陈旧的节点提示高速乒乓），并有尝试上限与总时长预算。切换窗口内的拒绝只计为内部吸收尝试，调用方看到的客户端失败为 0；
- “目标即自身”边界沿用 `CanTransfer(leader,target)=leader!=target`：`Transfer` 在进入任何协议阶段前立即返回 `ErrTargetIsSelf`，不等待 30s、不 bump 任期；64 个并发自身调用与原领导数据面均不受影响；
- 内存有界：不按请求累积无界切片（台账与轨迹均有界或仅保留本次负载规模），不为每个请求起 goroutine，并发演练的 goroutine 全部 WaitGroup 回收。

### 验收口径与本次实测

一键脚本 `bash scripts/verify.sh`（等价入口 `bash scripts/acceptance.sh`）依次执行 gofmt、go vet、全仓库 `go test ./...`、`internal/transfer` 详细测试、`-race` 竞态检测、构建并运行 `cmd/transferverify` 量化门禁、`go run ./cmd/store transfer` 现场演示，并生成 `artifacts/transfer-report.json` 与 `reports/transfer/summary.json`。任一硬门失败脚本以非零码退出。

最近一次完整运行（2026-12-12 06:36 +08，Go 1.26.8 / Linux WSL2，16 核）的机器可读数字见 `reports/transfer/transfer-report.json` 与 `reports/transfer/summary.json`，九项门禁全部 PASS：

| 验收口径 | 门限 | 实测（该次记录） |
| --- | --- | --- |
| 事故对照复现 | 30000ms / 300+300 / 双写 600 | t=29999 未完成；@30000 仅超时完成、Acked=false；旧 300、新 300、双写 600 |
| 转移完成耗时 | ≤ 2000ms | 单次 1→2 墙钟 9.453ms（9,452,609ns），时钟口径逻辑时序 10ms |
| 双写 | 0 | 冲突任期 0、双写条数 0；台账接受 600 条 |
| 转移期间请求失败 | 0 | 600 请求全部成功，客户端失败 0；内部吸收领导拒绝 302 次 |
| 记录完整性 | 600 唯一 / 0 重复 / 两节点一致 | unique RequestID=600，重复条目 0，日志长度与集合一致；链 `t1#node1(initial) -> t2#node2(transfer)` |
| 并发转移任期一致 | 冲突 0、终态一致、失败 0 | 32 转移协程：成功换手 16、自身拒绝 13、非法目标 3、非预期错误 0；8 观测者采样 150,857 次，任期倒退 0、链外配对 0、终态全一致；链长 17 连续唯一，节点收敛；1200 写客户端失败 0、台账双写 0；最慢调用（含锁排队）67.29ms |
| 目标即自身边界 | 立即拒绝、链不变 | `CanTransfer(1,1)=false`；直接调用 686ns 命中 `ErrTargetIsSelf`；64/64 并发自身调用命中；链仍为 t1/leader1；node1 写正常 |
| 常驻内存 | VmHWM ≤ 16MiB | 验收驱动（`-trimpath -ldflags="-s -w"`）VmRSS=10.30MiB、VmHWM=10.32MiB；普通 `go test` 进程 VmHWM=12.09MiB（包内内存门控）；`-race` 下该测试按设计跳过 |
| 竞态 | `go test -race` 干净 | `internal/transfer` 竞态检测通过（含重复运行） |

负载与重叠的证据不是“零拒绝”式空通过：事故波中旧端点 300 条里有 5 条在 fence 之前由旧领导在 term=1 直接服务（终态分布 `{node1:5, node2:295}`），其余在 fence 后被拒绝并透明换路到新领导；新端点 300 条全部落在 node2（其中 7 次早期 NotLeader 尝试被重试吸收）。每次运行的具体计数会随调度小幅变化，但所有硬门都是不变量判定，脚本与测试可重复跑出 PASS。

### 单独复现命令

```bash
# 全仓库测试（含既有 42 个包的骨架测试与 transfer 验收测试）
go test -count=1 ./...

# 仅 transfer 包详细用例
go test -count=1 -v ./internal/transfer/

# 竞态检测
CGO_ENABLED=1 go test -race -count=1 ./internal/transfer/

# 量化门禁驱动（写 artifacts/transfer-report.json，失败退出码非 0）
go run ./cmd/transferverify --out artifacts/transfer-report.json

# 现场演示（打印对照与修复数字）
go run ./cmd/store transfer

# 一键全流程（gofmt/vet/全测/race/门禁/演示/摘要）
bash scripts/acceptance.sh
```

### 新增文件

- `internal/transfer/policy.go`：事故常量、验收门限、策略参数与时钟抽象；
- `internal/transfer/engine.go`：`Cluster` 四步握手、任期纪元链、节点/复制日志、双写台账、`Client` 透明重试；
- `internal/transfer/legacy.go`：旧缺陷模型与确定性事故回放；
- `internal/transfer/incident.go`：300+300 真实 goroutine 对抗演练与日志完整性核对；
- `internal/transfer/concurrent.go`：并发转移/观测/写风暴与自身边界演练、任期链校验；
- `internal/transfer/metrics.go`、`mem_linux.go`、`mem_other.go`、`race_on.go`、`race_off.go`：延迟分位、`/proc/self/status` 内存读数、race 构建标签；
- `internal/transfer/acceptance_test.go`：六条验收口径的可判定测试；
- `cmd/transferverify/main.go`：9 项门禁的量化验收驱动；
- `cmd/store/transfer_demo.go`：`gostore transfer` 演示子命令；
- `scripts/verify.sh`、`scripts/acceptance.sh`：一键验收。
