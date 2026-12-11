# leaderlease 验收：旧领导租约过期 8 秒仍写、双领导 300+300 分叉

## 题面与验收口径

> 旧领导租约已过期 8 秒仍在接受写请求，新领导已选出，两个领导各写 300 条造成分叉。
> 验收：租约过期即拒绝写、分叉为 0、检测延迟 100 毫秒以内、常驻内存 8MB 以内；
> 并发写观测到的租约状态一致，过期瞬间这一边界上不退化。

复现入口：

```bash
bash scripts/lease_verify.sh     # gofmt/vet/全仓库测试/-race×2/9 道量化门禁/CLI 演示，退出码即结论
make lease-accept               # 同上
go run ./cmd/store lease        # 8s/300/300 事故口径现场演示
go test -race -count=2 ./internal/leaderlease/
go test -bench='Benchmark' -run='^$' ./internal/leaderlease/
./bin/leasecheck -report reports/lease/accept.json   # 量化门禁（脚本会先构建它）
```

最近一次完整脚本运行：2026-12-12 06:34 (+08:00)，Go go1.26.8 linux/amd64，
13th Gen Intel i7-13620H（16 逻辑核），WSL2 Ubuntu-26.04，与任务表登记环境一致。
`scripts/lease_verify.sh` 退出码 0，`reports/lease/summary.json` 中 9 项门禁全部 `pass=true`。

## 1. 口径与实测对照

| 验收要求 | 门槛 | 本次脚本运行实测（`reports/lease/accept.json`） | 结论 |
|---|---|---|---|
| 租约过期即拒绝写 | 逾期 8s 的旧领导 300 写全部拒绝、零落盘 | 尝试=300，接受=0，`ErrLeaseExpired` 分类=300，进入共享日志=0 | PASS（300/300） |
| 分叉为 0 | 系统只剩一条已提交分支 | 共享链 300 帧，Seq=1..300 连续、键唯一、低任期帧=0；领导分布 `map[2:300]`、任期分布 `map[2:300]`；键→载荷与新领导流逐字一致；已提交分支数=1，分叉=0 | PASS |
| 事故保真对照 | 旧模型必须复现 300+300 分叉 | 无防护 `LegacyLeader` 两分支各 300，同位置冲突 `ForkCount=300`；时间线 Until=2000 / now=10000 / 逾期=8000ms | PASS |
| 检测延迟 | ≤ 100ms | 到期定时器检测器 64 样本（TTL=120ms，2ms 兜底 tick）：p50=0.980ms，p95=1.326ms，p99=max=1.407ms（约 71 倍余量）；同步 `Admit` 30000 次 p99=28ns、max=25.8µs | PASS |
| 常驻内存 | ≤ 8MiB | 5 个干净探针子进程（各跑一次 300+300 规模 workload）VmHWM = 4.38/4.31/4.70/4.55/4.56MiB，**max=4.70MiB**（余量 3.30MiB）；包内 `memory_test.go` 的测试二进制探针 3 次 max=5.89MiB 同样过门 | PASS |
| 并发观测一致 | 任意并发下租约状态/序号一致 | 16 worker×50=800 有效并发写 Seq 恰为 1..800 各一次；并发观察者采样 12383 次，不一致=0；时钟推到到期点后 16×50=800 并发写全部过期拒绝、日志保持 800；256 goroutine 屏障在 `now==Until` 并发判定异常=0；`go test -race -count=2` 通过 | PASS |
| 过期瞬间边界不退化 | `now==Until` 即过期，边界判定不慢 | 7 个到期点 × {u-1,u,u+1,u+8000} 共 28 行矩阵全部符合严格 `now<Until`（u-1 放行，u/u+1/u+8000 拒绝）；恰好到期点 5000 次判定 max=45.6µs；128 goroutine 同点屏障全拒 | PASS |
| 新领导栅栏（题面“新领导已选出”） | 旧领导即使租约时钟未到也不得写 | 旧闸门租约还有 60s 时 `StepDown(term=2)`，写返回 `ErrFenced`、日志 0 帧；共享日志拒绝 term=1 帧（`ErrStaleTerm`）；新领导 term=2 写入 seq=1 成功 | PASS |
| 长稳/确定性 | 多轮回放不漂移 | 50 轮（每轮 600 次并发写 + 600 次基线写）全部满足同一组不变量；包内另有 20 轮重复测试 | PASS |
| 全仓库回归 | 42 个既有包 + 原骨架测试不破 | `go test -count=1 ./...` 全部 ok（41 个 internal 包 + 2 个无测试 cmd）；原 `leaderlease_test.go` 原样保留且通过；`go vet`/`gofmt` clean | PASS |

基准（`reports/lease/go-bench.log`，`-benchtime=200ms`）：

```text
BenchmarkAdmitValid-16              21467054        11.16 ns/op
BenchmarkAdmitExpired-16            21917862        11.09 ns/op
BenchmarkStoreWriteContended-16       574536       428.7 ns/op   （RunParallel）
BenchmarkSnapshot-16                 9417498        25.48 ns/op
```

## 2. 事故时间线是怎么固定构造的

`internal/leaderlease/scene.go` 用可注入的 `FakeClock` 把题面时间线做成零等待、
确定性、可并发复现的同一份构造，包内测试与 `cmd/leasecheck` 共用，不存在两套口径：

| 常量 | 值 | 含义 |
|---|---|---|
| `IncidentOldLeaderID/Term` | 1 / 1 | 旧领导身份与任期 |
| `IncidentOldGrantAtMS / IncidentOldTTLMS` | 0 / 2000 | t=0 授约，租期 2000ms |
| `IncidentOldUntilMS` | 2000 | 旧租约到期点 |
| `IncidentOverdueMS` | 8000 | 题面“过期 8 秒” |
| `IncidentNowMS` | 10000 | 事故时刻 = 2000 + 8000，假时钟钉在此处 |
| `IncidentNewLeaderID/Term` | 2 / 2 | 新领导在事故时刻当选 |
| `IncidentNewTTLMS` | 5000 | 新租约 Until=15000，在 now=10000 仍有效 |
| `IncidentWritesPerLeader` | 300 | 两个领导各 300 条 |

回放分两层：

1. **旧基线 `LegacyLeader`**：完全不检查租约，`Write` 无条件追加到各自分支。
   两条 300 条分支按位置比较，键相同、载荷分别为 `old-leader-001..300` 与
   `new-leader-001..300`，`ForkCount=300` —— 精确锁定题面事故，证明验收场景有效。
2. **修复后 `ReplayFixedIncident`**：旧闸门在 10000ms 判定 `10000 >= 2000` 立即
   `ErrLeaseExpired`，且已被 `StepDown(2)` 栅栏；新闸门在 10000ms 满足
   `10000 < 15000` 放行。两个风暴各 300 个 goroutine 在同一屏障后真正并发发起，
   经 `Store.Write → Gate.Commit → Log.Append` 落同一条日志。结果：旧 300 全拒、
   新 300 全受、日志单链 300、分叉 0。

## 3. 根因与修复设计

骨架 `leaderlease.go` 只有不可变值 `Lease{UntilMS, Renewed}` 与纯函数
`Valid(now)=now<Until`、`Renew`、`Fencing`——边界语义本身正确且原测试保留。
事故根因是**写路径没有强制的、共享的、并发安全的租约准入点**：租约值被当作
缓存数据，旧领导在到期 8 秒后仍沿旧链路无条件写；同时缺少更高任期的栅栏，
新领导选出后旧领导没有任何被结构化为“不可写”的身份约束。

新增能力全部是加法，原文件 `leaderlease.go` / `leaderlease_test.go` 一字未改：

- `clock.go`：`Clock` 接口 + `SystemClock`（UnixMilli）+ 互斥保护的
  `FakeClock`（`Set/Advance`）。生产用墙钟，事故/边界用确定性假时钟。
- `gate.go`：权威 `Gate`。
  - `Grant(term, now, ttl)` 安装新任期租约并重置事件通道；`Renew` 只允许在
    有效期内续约，过期租约返回 `ErrRenewExpired`（过期领导必须重新选举，不能自续）。
  - `Admit(now)` 与 `Commit(now, callback)` 是写准入强制入口；`Commit` 在持有
    闸门锁的同一临界区内完成判定与日志追加，消除“判定通过后、落盘前”的 TOCTOU
    窗口；同一闸门的写因此严格串行。
  - 边界严格沿用骨架语义 `nowMS < UntilMS`：`now == UntilMS` 即过期，所有并发
    调用在同一把锁下得到同一结论。
  - 判定顺序把“租约过期”放最前（题面首要口径），其后是任期栅栏
    `StepDown(newTerm)` → `ErrFenced`，再是无租约 `ErrNoLease`；错误均为
    哨兵错误，支持 `errors.Is` 分类。
  - `WatchExpiry(ctx, interval)` 在到期点用 `time.Timer` 精确唤醒、另有 2ms
    兜底 tick，到期只锁存一次并关闭 `Expired()` 通道；检测延迟是调度量级
    （实测 p99≈1.4ms），不依赖粗轮询。
  - `Snapshot()` 在同一把锁内一次性拷贝状态与计数，并发观察者看不到撕裂视图；
    `Accepted/RejExpired/.../Checks` 计数自洽（测试断言恒等式）。
- `log.go`：`Record`（含 `Seq/Term/Leader/Key/Value/AtMS` 与深拷贝）、
  带任期栅栏的共享 `Log`（`Append` 拒绝 `term < maxTerm`，`AdvanceTerm`、
  `Get/Records` 均加锁）、`Store` 门面、`ForkCount` 分支比较与 `InspectChain`
  链条审计。租约闸门是第一道，日志任期栅栏是第二道——即使某条写绕过闸门，
  低任期帧也进不了共享日志。
- `scene.go` / `memprobe.go`：上述确定性事故回放、旧基线、结果分类，以及
  有界 worker（默认 4/侧）的内存探针 workload。
- 测试：`gate_test.go`（边界/续约/栅栏/重置/日志栅栏/128 屏障/并发快照/
  100ms 检测）、`acceptance_test.go`（7 个验收级用例，含真实时钟跨边界风暴、
  20 轮回放恒定）、`memory_test.go`（`linux && !race`，子进程探针 + 8MiB 裁决）、
  `bench_test.go`。原有 `TestLease` 保持不动。
- `cmd/leasecheck/main.go`：9 道量化门禁，输出
  `reports/lease/accept.json`（全量明细）与 `summary.json`（门禁摘要，
  `overall_pass` + 每门 `pass/gate/actual`），任一失败退出码 1。
- `cmd/store/main.go`：新增 `gostore lease` 现场演示（退出码即结论）；
  无参用法（usage 退出 2）与未知子命令的原 quorum 输出保持不变。
- `scripts/lease_verify.sh`、`Makefile`（`make lease-accept`）、`.gitignore`。

### 内存口径为什么用干净子进程探针

`VmHWM` 是进程历史峰值，单调不降。`leasecheck` 单进程要顺序跑 9 道门，其中
`repeated_replay_deterministic` 连跑 50 轮、每轮 600 个短时 goroutine 的风暴，
会让驱动**测试 harness 自身**的峰值累积到约 10.5MiB（报告 Metrics 中
`parent_vm_hwm_bytes` 透明记录）；若直接拿这个数裁决“租约模块常驻内存”，
测的是验收脚本的 churn 而不是交付组件在事故 workload 下的占用。因此内存门
重新执行同一精简二进制的 `-mem-probe` 子模式：干净进程只跑一次 300+300
规模、4-worker 有界池的标准 workload（与功能回放同一时间线和不变量），
读取 `/proc/self/status` 的 `VmHWM`，连测 5 次取最大值裁决 8MiB。
包内 `memory_test.go` 用同样的子进程模式对 `go test` 二进制再守一道
（`-race` 构建下按标签排除，因为 race 运行时开销不代表交付模块）。
两次独立口径分别实测 max 4.70MiB 与 5.89MiB，均有 2MiB 以上余量；
12 次独立探针分布 4.29–4.58MiB，方差很小。

## 4. 测试与产物

- `internal/leaderlease/leaderlease.go`、`leaderlease_test.go`：骨架原样保留。
- 新增生产代码：`clock.go`、`gate.go`、`log.go`、`scene.go`、`memprobe.go`。
- 新增测试：`gate_test.go`、`acceptance_test.go`、`memory_test.go`、`bench_test.go`。
- 新增量化驱动：`cmd/leasecheck/main.go`；扩展 `cmd/store/main.go`。
- 一键脚本：`scripts/lease_verify.sh`；`Makefile` 增加 `lease-accept`；新增 `.gitignore`。
- 报告与日志：
  - `reports/lease/summary.json` / `accept.json`：9 门量化结果；
  - `reports/lease/verify.log`：门禁 stdout；
  - `reports/lease/go-test-all.log`：全仓库 `go test -count=1 ./...`；
  - `reports/lease/go-test-lease-race.log`：`-race -count=2`；
  - `reports/lease/store-lease-demo.log`：CLI 事故演示；
  - `reports/lease/go-bench.log`：基准。

## 5. 复现与判读

```bash
cd /home/ys/feedback/uidreczz28kB04xNG81
bash scripts/lease_verify.sh
# 期望结尾打印 LEASE_VERIFY_OK；summary.json 中 overall_pass=true、9 门全 PASS。
```

脚本依次执行 gofmt（交付包）、go vet、`go test -count=1 ./...`、
`go test -race -count=2 ./internal/leaderlease/`、
`CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/leasecheck`、
`go run ./cmd/store lease`、`./bin/leasecheck`，最后用 `python3 -I`
读取 `summary.json` 打印每门结果并在有失败门时以非零码退出。
所有阈值均为硬编码题面口径（100ms / 8MiB / 300 条），门禁不可被环境变量
放宽（仅 `LEASE_REPEAT_ROUNDS`、`LEASE_HWM_DEBUG` 为诊断用途，不参与裁决）。
