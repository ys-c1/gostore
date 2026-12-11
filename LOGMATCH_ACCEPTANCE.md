# logmatch 模块验收：索引 1200 任期不符的拒绝与 300 条已提交记录零覆盖

题面：跟随者日志在索引 1200 处任期不符，领导仍然接受了它的应答，导致 300 条已提交记录被覆盖。

验收口径：任期不符必须拒绝、已提交记录零覆盖、匹配检查 0.1 毫秒以内、常驻内存 16MB 以内；并发追加观测到的索引一致；索引为 0 这一边界上不退化。

复现入口（在仓库根目录 `/home/ys/feedback/uidreczz28kB04xNoNr` 下）：

```bash
bash scripts/verify_logmatch.sh   # gofmt/vet/全仓库测试/-race/基准/演示/8 道量化门禁，热缓存约 5 秒
make verify                       # 同上
go run ./cmd/store logmatch       # 1200/300 事故现场演示，退出码即结论
go run ./cmd/logmatchcheck        # 8 道门禁，写 reports/logmatch/accept.json 与 summary.json
go test -count=1 -v -run TestAcceptance ./internal/logmatch/
go test -race -count=3 ./internal/logmatch/
go test -bench='Benchmark' -run='^$' -benchtime=200ms ./internal/logmatch/
```

最近一次完整运行：2026-12-12 06:20 (+08:00)，Go go1.26.8 linux/amd64，13th Gen Intel i7-13620H（16 逻辑核），WSL2 Ubuntu-26.04。`bash scripts/verify_logmatch.sh` 退出码 0（热缓存约 6 秒），`reports/logmatch/summary.json` 中 8 项门禁全部 `pass=true`，结尾打印 `LOGMATCH_VERIFY_OK`。此前还经 Windows 侧 `wsl.exe -d Ubuntu-26.04 --cd <仓库> --exec /bin/bash ...` 形态完整模拟过生成验收脚本的命令序列，退出码 0。

## 1. 口径与实测对照

| 验收要求 | 门槛 | 本次实测（reports/logmatch/accept.json，精简二进制） | 结论 |
|---|---|---|---|
| 任期不符必须拒绝 | 1200 处任期 2 vs 领导任期 3 的应答被拒绝，不推进匹配 | 事故坏应答结论 `reject_failure`，冲突点 `(1200, term=2)`，结算后 `match[F]=0`、`next[F]` 回退到 1200；伪装成 `Success=true` 但回显 `PrevTerm=2` 的应答结论 `reject_anchor_mismatch`、match 仍为 0 | PASS |
| 已提交记录零覆盖 | 1201..1500 共 300 条任期与载荷不变 | 修复回放后缀核对 300/300，覆盖索引 `[]`；索引 1201..1500 任期全部为 3；对领导日志从 1200 的截断被 `ErrCommittedProtected` 拦截；commit 始终 1500 | PASS |
| 事故基线保真 | 旧链路恰好覆盖 300 条，区间 1201..1500 | `RunLegacyIncident`：旧受理谓词接受坏应答=true，严格匹配器在 1200 判否=true，跟随者 1200 任期=2；覆盖=300，区间精确 `[1201..1500]`，300 条载荷全部变为 rogue；冲突点 1200 本身也被替换 | PASS（对照） |
| 匹配检查耗时 | p99 ≤ 100µs（0.1ms） | 1500 条日志、30000 样本（一半走不符路径）：p50=41ns，p95=43ns，p99=48ns，max=40.6µs；基准 `BenchmarkCheckAnchor` 28.8ns/op、`0 B/op 0 allocs/op` | PASS（约 2000 倍余量） |
| 常驻内存 | VmHWM ≤ 16 MiB | 门禁在全部场景与并发压测之后测量：VmHWM=7.14MiB，VmRSS=4.39MiB，HeapAlloc≈0.38MiB，HeapSys≈11.41MiB；多轮运行 VmHWM 在 6.6–7.1MiB | PASS（约 2.2 倍余量） |
| 并发追加索引一致 | 任意并发下索引无重复/空洞，观测不倒退 | 16 worker × 75 = 1200 次追加：不同索引 1200/1200，重复/空洞=0，最终长度 1200；并发观察者水位倒退=0，周期快照索引连续=true；`go test -race -count=3` 通过 | PASS |
| 索引 0 边界不退化 | `(prevIndex=0, prevTerm=0)` 匹配空前缀；空日志可从索引 1 追加 | 13 行矩阵全过：`Match(nil,0,0)=true`、`Match(log,0,0)=true`、`Match(log,0,1/3)=false`、空 `Log.CheckAnchor(0,0)=true`、空日志首条 Append 索引=1；骨架 `LastIndex(nil)=-1` 保持不变 | PASS |
| 修复路径可收敛 | 拒绝后回退重发，分叉副本与领导一致 | 第二次交换锚点 `(1199, term=2)` 携带 1200..1500 共 301 条；跟随者截断 301 条旧任期分叉后追加领导条目，结论 `accept`；rogue 1500 条与领导 `Entry` 逐条相等，match=1500，commit=1500 | PASS |

分位而非单次 max 作为延迟门禁口径：调度抢占会让个别样本变大，多轮观测 max 在 0.45µs–291µs 之间（机器上同时跑着同批次其他评测会话），但 p99 始终在 100ns 量级——量化驱动 3 万样本 p99=48ns，包内 2 万样本 p99 约 50–81ns，`-race` 下同样通过。

## 2. 1200/300 场景是怎么构造的

场景全部在 `internal/logmatch/scene.go` 用显式索引与任期构造，包内测试、`cmd/logmatchcheck`、`cmd/store logmatch` 共用 `ReplayFixedIncident` 与 `RunLegacyIncident`，没有第二套口径，也没有随机种子：

- 五副本集群（领导 + 4 跟随者），严格多数派门槛 `(5/2)+1=3`。
- 领导权威日志 1..1500：1..600 任期 1，601..1199 任期 2，**1200..1500 任期 3**。索引 1200 是领导当前任期 3 的第一条；**1201..1500 正好 300 条已提交客户端记录**，载荷为 `golden-index-%04d-term-3`。阶段 0 由三个健康跟随者对完整前缀应答（领导自身 + 两票即达 3），`commitIndex` 推进到 1500，并经当前任期屏障校验。
- 分叉跟随者 F（节点 3）：1..1199 与领导完全相同；**1200..1500 停留在旧任期 2**，载荷为 `rogue-index-%04d-term-2`。它是旧任期未提交的分叉日志。
- 事故探测：领导把对 F 的发送起点定在 1201，AppendEntries 锚点为 `(PrevLogIndex=1200, PrevLogTerm=3)`，携带 1201..1500。F 的 `CheckAnchor(1200,3)` 在 `entries[1199]` 读到任期 2，判否并回冲突提示 `ConflictIndex=1200, ConflictTerm=2`，应答 `Success=false`。
- 旧缺陷模型 `RunLegacyIncident` 的受理谓词是 `Term==领导任期 && MatchIndex>0`：它不看 `Success`、不复核冲突任期，而该拒绝应答恰好带着 F 的末尾索引 1500。旧链路随即用骨架纯函数 `Truncate(leader, 1200)`（无提交感知，截掉 1200..1500 共 301 条）再拼接 F 的分叉后缀。审计结果：1201..1500 这 300 条的任期全部 3→2、载荷全部 golden→rogue，被覆盖索引精确为 `[1201..1500]`；冲突点 1200 本身也被替换。这与题面数字一一对应。
- 修复路径在同一个坏应答上：`Leader.HandleAck` 先核任期，再核回显锚点与领导日志严格一致，最后见到 `Success=false` 即返回 `DecisionRejectFailure`，只做 `nextIndex ← ConflictIndex(1200)` 的回退，`match[F]` 保持 0。随后用锚点 `(1199,2)` 重发 1200..1500：F 的锚点检查通过，`ApplyAppend` 在 1200 发现任期冲突，`Log.TruncateFrom(1200)` 因 F 的 commit=0 放行（删掉 301 条未提交分叉），追加领导条目；成功应答经硬门接受，F 收敛。与此同时，对**领导**日志（commit=1500）的 `TruncateFrom(1200)` 被 `ErrCommittedProtected` 拒绝——即使将来有别的调用方走错路径，已提交前缀也删不掉。

## 3. 修复设计与文件

骨架 `logmatch.go` 的 `Entry`、`Match`、`Truncate`、`LastIndex` 与原 `logmatch_test.go` 全部保留、语义不变（原测试仍通过）。修复是加法与一处边界修正：

- `internal/logmatch/logmatch.go`：修正 `Match` 的索引 0 边界（旧实现把 0 当普通索引扫描，而日志索引从 1 开始，`Match(log,0,0)` 恒 false）；新增 `MatchAt` 对连续 1-based 切片做 O(1) 直查，非连续布局回退线性扫描，任意 `[]Entry` 语义不变。
- `internal/logmatch/log.go`：并发安全的 `Log`（RWMutex + 切片位置即索引减一的不变量），提供 `CheckAnchor`（值返回 `Verdict`，含 `Matched/Missing/ConflictIndex/ConflictTerm`，热路径零分配）、连续追加 `Append/AppendEntry/AppendEntries`、单调且钳制的 `SetCommit`、`Snapshot`，以及带提交保护的 `TruncateFrom`（截断区间与 `[1,commit]` 相交即返回 `ErrCommittedProtected` 且不动日志）。`ForceTruncateFrom` 仅留给旧基线对照。
- `internal/logmatch/ack.go`：`Ack`/`Anchor`/`Decision`（8 种结论，带稳定字符串与中文口径）与 `Leader`——应答唯一结算入口 `HandleAck` 实现任期规则（高任期降级、低任期丢弃）、回显锚点核对、锚点任期严格相等、`Success=false` 拒绝与冲突回退、成功水位范围校验与单调推进、按第 q 大 match 水位加当前任期屏障的提交推进；`ApplyAppend` 实现跟随者侧“冲突截断+追加/同任期幂等跳过”的标准调和。
- `internal/logmatch/scene.go`：固定场景常量、Golden/Rogue 记录构造、`ExchangeAppend`（领导 nextIndex→锚点→跟随者检查/调和→HandleAck 的唯一交换路径）、`ReplayFixedIncident`、`RunLegacyIncident` 与覆盖审计。
- `internal/logmatch/concurrency.go`：`RunConcurrentAppendScene` 共用并发场景与 `ConcurrentResult.Pass()`。
- `internal/logmatch/acceptance_test.go`：11 个验收/边界用例；`bench_test.go`：5 个基准。原 `logmatch_test.go` 未改动。
- `cmd/logmatchcheck/main.go`：8 道量化门禁，输出 `reports/logmatch/accept.json`（全量明细 + metrics）与 `summary.json`（门禁摘要，任一失败退出码 1）。
- `cmd/store/main.go` 新增 `logmatch` 子命令与 `cmd/store/logmatch_demo.go` 现场演示；无参用法与原 quorum 输出（`demo`/任意旧参数）保持兼容。
- `scripts/verify_logmatch.sh`：一键复现；`Makefile` 增加 `make verify`/`make accept`；`.gitignore` 忽略 `/bin/` 与测试产物；`README.md` 增加验收章节。

正确性上的两层钉死：决策层，任期不符的应答在 `HandleAck` 不可能推进 match/commit；存储层，`Log.TruncateFrom` 拒绝删除已提交前缀。事故回放里领导日志在坏应答之后长度与任期、载荷全程不变，300 条覆盖数为 0；旧基线在同一套构造下稳定复现 300 覆盖，证明测试不是自说自话。

## 4. 测试与产物

- `go test -count=1 ./...`：全仓库 42 个包全部 `ok`（日志 `reports/logmatch/go-test-all.log`）。
- `go test -race -count=3 ./internal/logmatch/`：通过（脚本内为 `-race -count=1`，人工另跑 count=3）。
- `go test -count=1 -v -run TestAcceptance ./internal/logmatch/`：10 个 `TestAcceptance*` 全部 PASS（`reports/logmatch/go-test-acceptance.log`），外加原 `TestLogMatch`。
- 基准（`reports/logmatch/go-bench.log`，`-benchtime=200ms`）：

```text
BenchmarkCheckAnchor-16           8162300   28.80 ns/op   0 B/op   0 allocs/op
BenchmarkCheckAnchorMatch-16      9475431   25.78 ns/op   0 B/op   0 allocs/op
BenchmarkMatchZeroBoundary-16    306105589    0.8122 ns/op  0 B/op   0 allocs/op
BenchmarkMatchScanMissing-16     203650045    1.161 ns/op   0 B/op   0 allocs/op
BenchmarkHandleAckReject-16       7179883   31.66 ns/op   0 B/op   0 allocs/op
```

- 量化门禁：`reports/logmatch/accept.json`、`summary.json`（8 门 `pass=true`）、`verify.log`、`store-logmatch-demo.log`、`go-test-race.log`、`go-test-acceptance.log`（10 个 `TestAcceptance*` 全 PASS）。
- 连续重复运行 `bash scripts/verify_logmatch.sh` 均退出码 0；`go run ./cmd/logmatchcheck`（未裁剪）与 `bin/logmatchcheck`（`-trimpath -ldflags="-s -w"`）两种口径下内存门均通过，多轮 VmHWM 落在 6.6–7.1MiB。

## 5. 判读

```bash
cd /home/ys/feedback/uidreczz28kB04xNoNr
bash scripts/verify_logmatch.sh
# 期望结尾：LOGMATCH_VERIFY_OK；summary.json 中 overall_pass=true，8 个门禁全 pass=true。
```

若平台以 Windows 批处理经 WSL 调用，等价命令形态已在本机用 `wsl.exe -d Ubuntu-26.04 --cd /home/ys/feedback/uidreczz28kB04xNoNr --exec /bin/bash -lc '...'` 验证可通；最省事的单条检查是 `bash scripts/verify_logmatch.sh`（脚本内部自带 Go PATH 兼容与 `set -euo pipefail`，任一硬门失败即以非零码退出）。
