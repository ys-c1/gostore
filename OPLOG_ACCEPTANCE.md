# oplog 断号回放修复与验收

题面：操作日志出现 14 处断号，回放越过断号继续执行，导致 300 次操作作用在不同版本上。
验收口径：断号处停止回放、错版本为 0、回放 2 秒以内、常驻内存 32MB 以内；并发回放观测到的序号一致，只有一条日志这一边界上不退化。

本轮实测环境：Go go1.26.8 linux/amd64，Intel Core i7-13620H（16 逻辑核），WSL2 Ubuntu 26.04。
量化报告由 `cmd/oplogverify` 在 2026-12-12T03:48:05+08:00 那次 `bash scripts/verify.sh` 中生成，机器可读原件在 `reports/oplog/accept.json`、`reports/oplog/summary.json`；完整输出在 `reports/oplog/verify.log`、`demo.log`、`go-test-all.log`、`go-test-race-all.log`、`go-test-oplog-race.log`。重跑 `bash scripts/verify.sh` 会刷新这些数字（耗时/RSS 随负载小幅波动，但相对门槛有数百倍余量）。

## 事故语料（固定语料，数字锚点全部钉死）

`internal/oplog/incident.go` 的 `IncidentLog()` 每次返回逐字节相同的 420 条记录：

| 部分 | 条数 | 序号 |
| --- | --- | --- |
| 首个断号前的连续前缀 | 120 | 1..120 |
| 首断号后的尾部记录（旧回放错执行的 300 次操作） | 300 | 从 122 起，含 13 处额外 +2 跳号，末条 434 |

断号共 14 处，缺失序号恰好 14 个：`[121, 143, 169, 195, 221, 247, 273, 299, 325, 351, 377, 398, 414, 425]`。

- 第 1 处断号在第 121 条记录（零基下标 120）：前序序号 120，期望 121，实际 122，缺失 `[121]`。
- 其余 13 处分布在 300 条尾部记录的相邻转移上，位置由 `incidentTailBreakAfter` 固定。
- 420 条记录对应序号空间 1..434，差值 14 正好等于缺失数，构造自洽。

## 根因

基线 `internal/oplog/oplog.go` 只有两个纯函数：`Gap` 返回第一个断号下标，`Replayable` 返回首个断号之前可回放条数。仓库里没有真正的回放循环消费这两个结论——任何调用方都可以把整份 `[]Rec` 逐条应用而不检查连续性。事故形态下旧回放遍历全部 420 条：前 120 条作用在正确版本前沿；越过第 121 条的断号后，剩下 300 条记录的序号全部不等于严格连续前沿，即 300 次操作作用在不同版本上。

## 修复实现

保留 `oplog.go` 与 `Rec{Seq, OK}`、`Gap`、`Replayable` 的原语义和既有 `TestOplog`（含 `{1,2,2}` 重复序号用例）不变，新增三个文件：

- `internal/oplog/replay.go`
  - `GapInfo` / `GapError` / `ErrGap`：描述并抛出断号，区分 `missing`（跳号，带缺失序号列表）、`duplicate`（重复）、`backward`（回退）；`GapError` 支持 `errors.As` 与 `errors.Is(err, oplog.ErrGap)`。
  - `Gaps(rs)`：返回全部断号位置（不只第一个），供 14 处锚点核验。
  - `Replay(ctx, rs, apply)` 与 `ReplayStream(ctx, source, apply)`：第一条记录作序号锚点，之后每条必须等于前一条 +1；遇到首个断号立即停止，违规记录与后续记录绝不交给 `apply`，返回 `Result{Applied, StopIndex, Gap}` 和 `*GapError`。`ctx` 取消、`Source` 错误、`apply` 错误同样立即停止并透传。流式版本按需产记录，引擎不缓存整份日志。
  - `VersionedStore`：带锁的版本化状态，`Apply` 强制 `rec.Seq == version+1`，跨版本返回 `VersionMismatchError` 且状态不变，构成错版本的第二层硬约束。
  - `LegacyReplay`：缺陷对照路径，无条件应用全部记录（忽略 apply 错误，模拟旧循环），同时用严格连续前沿逐次判定，给出 `Correct` / `WrongVersion` / `WrongSeqs`。
  - `ContiguousSource`：大规模时间/内存门禁用的零切片流式来源；`CountApplier` 为热路径计数。
- `internal/oplog/incident.go`：上述确定性语料与 `NewIncidentSpec()` 锚点摘要（摘要由真实 `Gaps`/`LegacyReplay` 计算，不手工维护计数）。
- `internal/oplog/acceptance_test.go`：9 个测试 + 2 个基准，逐条对应六门验收与错误分支。

交付侧：`cmd/oplogverify/main.go` 是六门量化门禁（文本 + `reports/oplog/accept.json` + `summary.json`，任一硬门失败退出码 1）；`cmd/store/main.go` 增加 `oplog` 现场演示子命令并保留原 quorum 演示；`scripts/verify.sh` 一键跑格式、vet、全仓库测试、全仓库 `-race`、oplog 竞态验收、门禁与演示。

## 六门验收结果（2026-12-12 03:48 那轮实测）

| 门 | 要求 | 实测 | 结论 |
| --- | --- | --- | --- |
| 1 断号处停止 | 首个断号即停，越界不执行 | 回放在第 121 条（下标 120）停止，`Gap{expected=121, got=122, missing=[121], kind=missing}`；只应用 120 条，观测序号向量与 `1..120` 逐位一致；断号后 300 条零执行；`errors.As(*GapError)`、`errors.Is(ErrGap)` 成立 | PASS |
| 2 错版本为 0 | 修复后错版本 0；事故 300 可对照复现 | 修复路径经 `VersionedStore`：错版本应用 0，最终 `version=120 writes=120`，确在断号停止。同一语料 `LegacyReplay` 对照：应用 420、正确 120、错版本 300（错序号 122..434） | PASS |
| 3 回放 ≤ 2s | 端到端回放预算 2 秒 | 事故回放 3 轮：0.0012 / 0.0007 / 0.0006 ms（每次在断号停止、应用 120 条）；200 万条连续记录流式回放 3 轮：7.061 / 7.847 / 6.459 ms，最大单轮 7.847 ms（门槛 2000 ms，余量约 255 倍），基准 `BenchmarkReplayStream2M` 报告 0 B/op 0 allocs | PASS |
| 4 常驻内存 ≤ 32MB | 进程常驻红线 | 门禁进程（`go build -trimpath` 产物，全部场景跑完并两次 GC + `FreeOSMemory` 后读 `/proc/self/status` 与 `getrusage`）：VmRSS=3.98 MiB，VmHWM=4.04 MiB，rusageMaxRSS=4.04 MiB，HeapInuse=0.78 MiB；事故语料切片确定性占用 420×16B=6720 B；200 万条压力走流式来源不持有切片 | PASS |
| 5 并发序号一致 | 并发回放观测序号一致 | 5 轮 × 16 goroutine = 80 份并发回放（共享只读语料、各自记录器与状态）：每份序号向量都等于规范前缀 `1..120`，停止边界均为下标 120 / missing / `[121]`；每轮 16 份 FNV-1a 校验和去重数=1，规范校验和 `7183301654360437277`；`go test -race ./...` 全仓库无 DATA RACE | PASS |
| 6 单条日志边界不退化 | 只有一条日志的边界正常 | 5 个边界用例全过：`{Seq:1}` 单条成功应用且状态到 1；空日志 0 应用无错误；单条基址序号 42 作锚点接受；`{1,3}` 一条好记录后立即断号（缺 2）精确应用 `[1]` 并停止；`{1,2,2}` 重复序号判 `duplicate`、在第 3 条停止（与基线 `TestOplog` 同锚点） | PASS |

事故基线证据门同样通过：确定性语料 → 断号 14 处、旧回放错版本 300 次，与题面两个数字锚点精确一致。

## 测试与复现

```bash
bash scripts/verify.sh        # 或 make accept；退出码 0 即六门全过
go test -count=1 ./...        # 全 41 个包 ok（含未改动的既有 TestOplog）
go test -race -count=1 ./... # 全 41 个包 race 下 ok，无竞态
go run ./cmd/store oplog      # 现场演示：14 断号 / 300 错版本 / 新回放 0 错版本
go test -run TestAcceptance -v ./internal/oplog/
```

`scripts/verify.sh` 最后用 `python3 -I` 读取 `reports/oplog/summary.json`，任一 `pass=false` 即非零退出；评审者按脚本可独立复现同一组锚点数字（14 / 300 / 120 / 首断号位置与缺失序号 / 80 份一致观测 / 5 个边界用例），耗时与 RSS 为本机实测、每轮重新生成。

## 设计取舍

- 验收要求“断号处停止”，因此修复不做跳号续放、不做自动补号或 checkpoint 续播；断号是数据完整性事件，正确行为是把边界和缺失序号如实报给上层（`GapError`），由上层决定修复/重放。
- 连续性口径沿用仓库既有 `Gap` 契约：第一条记录是锚点，相邻记录必须 `Seq == 前一条+1`，所以重复序号也算断号；这保证原 `TestOplog` 与 `Replayable` 语义不被改变。
- 内存与性能门禁不靠缩小语料：题面锚点语料保持 420 条精确构造，另加 200 万条流式压力证明回放链路的时间/内存上界与日志长度解耦。
