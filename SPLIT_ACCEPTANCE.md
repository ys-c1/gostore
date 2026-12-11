# 分片分裂验收报告（SPLIT_ACCEPTANCE）

任务：`reczz28kBH0VYjjQ`　仓库：`ys-c1/gostore`　基线：`85a4c4c`
日期：2026-12-12（WSL2 Ubuntu-26.04，go1.26.8 linux/amd64）

## 1. 题面与事故锚点

> 分片超过上限 1 倍才分裂，分裂期间 300 个键路由到旧分片而写失败。
> 验收：达到上限即分裂、写失败为 0、分裂耗时 200 毫秒以内、常驻内存 32MB 以内；
> 并发写入观测到的分片大小一致，大小恰好等于上限这一边界上不退化。

拆解为五个可判定条款：

| # | 条款 | 判定方式 |
|---|---|---|
| A | 达到上限即分裂（含 `Keys == Limit` 边界） | 边界单测 + 验收场景 S1 |
| B | 分裂期间写失败为 0（题面锚点 300 键） | 300 goroutine 屏障并发场景 S3 + 4000 键风暴 S2 |
| C | 单次分裂耗时 ≤ 200ms（按每一次分裂的最大值卡，不只看 p99） | Manager 逐片记录 `SplitRecord.Duration`，场景 S4 |
| D | 常驻内存 ≤ 32MB（RSS 与峰值 HWM 都卡；读不到测量值即失败） | `cmd/splitverify` 读 `/proc/self/status` |
| E | 并发观测分片大小一致、边界 `==Limit` 不退化 | 并发采样器 + `Validate` 分区不变量 + 边界表驱动测试 |

## 2. 根因与修复

基线 `internal/split` 只有纯函数：`ShouldSplit` 用的是严格大于 `Keys > Limit`，
`Keys == Limit` 这一边界不触发分裂（差一退化）；且仓库里没有任何在线分片管理器，
题面描述的“2 倍上限才分裂 + 分裂窗口内路由仍指向旧片、旧片拒绝写入”的事故形态
没有对应的产品代码。本次在 `internal/split` 内补齐真实实现并修正阈值语义：

1. **阈值改为含等号**：`ShouldSplit` 现在是 `Keys >= Limit`。
   `ShouldSplit(99,100)=false`、`ShouldSplit(100,100)=true`，边界即分裂。
2. **分裂与写入在同一临界区完成，消除分裂窗口**：`Manager.Write` 在分片写锁内
   完成“插入第 Limit 个键 → 排序取上中位键 → 切分键集 → 发布新路由表”。
   没有“先标记 splitting、稍后异步切换”的中间态，也就没有窗口内旧片冻结/拒写。
3. **不可变路由表原子发布 + 路由重试**：路由表是不可变快照，分裂提交时在
   `Manager.mu` 下整体替换；旧片保留原 ID 与左区间，新右片获得新 ID。
   写入先解析路由、再取分片锁、取锁后用最新路由复核；若等待期间本片已被分裂，
   则按新路由重试到子片。任何时刻都不存在“路由指向已移除/冻结旧片”的路径，
   因此并发写只会等待或重试，不会返回写失败。
4. **观测一致性**：`Snapshot/Observation` 的区间全部取自同一份路由表快照，
   键数在各分片锁内读取；采样器反复校验区间首尾相接、覆盖全空间、无片越限。
   分裂对外部是原子的（插入与分裂同锁，观察者看不到“已超限未分裂”）。
5. **性能与内存**：分裂是对 ≤Limit 个键的内存排序与 map 分区（另有 5000 键探针），
   无 IO、无 goroutine 池、无第三方依赖；整包只使用标准库。

并发加锁顺序固定为 **分片锁 → Manager 路由锁**（仅 `splitLocked` 发布时），
不存在反向取锁，因此无死锁；全部 map 访问都在分片 `RWMutex` 保护下。

## 3. 代码与证据文件

| 文件 | 作用 |
|---|---|
| `internal/split/split.go` | 修正 `ShouldSplit` 为 `>=`；保留 `SplitPoint` |
| `internal/split/range.go` | 半开字典序区间 `Range` 与不可变 `routeTable` |
| `internal/split/manager.go` | 并发 `Manager`：Write/Has/Snapshot/Observation/Validate/SplitShard/Metrics、逐分裂耗时记录 |
| `internal/split/mem_linux.go` / `mem_other.go` | `ProcessRSS` 读 `/proc/self/status`（VmRSS/VmHWM），非 Linux 或读取失败返回 `ok=false` |
| `internal/split/acceptance.go` | 题面场景引擎 `RunAcceptance`（go test 与 CLI 共用，无重复模型）+ 旧缺陷对照模型 `legacyIncidentStore` |
| `internal/split/acceptance_test.go` | 边界表驱动、恰好上限分裂、6400 键 race 风暴+采样、手动分裂并发重试、`TestAcceptanceReport` 全门 |
| `cmd/splitverify/main.go` | 量化门禁 CLI：跑同一场景、卡内存门、打印中文摘要、写 JSON、按结果退出 0/1/2 |
| `scripts/verify.sh` | gofmt(本包) → vet → build → 全量 test → split race → splitverify，日志落 `reports/split/` |
| `reports/split/split-report.json` | 一次 canonical 运行的完整结构化证据 |
| `reports/split/go-test-all.log` | `go test -count=1 ./...`：41 个包全部 ok |
| `reports/split/go-test-race-split.log` / `go-test-race-all.log` | split 包 race、全仓库 race 均无数据竞争 |

### 关于“旧缺陷对照模型”的诚实说明

`acceptance.go` 里的 `legacyIncidentStore` 是**按题面事故描述编写的参考对照**，
不是产品代码路径，`Manager` 不返回 `ErrLegacyOldShardFrozen`。它确定性地复现锚点：
旧阈值 `legacyShouldSplit = keys >= 2*Limit`（`ShouldSplit(100,100)=false`、
`ShouldSplit(200,100)=true`），并在 `beginSplit` 后的窗口内让 300 个并发写全部
命中“旧片冻结”错误（`LegacyFailures=300`，canary 必须为 true，否则验收夹具自身
判失败）。同一负载形状下产品 `Manager` 的结果是失败 0。这样验收既能证明夹具
真的能检出题面缺陷，也能证明修复后的实现通过，而不是自说自话。

## 4. 验收结果（canonical 运行：`make verify`（等价 `bash scripts/verify.sh`），2026-12-12 06:13 CST）

| 验收项 | 阈值 | 实测 | 结论 |
|---|---:|---:|---|
| A 边界 `Keys==Limit` 分裂 | `ShouldSplit(100,100)=true`；99 为 false；第 100 个写后片数 1→2 | 完全符合，100/100 键可读回 | ✅ |
| B 4000 键并发风暴写失败 | 0 | 失败 **0**，读回 4000/4000，16 写者，风暴墙钟 2.31ms | ✅ |
| B 分裂窗口 300 键（屏障齐发，Limit=16 期间多次分裂） | 写失败 0 | 失败 **0**，读回 300/300 | ✅ |
| E 并发观测一致性 | 违规 0 | 风暴采样 16 次、窗口采样 14 次，违规均 0；`Validate` 全通过；键总数守恒 | ✅ |
| C 分裂耗时 | 每次 ≤ 200ms | 共 107 次分裂，**max 1.002ms**（即 5000 键探针），p99 0.189ms，mean 0.034ms | ✅（约 200 倍余量） |
| D 常驻内存 | ≤ 32MiB | **VmRSS 6.72 MiB / VmHWM 7.49 MiB** | ✅（峰值约 4.3 倍余量） |
| 旧缺陷锚点可复现 | 300 失败 | legacy 对照 **300/300 失败**，2L 阈值确认 | ✅（夹具 canary） |
| 全仓库测试 | `go test ./...` | 41 个包全部 ok（基线 41 模块无回归） | ✅ |
| 竞争检测 | `-race` | `./internal/split/ -count=5`、`-count=20` 以及全仓库 `./...` race 全部通过，无 DATA RACE | ✅ |

> 耗时与内存为运行期测量值，每次运行有抖动（此前一次 canonical 运行为 max 0.781ms、
> VmRSS 5.51MiB/VmHWM 7.39MiB，同样全部通过）；在本机高负载（16 核、多个并行任务代理）
> 下重复运行 `go test -race -count=20 ./internal/split/` 与多次 `cmd/splitverify`，
> 所有门禁始终 PASS，最大分裂耗时在 race 插桩下也仅约 3.7ms，RSS 始终 < 8MiB。
> 内存门同时约束 VmRSS 与峰值 VmHWM；若运行环境没有 `/proc/self/status`，
> `ProcessRSS` 返回 `ok=false`，CLI 会把内存门判 FAIL 并以退出码 1 结束，
> 不会把读取失败静默当作 0 通过。

## 5. 复现

```bash
cd /home/ys/feedback/uidreczz28kBH0VYjjQ

# 0) 一键全量门禁（Makefile 入口；等价于 bash scripts/verify.sh）
make verify

# 1) 一键全量门禁（格式/vet/构建/全量测试/split race/量化验收）
bash scripts/verify.sh

# 2) 只跑 split 包详细测试（含边界、6400 键 race 风暴、路由重试、全场景报告）
go test -race -count=1 -v ./internal/split/

# 3) 只跑量化门禁并查看 JSON 证据
go run ./cmd/splitverify -out reports/split/split-report.json
echo $?   # 0 = 全部硬门通过；1 = 门禁失败；2 = 夹具错误
```

退出码语义已在 `cmd/splitverify` 与 `scripts/verify.sh` 中固定；
CI 或评审直接以脚本退出码与 `reports/split/split-report.json` 的 `pass=true` 为准。
