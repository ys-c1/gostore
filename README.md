# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 分片合并上限：超上限不合并、300 写零失败（internal/merge）

事故口径：两个小分片（各 600 键）被合并后合计 **1200 > 单片上限 1000**，缺陷路径仍落了合并，制造出超限分片，后续 **300** 个新键写入被旧的满片守卫全部拒绝。修复把「合计 ≤ 上限」做成合并的唯一硬门禁，并把判定、计数、搬迁收进同一把锁，消除判定与执行之间的 TOCTOU 窗口。

- `merge.Evaluate / ShouldMerge(Shard{aKeys}, Shard{bKeys}, limit)`：纯整数判定，`a.ID==b.ID`、`limit<=0`、负键数均拒绝；合计**严格大于**上限才拒绝——`a+b == limit`（如 500+500=1000）是合法边界，必须放行。
- `merge.Manager`：并发安全的分片注册表。每个分片是精确键集合，`Write` 走「编号最小的有余量分片 → 全满则分配新分片」路由，写入路径因此永远不会因某个超限合并而失败；`MergePair` 在同一把写锁内用实时计数复核判定并原子搬迁键与 owner；`RunMergeCycle` 用确定性的最小合计贪心把可合并分片收敛到底。`Snapshot/Counts/TotalKeys` 提供锁内一致观测，`CheckInvariants` 双向校验 owner 与键集合、单片不超上限。
- `merge.NaiveMergeStore`：只在验收/测试中使用的缺陷对照模型（无条件合并 + 旧满片拒绝），在同一份 1200/300 形状上必须真实复现 **300 次失败**，证明负载有区分度。
- `cmd/mergeverify`：量化验收驱动，八项检查任一不过即非零退出并写 JSON；`internal/merge/acceptance_test.go` 覆盖边界表、事故对照、边界续写、16 写协程+4 读协程计数一致、6 协程并发合并风暴确定性收敛、时延与内存门，`-race` 全绿。

一键验收：

```bash
bash scripts/verify.sh          # gofmt/vet、go test ./...、merge -v、-race、驱动、摘要
make acceptance                 # 等价
go run ./cmd/store merge        # 可读现场演示
go run ./cmd/mergeverify --out artifacts/merge-report.json
```

最近一次 `scripts/verify.sh` 完整运行（2026-12-12T04:15:27+08:00，Go 1.26.8 linux/amd64，驱动为 `-trimpath -ldflags="-s -w"` 构建的 `bin/mergeverify`；证据 `artifacts/merge-report.json`、`reports/merge/summary.json`）：

| 验收口径 | 门限 | 实测 |
| --- | --- | --- |
| 超上限不合并（600+600=1200） | 不发生合并，两片保持 600/600 | `reason=combined_over_limit`，纯判定与 `Manager.MergePair` 双重拒绝，成功合并 0 |
| 事故对照复现 | 朴素旧路径失败 300 | 失败 **300**、成功 0（场景有效） |
| 修复后写失败 | 0 | 300 写 errors=**0**，总键 1500，分布 `{1:900,2:600}`，不变量通过 |
| 恰好等于上限边界 | 500+500=1000 放行且不退化 | 合并后幸存片恰好 1000；1001 被拒；后续 120 写由新分片承接 errors=0，分布 `{1:1000,3:120}` |
| 合并判定时延 | p99/均值/摊销 ≤ 0.05ms（50000ns） | 200000 次逐次采样 p50=26ns / p99=**28ns** / mean=26.6ns；百万次批量摊销 1.16ns/次；`Manager.DecidePair`（含读锁与计数）p99=36ns |
| 并发键数一致 | 写错误/读不一致/丢键均为 0，总数精确 | 16 写协程 1936 次写 + 4 读协程 + 2 合并协程：总键 2881==期望 2881，违规 0、丢键 0；40×20 并发合并风暴恰 39 次合并收敛为 1 片 800 键 |
| 常驻内存 | VmHWM ≤ 16MiB（`/proc/self/status` 真实读数） | VmRSS=5.50MiB，**VmHWM=7.91MiB**，HeapAlloc≈0.36MiB |

同一驱动连续 5 次运行（含 `go run` 未裁剪构建）八项检查全部 PASS，VmHWM 区间 7.5–9.2MiB，风暴合并数恒为 39、并发总键恒为 2881。竞态：`CGO_ENABLED=1 go test -race -count=1 ./internal/merge/...` 与全仓库 `go test -race ./...` 均通过。
