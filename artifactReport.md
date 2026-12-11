# 冲突解决故障修复验收报告（UID reczz28kB04xNCtZ）

任务：同一键在两个地域同时改写，时钟相同却按节点号随机取胜，导致 1200 次读到的值
与最后确认值不同。验收：冲突判定 100%、胜出规则确定、读到的一致、常驻内存 16MB 以内；
并发写观测到的版本一致，时钟相同这一边界上不退化。

## 根因

`internal/conflict.Resolve` 旧规则是“时钟大者胜，时钟相同节点号小者胜”。两个地域各自
维护节点号（都从 1 开始），时钟又恰好相同，于是比较退化为**参数顺序**：

```go
Resolve(a, b) // 返回 a
Resolve(b, a) // 返回 b
```

各副本按自己的到达顺序合并，同一组写入在两地收敛到不同值，且都可能不等于最后确认值。
`internal/xcluster.Prefer` 用 `local.Clock >= remote.Clock`，时钟相同时本地与远端
互相都“应保留”，同步永不收敛，是同一根因的另一个出口。

## 修复

两处都改为**内容兜底的全序比较**，结果与到达顺序无关（可交换、可结合、幂等）：

| 层 | `conflict.Version` | `xcluster.Record` |
|---|---|---|
| 1 | 时钟大者胜 | 时钟大者胜 |
| 2 | 节点号小者胜 | 来源集群名（Origin）字典序小者胜 |
| 3 | 值字典序小者胜（同节点号兜底） | Key 字典序小者胜 |

`Compare(a,b) == -Compare(b,a)`，只有两条记录完全相同时比较为 0。新增
`ResolveAll` 归并任意版本集合，以及并发安全、可选容量上限的 `conflict.Store`
（`Put` 归并、`Get`/`Snapshot` 返回副本、`NewBoundedStore` 限制键数并统计拒绝）。

## 验收口径 → 实测

| 验收口径 | 固化测试 | 实测（`artifacts/conflictcheck-report.json`） |
|---|---|---|
| 冲突判定 100% | `TestConflictedExact`、`checkConflicts` 全对核对 + 误报探针 | 719404 对中真冲突 719400，命中 719400，漏判 **0**，误判 **0** |
| 胜出规则确定 | `TestCompareTotalOrder`、`TestResolveAllOrderIndependence` | 18 种到达顺序（正序/逆序/16 随机）分歧 **0**；全对反对称违约 **0**，胜出值唯一 `region-a-00000` |
| 读到的一致 | `TestResolveIncident`、`TestStoreConvergesUnderConcurrency` | 三副本最终值分歧 **0**；结算后 1200 次并发读与确认值不一致 **0** |
| 并发写观测一致 | `TestStoreConvergesUnderConcurrency`、`runConcurrent` | 1200 次并发读全为已知值；写入在途时完成 700+ 次读，非单调 **0**，Put 返回后回退 **0** |
| 时钟相同边界不退化 | `TestResolveIncident`、`boundaryDrill` | 1200 次写全部同时钟、同节点号（719400 对）；32 轮独立收敛分歧 **0** |
| 常驻内存 16MB 以内 | `storeFootprint`/`hotKeyFootprint` 堆增量 + `readProcessRSS` | 有界存储 16384 键堆增量 **2.75MiB**，超额键全部拒绝；单键写 20 万次仍 1 条、堆增量 0.01MiB；精简二进制 VmHWM **≈7.9MiB** |
| 验收有效性对照 | `TestBaselineReproducesIncident` | 旧规则：副本 A=`region-a-00000`、副本 B=`region-b-00599`，最后确认=`region-b-00599`，**1200/1200** 次读不一致（确定性复现缺陷） |
| 既有契约不破坏 | 原 `conflict_test.go`、`xcluster_test.go`（未改动） | PASS |

## 复现

```bash
cd /home/ys/feedback/uidreczz28kB04xNCtZ
bash scripts/acceptance.sh        # gofmt/vet/全量测试/-race×5/构建/验收驱动
# 或
make acceptance
go test -race -count=20 -run 'Store|Concurrent|Acceptance|Compare|Resolve|Conflicted|Prefer|Baseline' ./internal/conflict/ ./internal/xcluster/
go run ./cmd/conflictcheck --writes 1200 --reads 1200 --out artifacts/conflictcheck-report.json
```

最近一次完整闸门：退出码 0；`go test ./...` 全部 41+ 个包 ok；`go vet ./...` 通过；
并发用例 `-race -count=20` 通过；验收驱动 7/7 项 PASS。

## 变更文件

- `internal/conflict/conflict.go`：新增 `Compare`/`ResolveAll`，`Resolve` 补内容兜底全序。
- `internal/conflict/store.go`：并发收敛存储 `Store`（容量上限、计数、快照）。
- `internal/conflict/acceptance.go`、`baseline.go`、`mem_linux.go`、`mem_other.go`：验收编排与对照模型。
- `internal/conflict/conflict_accept_test.go`：全序、收敛、容量、验收口径回归。
- `internal/xcluster/xcluster.go`：`Compare`/`Resolve`/`ResolveAll`，`Prefer` 改为反对称。
- `internal/xcluster/xcluster_accept_test.go`：同钟边界与并发归并回归。
- `cmd/conflictcheck/main.go`：验收驱动（任一不过则非零退出）。
- `scripts/acceptance.sh`、`Makefile`：验收闸门。
