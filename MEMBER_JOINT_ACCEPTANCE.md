# 3→5 扩节点联合共识切流修复 · 验收说明

作业 UID：`reczz28kB04xPyBa`　基线提交：`85a4c4c`（gostore 骨架）

## 1. 事故与根因

从 3 节点旧集合 `O={1,2,3}`（多数派 `Quorum(3)=2`）扩到 5 节点新集合
`N={1,2,3,4,5}`（多数派 `Quorum(5)=3`）时，旧的成员变更闸门**只统计新集合
多数派**。决策点收到票集 `{1,4,5}`（协调节点 1 + 两个新节点 4、5）：

- 新集合：`3/5` 达到多数派 → 旧闸门判定可以切流；
- 旧集合：只有节点 1 确认，`1/3 < 2`，节点 2、3 未确认。

在旧集合多数派未确认联合配置的情况下切流，联合共识要求的“新旧两套多数派
同时满足”被绕过；随后两个未确认旧节点（事故时间线中正是 300 条写入的旧
多数派持有者 `{2,3}`）断电且磁盘损毁，新权威集合存活侧 `{1,4,5}` 从未持有
这批日志，**300 条写入全部丢失**。

骨架原有的 `member.JointQuorum(Set{Old,New}) (2,3)` 只给出两个门槛的纯函数，
但没有任何状态机把它变成切流硬门；事故代码路径等价于
`member.LegacyCutDecision`（见 `internal/member/legacy.go`，仅用于对照回放）。

## 2. 修复设计

### 2.1 正确的联合共识闸门（`internal/member/joint.go`）

- `CountJoint(s Set, votes map[int]bool) JointTally`：确定性单遍计票，
  分别统计 Old/New 两套集合的 `Size/Need/Yes/Met`；`JointMet = Old.Met && New.Met`。
  交集成员（扩容时保留的旧节点）的同一张票在两套统计中各计一次——联合配置
  必须分别拿到两套多数派。
- `JointBallot` / `QuorumBallot`：带锁并发安全计票器，重复投票幂等
  （同一节点以最后一张为准，不重复计票），`Tally()` 永远返回锁内完整快照，
  无撕裂读。
- `Change` 两阶段状态机：
  `StageJointVoting → StageJointCommitted（两套多数派满足，CutAllowed=true，
  此时才允许切流）→ StageNewVoting → StageComplete（C_New 提交）`。
  `CommitJoint` 在旧/新任一多数派缺失时拒绝推进且状态不变；`CommitNew`
  要求联合阶段已提交且新集合多数派满足。
- `Manager`：配置变更按共识日志语义串行化，同一时刻只允许一个活动 Change，
  维护单调 `Revision`、当前生效成员与不可变 `ChangeRecord` 历史；并发
  `Begin` 得到 `ErrChangeActive`。
- `ValidateSet`：集合非空、ID 为正、集合内无重复；不强制 Old/New 相交，
  因为等基数替换（完全不相交）是合法边界，安全性由两套独立多数派保证。

### 2.2 事故回放与对照（`internal/jointcluster/cluster.go`）

同一脚本时间线、同一批 300 条确定性载荷，分别驱动两条路径：

- **Legacy（旧闸门）**：早期票型 `{1,4,5}` 下 `LegacyCutDecision` 返回
  `cut=true`、`CountJoint.JointMet=false`；提前切流且不做联合追平；
  注入 `destroy(2,3)` 后从存活 `{1,4,5}` 对账：`missing=300 mismatch=0
  lost=300`，精确复现题面事故。
- **Fixed（联合闸门）**：同一早期票型下 `CommitJoint` 失败、`CutAllowed=false`；
  脚本化慢旧节点在预算内恢复（默认 40ms）并补齐 2、3 票后，旧 `3/2`、
  新 `5/3` 同时满足才提交联合配置并切流；随后把 300 条日志追平到
  `{1,4,5}`（900 份帧），提交 C_New 并完成 Manager；同样 `destroy(2,3)`
  后从 `{1,4,5}` 逐索引核对：每副本 300 帧，`missing=0 mismatch=0 lost=0`。

另含两个并发演练：共享 `JointBallot` 的 16 worker 投票 + 8 观测者快照
（32000 次观测零违例，终态等于串行复算）；`ChangeRegistry` 上 16 worker
各发起 8 个共 128 个并发变更，全部走完两阶段且票数逐字段一致。

### 2.3 量化验收（`internal/membercheck` + `cmd/memberverify`）

8 道门禁全部实测、任一失败则 `overall_pass=false`、驱动以非零码退出：

| 门禁 | 题面口径 | 实测（规范运行） |
|---|---|---|
| `joint_consensus_both_quorums` | 两套多数派都要满足；事故票型必须拒绝 | 题面票型 旧 1/2、新 3/3 → JointMet=false、旧闸门误切=true；n=1..9 矩阵 405 用例 0 失败 |
| `legacy_incident_reproduced` | 对照复现 300 丢失 | 旧闸门提前切流，毁 `{2,3}` 后 missing=300 lost=300 |
| `fixed_joint_zero_loss` | 丢失为 0 | 300/300 恢复，`frames={1:300,4:300,5:300}`，missing=0 mismatch=0 lost=0 |
| `change_within_2s` | 变更 ≤ 2 秒 | 端到端 ≈ 40.4ms（含 40ms 脚本慢票等待），门限 2000ms，余量约 50× |
| `concurrent_vote_counts_consistent` | 并发变更票数一致 | 投票快照 16000 + 变更观测 16000，违例=0；128 并发变更全部完成且票数一致 |
| `same_size_boundary` | 成员数不变不退化 | k=1..9 等基数空转/完全替换/部分交集 + n=1 + 骨架 `Quorum/JointQuorum/Safe` 回归，0 失败 |
| `decision_latency` | （计票成本证据） | 20000 样本 p99≈288ns；Benchmark `CountJoint` ≈109ns/op、0 allocs |
| `resident_memory_16mib` | 常驻内存 ≤ 16MB | 精简驱动 `VmRSS≈6.2MiB VmHWM≈6.4MiB`（连续 4 次复跑 HWM 6.4–6.9MiB） |

内存口径为 `go build -trimpath -ldflags="-s -w"` 驱动进程在完整 workload
后读取 `/proc/self/status` 的 `VmHWM`（峰值常驻），不是 `go test` 测试进程。

## 3. 运行方式

```bash
bash scripts/acceptance.sh     # 一键：gofmt/vet + go test ./... + 核心 -race -count=2
                               # + bench + CLI 演示 + 量化驱动 + 证据同步 + 门禁判定
# 或
make acceptance                # 同上
bash scripts/verify.sh          # 兼容入口，转发到 scripts/acceptance.sh
./acceptance.sh                # 仓库根兼容入口
go run ./cmd/store member      # 事故对照现场演示
go test ./internal/member/... ./internal/jointcluster/... ./internal/membercheck/...
go test -race ./...            # 全仓库竞态（已验证 43 包全绿）
```

产物：

- `reports/member/accept.json` / `summary.json`：完整报告与门禁摘要；
- `reports/member/*.log`：全量测试、race、bench、demo、驱动输出；
- `artifacts/member-accept.json`、`artifacts/member-summary.json`、
  `artifacts/verify/`：同步给作业平台收集的证据。

## 4. 交付文件

- `internal/member/member.go`（未改动，保留原 `Set/Quorum/JointQuorum/Safe` 语义与既有测试）
- `internal/member/joint.go`：联合计票、并发投票器、两阶段状态机、串行 Manager
- `internal/member/legacy.go`：旧“只算新集合多数派”闸门对照实现（生产路径禁用）
- `internal/member/joint_test.go`：事故票型、405+ 矩阵、等基数边界、并发 race、串行化、阶段守卫、Benchmark
- `internal/jointcluster/cluster.go` / `cluster_test.go`：300 写双路径事故回放与并发演练
- `internal/membercheck/acceptance.go` / `acceptance_test.go` + `platform_*.go`：8 门禁与内存采样
- `cmd/memberverify/main.go`：量化验收驱动
- `cmd/store/main.go` + `member_demo.go`：`gostore member` 演示（保留原 demo 输出）
- `scripts/acceptance.sh`、`scripts/verify.sh`、根 `acceptance.sh`、`Makefile`、`.gitignore`
