# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 投票一致性修复（同任期双领导事故）

事故：三节点集群中两个节点在同一任期各自自投，争议投票者的
`term.Vote` 读-改-写无同步，并发 RequestVote 可在同一任期拿到两张票，
导致同任期选出两个领导，双领导写入互相覆盖 1200 次。

修复与验收实现：

- `internal/term/term.go`：`State` 内置互斥锁，`Vote`/`StepDown`/`Snapshot`
  把“比较任期-判定同任期一票-写回”做成线性一致的原子决策；保留原有
  函数签名与语义（同候选重复 RPC 幂等）。
- `internal/election/cluster.go`：并发安全的 N 节点选举集群——
  RequestVote 全部经过锁定的 term 核心、带单调序号的决策日志、
  法定人数计票、“任期→唯一领导”注册探针、任期围栏 + 多数派复制写入。
- `internal/election/acceptance.go`：六条验收标准的统一编排；
  `baseline.go` 是确定性的修复前交错对照模型（复现双投/双领导/1200 覆盖）。
- `cmd/votecheck`：独立验收驱动，输出 `artifacts/votecheck-report.json`。

一键验收：

```bash
make acceptance     # go vet + go test ./... + go test -race 投票包 + 验收驱动
make test          # 全量单测（含 internal/election 的六条标准测试）
```

最新实测：同任期多投 0、双领导 0（500 轮边界演练）、投票 max < 1ms
（阈值 10ms）、并发观测一致、1200 写入零覆盖且三副本一致、驱动峰值
RSS ≈ 5.6MiB（阈值 8MiB）、`go test -race ./...` 全仓通过。
证据见 `artifacts/verify/README.md` 与 `artifacts/votecheck-report.json`。
