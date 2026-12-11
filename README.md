# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 成员变更：3→5 联合共识切流修复

事故：三节点扩五节点时只按新集合多数派（3/5）切流，旧集合仅 1/3 确认（两节点未确认），300 条写入丢失。修复在 `internal/member` 落地联合共识硬门 `CountJoint`（新旧两套多数派同时满足才允许 `Change.CommitJoint`/`CutAllowed`）、并发安全计票器与两阶段 `Change`/串行 `Manager`；`internal/jointcluster` 用同一时间线对照旧闸门（复现 lost=300）与修复路径（300/300 恢复、lost=0、变更约 40ms ≤ 2s）；`internal/membercheck` + `cmd/memberverify` 提供 8 道量化门禁（并发 32000+ 观测零违例、成员数不变边界矩阵、精简驱动 VmHWM ≈ 6.4MiB ≤ 16MiB）。

一键验收：`bash scripts/acceptance.sh`（或 `make acceptance`、根目录 `./acceptance.sh`）；详见 `MEMBER_JOINT_ACCEPTANCE.md` 与 `reports/member/summary.json`。演示：`go run ./cmd/store member`。
