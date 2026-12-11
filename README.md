# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 旁听节点不计票（witness 修复）

只旁听、不存数据的节点（observer/listener，`Vote.Witness` 或 `RoleObserver` 标记）不参与法定人数：不计入多数派分母（分母是存数据的成员数），其赞成票不计入 `DataYes`。`internal/witness.Count` 是零分配单遍计票，`Enough(votes, dataMembers)` 为修正后的入口，`Collector` 提供并发一致快照；`LegacyEnough` 仅用于事故对照。

`internal/witnesscluster` 用真实 WAL/fsync/删盘回放题面的 300 写事故：旧口径复现“1 份数据 + 1 张旁听票被算成多数派 → 断电丢 300”，修复口径降级窗口拒绝确认、双数据副本落盘后才提交、毁领导盘后从跟随副本恢复 300/300、丢失 0。

一键验收（7 道量化门禁：口径、零丢失、计票 ≤0.05ms、常驻 ≤8MiB、并发一致、边界不退化、旧基线对照）：

```bash
make acceptance          # 或 bash scripts/acceptance.sh
go run ./cmd/store witness   # 300 条事故现场演示
```

报告与日志见 `reports/witness/`（`accept.json` / `summary.json`）与 `WITNESS_ACCEPTANCE.md`。
