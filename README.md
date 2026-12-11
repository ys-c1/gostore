# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 向量时钟元数据因果判定（本次修复）

事故：元数据在两个节点各改一次，第二次写入在真实执行中发生在第一次更新传播并被观测之后，但写入路径只盖 `{本节点:1}`、没有折叠已观测时钟，两戳变成 `{1:1}` 与 `{2:1}`，被 `Compare` 判成并发，300 条更新全部误触发人工合并。

修复在 `internal/vclock`：

- `relation.go`：`Compare(a, b Clock) Relation`（Before/After/Concurrent/Equal），口径与既有 `HappensBefore` 一致，是冲突判定的唯一入口。
- `metadata.go`：`Node` 实现标准向量时钟写规则——写入前 `Merge` 当前视图与全部已观测时钟，再递增本节点分量；`MetadataStore` 是并发安全的仲裁点，按判定采纳后继、丢弃旧版、幂等去重、把真并发记入冲突队列。
- `acceptance.go`：确定性验收引擎，用独立的显式 happens-before DAG（程序序 + 消息边）作为 ground truth，回放 300 条事故并保留朴素故障模型的 300 条误判对照，另跑 8000 组时钟差分、2400 事件随机 DAG 回放、16 节点并发收敛、单节点写入边界、耗时与 VmHWM 内存度量。
- `cmd/vclockcheck`：独立验收驱动，输出 `artifacts/vclock-report.json`，任一闸门失败退出非零。
- `cmd/store` 新增 `causal-demo` 子命令，可直接复现 300 条事故的前后对照。

一键验收：

```bash
bash scripts/verify_vclock.sh
# 或：make accept
```

关键口径（由测试与独立驱动硬断言，而非口头声明）：因果判定与 DAG 预言机 100% 一致、300 条事故误判为 0、`Compare` 平均耗时 ≤ 0.05ms、独立驱动峰值常驻 VmHWM ≤ 16MiB、并发写乱序合并向量收敛一致、仅单节点写入的边界零冲突且不退化；`go test -race -count=3 ./internal/vclock/` 通过。

