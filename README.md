# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 批量管道（internal/pipe）验收

针对“积压 8000 条一次全取 → 下游超时 300 次”的事故，`internal/pipe` 提供有界并发批量管道 `Pipeline[T]`：单批严格封顶 `MaxBatch`（默认 256）、队列有界背压（`QueueCap` 默认 4096）、`Linger`/`Flush` 保证小于上限的尾批即时送达、每次下游调用带批超时并计数。

一键验收（批上限、下游零超时、吞吐 ≥ 5 万条/秒、常驻内存 ≤ 32 MiB、并发批大小一致、子上限边界不退化）：

```bash
bash scripts/verify.sh        # gofmt/vet + 全仓库测试 + pipe -race + cmd/pipeverify 量化门禁
make accept                   # 同上
```

量化报告：`reports/pipe/accept.json` / `summary.json`；口径与实测数据见 `PIPE_ACCEPTANCE.md`。
