# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 分片分裂验收（internal/split）

针对“分片超过上限 1 倍才分裂、分裂期间 300 个键路由到旧分片而写失败”的题面，`internal/split` 已补齐在线分裂实现：

- `ShouldSplit` 阈值改为 `Keys >= Limit`：大小恰好等于上限即分裂，边界不退化；
- `Manager`：半开区间路由 + 不可变路由表原子发布 + 分片锁 + 路由复核重试；达到上限的同一次写入内完成切分与路由切换，分裂窗口内写失败为 0；
- `RunAcceptance` 场景引擎被 `go test` 与 `cmd/splitverify` 共用：300 键分裂窗口、4000 键并发风暴与采样一致性、逐分裂 ≤200ms（按最大值卡）、`/proc` VmRSS/VmHWM ≤32MiB（读取失败即判失败），证据写入 `reports/split/split-report.json`。

```bash
go test ./internal/split/ -v   # 边界、恰好上限分裂、并发一致性、race
go run ./cmd/splitverify       # 量化门禁，退出码 0=通过
bash scripts/verify.sh         # gofmt/vet/全量测试/race/量化门禁一条龙
```

详见 [SPLIT_ACCEPTANCE.md](SPLIT_ACCEPTANCE.md)。
