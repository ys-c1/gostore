# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 校验模块（internal/verify）验收

块校验静默损坏场景（8 处损坏 / 旧链路仅上报 3 处 / 5 处读出错误内容）的修复与量化验收见 [VERIFY_ACCEPTANCE.md](VERIFY_ACCEPTANCE.md)。一键复现：

```bash
bash scripts/verify_verify.sh   # 全仓库测试 + -race + 基准 + 9 项量化门禁
go run ./cmd/store verify       # 8/3/5 事故口径现场演示
```

实测（Go 1.26.8 / i7-13620H / WSL2）：8/8 检出、错误内容 0；单块 4KiB 校验 p95≈0.19µs（门槛 100µs）；验收进程 VmHWM≈7.4MiB（门槛 32MiB）；16 worker 并发 800 次观测向量全部一致；校验和为 0 的合法空块与零标签损坏均行为正确。机器可读结果在 `reports/verify/summary.json`。
