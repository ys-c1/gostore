# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 崩溃恢复验收（internal/crashrec）

`internal/crashrec` 在原有 `Keep` / `TruncateTail` 纯判定之外补齐了落盘 WAL 与崩溃恢复：扫描帧时按最后一个已提交索引确定边界，`Truncate` 物理删除未提交尾与撕裂帧并 fsync，重启后只读得到已提交前缀；流式扫描内存有界，同一目录的并发恢复通过目录锁与 `Coordinator` single-flight 保证观测索引一致。

题面口径（1200 条未提交不得保留、多余条目为 0、恢复 ≤2s、常驻 ≤16MB、并发索引一致、全未提交边界不退化）已固化为 `internal/crashrec/acceptance_test.go` 与独立量化命令 `cmd/crashrecverify`，证据见 `CRASHREC_ACCEPTANCE.md`。

```bash
bash scripts/verify.sh    # gofmt + vet + 全仓库测试 + crashrec -race + 量化门禁
make test                 # 全仓库 go test ./...
make accept               # 等价于 bash scripts/verify.sh
```
