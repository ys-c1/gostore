# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

第二批 20 个模块：压缩、转移、只读、跨集群、健康、路由、恢复点等。

## 多数派落盘提交（事故修复）

针对“五副本仅两副本落盘即判提交、两副本同时故障导致 1200 条记录丢失”的修复：

- `internal/commit`：提交判定改为严格多数派落盘计数（`DurableCommitIndex` 取第 `n/2+1` 大的已 fsync 水位；`MatchIndex` 按副本票数计数），不再取单副本最大索引。
- `internal/duracluster`：带真实 fsync WAL 的五副本复制集群，支持故障毁盘、重启重放与恢复核对。
- `cmd/commitcheck`：8 道量化验收门禁（多数派落盘、零丢失、判定 ≤5ms、常驻 ≤16MiB、并发索引一致、恰好过半边界、旧基线事故复现、任意双副本故障）。
- `scripts/verify.sh` / `make acceptance`：一键 gofmt、vet、全量测试、核心 race、构建驱动并产出 `reports/commit/accept.json` 与 `summary.json`。
- 现场演示：`go run ./cmd/store commit`；详见 `COMMIT_ACCEPTANCE.md`。

最近一次规范验收（Go 1.26.8 / linux-amd64，2026-12-12 03:53 +08:00）：8 门禁全部 PASS；1200 条事故回放丢失 0；判定 max ≈ 30µs（门禁 5ms）；驱动 VmHWM ≈ 8.31MiB（门禁 16MiB）；并发 16×75 索引恰为 1..1200；`go test -race ./...` 全绿。
