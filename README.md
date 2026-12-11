# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 日志匹配事故修复验收（internal/logmatch）

题面事故：跟随者日志在索引 1200 处任期不符（跟随者停在旧任期 2 的分叉后缀，领导该索引处于任期 3），旧应答链路只看“应答带匹配水位”就接受，领导用跟随者分叉后缀重写日志，索引 1201..1500 共 300 条已提交记录被覆盖。

修复后的硬门在 `internal/logmatch`：

- `Match` / `MatchAt`：锚点 `(prevIndex, prevTerm)` 严格任期相等才匹配；显式修复索引 0 边界（`PrevLogIndex=0` 是空前缀锚点，仅 `PrevTerm=0` 匹配）；连续 1-based 切片 O(1) 直查。
- `Log.CheckAnchor`：生产锚点检查入口，O(1)、零分配，返回冲突索引/冲突任期提示；`Log.TruncateFrom` 对已提交前缀 `[1, commit]` 加保护，返回 `ErrCommittedProtected`，从结构上保证已提交记录不可覆盖。
- `Leader.HandleAck`：应答结算唯一入口。更高任期降级、更低任期丢弃；回显锚点必须与领导日志严格一致；`Success=false` 的任期不符应答一律 `DecisionRejectFailure`，不推进 `matchIndex` 并按冲突提示把 `nextIndex` 回退到 1200；伪装成成功的错任期应答走 `DecisionRejectAnchor`。
- `scene.go` 用同一份确定性构造回放事故，并保留 `RunLegacyIncident` 旧缺陷模型，精确复现“接受坏应答 → 覆盖恰好 1201..1500 共 300 条”作为验收对照。
- `concurrency.go` 的 `RunConcurrentAppendScene` 是并发索引一致性的共用场景（16 worker × 75 = 1200，索引 1..1200 各一次）。

复现与量化门禁（Go 1.26，WSL Ubuntu-26.04，约 5 秒（热缓存））：

```bash
bash scripts/verify_logmatch.sh     # gofmt/vet/全仓库测试/-race/基准/演示/8 道量化门禁
make verify                         # 同上
go run ./cmd/store logmatch         # 1200/300 事故现场演示，退出码即结论
go run ./cmd/logmatchcheck         # 8 道门禁，写 reports/logmatch/accept.json 与 summary.json
go test -count=1 -v -run TestAcceptance ./internal/logmatch/
go test -race -count=3 ./internal/logmatch/
go test -bench=Benchmark -run='^$' -benchtime=200ms ./internal/logmatch/
```

最近一次实测（2026-12-12 06:20 +08:00，13th Gen i7-13620H，go1.26.8）：8 道门禁全部 `pass=true`；匹配检查 30000 样本 p99=48ns（门禁 100µs，约 2000 倍余量），基准约 26–32ns/op、0 分配；精简二进制 VmHWM=7.14MiB（门禁 16MiB）；并发 1200 索引无重复/空洞、观察者零倒退；旧基线覆盖数恰好 300 且区间精确为 1201..1500，修复回放覆盖数为 0、分叉副本纠偏后逐条收敛。完整口径见 `LOGMATCH_ACCEPTANCE.md` 与 `reports/logmatch/summary.json`。
