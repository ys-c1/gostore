# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 领导租约写分叉修复（验收题：旧领导过期 8s 仍写 / 双领导各 300 条）

`internal/leaderlease` 在保留骨架 `Lease.Valid/Renew/Fencing` 原语义与原测试的前提下，新增并发安全的权威写闸门：

- `Gate`：每次写经 `Admit/Commit` 在同一临界区内按严格边界 `nowMS < UntilMS` 判定（恰好到期即过期），并带任期栅栏 `StepDown(term)` 与到期事件 `WatchExpiry`（到期点定时器精确唤醒）；
- `Log/Store`：所有领导共享一条追加日志，带任期栅栏（低任期帧拒绝），`Store.Write` 把租约判定与落盘放进同一关键段；
- `scene.go`：固定种子的 300+300 事故时间线（旧租约 Until=2000、事故时刻=10000，逾期正好 8000ms；新领导 term=2 在该时刻当选），同时给出无防护旧基线（复现分叉 300）与修复后并发回放（旧 300 全拒、新 300 全受、单链分叉 0）；
- `memprobe.go`：有界 worker 的内存探针 workload，供干净子进程测量 8MiB 常驻门。

复现与量化门禁：

```bash
bash scripts/lease_verify.sh        # gofmt/vet/全仓库测试/-race×2/9 道量化门禁/CLI 演示，约 1 分钟
make lease-accept                   # 同上
go run ./cmd/store lease            # 8s/300/300 事故口径现场演示（退出码即结论）
go test -race -count=2 ./internal/leaderlease/
go test -bench='Benchmark' -run='^$' ./internal/leaderlease/
```

量化报告写入 `reports/lease/accept.json` 与 `reports/lease/summary.json`（9 门全部 `pass=true`），完整口径与实测对照见 `LEASE_ACCEPTANCE.md`。
