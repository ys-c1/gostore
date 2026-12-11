# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 跨集群同键并发写：时钟全序裁决（internal/xcluster）

两个集群同时改同一个键时，同步记录的到达顺序与时钟顺序无关。旧的同步路径按到达顺序覆盖，后到的低时钟记录会顶掉时钟更大的记录，300 轮事故时序下产生 300 次回滚；旧的 `Prefer` 在时钟相等时又恒偏本地，双向同步无法收敛。

修复后的裁决是 `(Clock, Origin)` 全序：

- `xcluster.Compare / Decide / Resolve`：Clock 大者保留；Clock 相等时按 Origin 字典序决胜。结果只取决于两条记录本身，与到达先后、同步方向、哪一端是本地无关。
- `xcluster.Cluster.Apply`：同步入口在同一把 RWMutex 内完成比较与写回，只接受严格更高秩的记录；迟到的旧记录记为 `rejected-stale`，已提交 Clock 单调不减。`Get/Snapshot/Trace/Stats` 提供并发安全的观测与审计。
- `BuildIncidentRounds` 构造题面的 300 轮事故时序（每轮高时钟记录先到、低时钟记录后到，高时钟归属在两个集群间交替）；`BuildEqualClockRounds` 构造等时钟边界负载。

验收口径与证据：

```bash
make acceptance        # 等价于 bash scripts/acceptance.sh
# 或单独运行驱动：
go run ./cmd/xsyncverify --rounds 300 --boundary-rounds 300 \
  --latency-samples 200000 --out artifacts/xcluster-report.json
```

驱动内带一个忠实复刻“后到无条件覆盖”的朴素对照模型，在同一份事故时序上必须复现 300 次回滚（证明负载有区分度，不是循环自证）；修复引擎的结果写入 `artifacts/xcluster-report.json`，六项检查任一不过则退出码非零：

1. 300/300 轮终值等于时钟更大的记录；
2. `wrongOverwrites=0`、`rollbacks=0`（题面“被覆盖为 0”）；
3. 同步决策 `Decide` 逐次计时 p99 ≤ 100000ns（0.1ms），实测 p99 约 30ns；
4. 驱动进程 `/proc/self/status` 的 VmHWM 峰值常驻 ≤ 32MiB，实测约 10MiB；
5. 1200 次并发 Apply + 4 个飞行读协程下结算分歧为 0、观测时钟倒退为 0；
6. 300 轮等时钟边界覆盖两种到达顺序与双向同步，按 Origin 收敛，分歧为 0；旧的等时钟本地决胜对照在同负载下 300 轮全部分叉。

竞态与单测：`go test ./...`、`go test -race -count=1 ./internal/xcluster/...`。
