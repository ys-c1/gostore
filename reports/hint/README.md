# internal/hint 提示补送验收

## 事故
目标节点离线期间产生的 1200 条写被记成提示（hint）；节点回来时，提示被
统一按恢复时刻判定或被重打了时间戳，于是全部超过补送时限、集体过期，
数据丢失。

## 修复要点（`internal/hint`）
- 每条提示保留写入时刻 `AtMs`，TTL 逐条从 `AtMs` 起算；入队、容量满
  重试、补送失败回滚都不重打时间戳。
- `Queue`：按目标分组、容量有界（满时 `ErrFull` 显式拒绝而非静默丢弃）、
  并发安全；`Pending`/`CountPending` 在途提示仍计入，观测数不会抖动。
- `Replay`：并发补送引擎，单目标 FIFO、按 `BatchSize` 分批；一次补送内
  固定判定时刻，补送耗时推进不会让时限内的提示半途过期。
- 严格边界：`now == AtMs+TTL`（剩余 0ms）即过期，无 1ms 宽限。

## 验收口径与实测
| 口径 | 门限 | 实测 |
|---|---|---|
| 时限内全部补送 | 丢失 0 | delivered=1200，loss=0，duplicates=0 |
| 补送耗时 | ≤ 10s | 1200 条记录+补送 < 1ms（真实时钟） |
| 常驻内存 | ≤ 32MB | 干净子进程 VmHWM ≈ 3.8MB |
| 并发观测一致 | 不自洽快照 0 | 3300+ 次快照全部自洽，最终 0，重复 0 |
| 恰好到期边界 | 严格过期 | now==AtMs+TTL 判过期；表 3 点全部正确 |
| 事故可复现 | 朴素实现丢 1200 | naive_restamped_expired=1200 |

## 复跑
```bash
bash reports/hint/verify.sh    # 或 make accept
```
报告落 `reports/hint/accept.json`，日志在 `reports/hint/logs/`。
