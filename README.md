# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 操作日志断号回放（internal/oplog）

`internal/oplog` 在原有 `Gap`/`Replayable` 纯函数（语义与 `TestOplog` 保持不变）之上补齐了真正的回放链路：

- `Replay` / `ReplayStream`：按 `Seq` 严格连续回放，第一条记录作锚点；遇到首个断号（缺号 / 重复 / 回退）立即停止，返回可 `errors.As` 识别的 `*GapError`，违规记录及其后的所有记录都不执行；支持 `context` 取消与流式 `Source`（大日志不整载入，200 万条 0 分配）。
- `VersionedStore`：以 `Seq == version+1` 推进状态版本，是“错版本为 0”的第二层硬约束。
- `LegacyReplay`：保留“越过断号继续全量执行”的事故旧形态，并用严格连续前沿客观计量错版本次数，作为改前对照。
- `IncidentLog` / `NewIncidentSpec`：确定性构造题面语料——420 条记录（120 条连续前缀 + 300 条首断号后记录）、恰好 14 处断号与 14 个缺失序号；旧形态精确产生 300 次错版本，修复形态只应用前缀 120 条、错版本 0。

一键验收（gofmt、vet、全仓库 `go test ./...`、全仓库 `-race`、oplog 验收测试、`cmd/oplogverify` 六门量化门禁）：

```bash
bash scripts/verify.sh      # 或 make accept
go run ./cmd/store oplog    # 14 断号 / 300 错版本事故口径现场演示
```

量化报告在 `reports/oplog/accept.json` 与 `reports/oplog/summary.json`；设计说明与本轮实测数字见 `OPLOG_ACCEPTANCE.md`。
