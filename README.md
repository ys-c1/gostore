# gostore

分布式一致性与复制骨架，20 个模块：任期、日志匹配、提交、选举、领导租约、复制流水线、快照、成员变更、冲突解决、向量时钟、法定人数、租约读、幂等、分片、跨域复制、墓碑、反熵、校验、崩溃恢复、批量管道、分片亲和。

## 块级分层对账与定点修复（`internal/reconcile`）

针对“两副本各 60GB、旧方案按 1GB 整段摘要比对、一段不一致就整段重传、一次核对传 60GB”的问题，新增真实可用的块级对账引擎：

- **块级单位**：固定块（默认 1MiB）切分，只传输摘要不一致的块，修复后逐块校验 128bit 指纹并写入。
- **分层摘要剪枝**：双种子 xxHash64（128bit 块指纹）+ F 叉（默认 32）摘要树；自顶向下只交换不一致子树的子摘要向量，元数据与差异块数量同阶，单块差异路径仅数轮小报文。
- **精确计量**：帧协议（类型+长度前缀的紧凑二进制编码）跑在 `net.Pipe` 上，`CountingConn` 统计每个方向的真实线报字节（含帧头），传输量口径可复现。
- **有界资源**：并行扫描、每 worker 复用块缓冲、摘要用紧凑 `[16]byte` 数组；60GB/1MiB 块的树仅约 1MB 级。
- **并发安全**：会话无共享可变状态，同一源副本可被多个核对会话并发读取；`go test -race` 覆盖并发计数一致性。
- **边界不退化**：两端根摘要一致时走 3 帧快路径（实测线报 62 字节、零块传输），仍完成两端全量扫描。

验收六条标准（只传不一致块、传输量 ≤ 不一致量 1.2 倍、60GB 一次核对 ≤ 5 分钟、常驻内存 ≤ 64MiB、并发观测块数一致、完全一致边界不退化）由 `cmd/reconcheck` 编排为带门限的 JSON 报告，并有旧 1GB 段方案的同构事故对照（每 1GiB 段坏一个块 → 旧方案重传恰好 60GiB）。

```bash
make test                 # 全量单测（含 reconcile 的端到端/并发/已知向量测试）
make acceptance           # vet + 全量 test + reconcile -race + 128MiB 门限驱动（秒级）
make acceptance-full      # 真实 2×60GiB 全尺度验收（数分钟，证据见 reports/reconcile/）
```

单独运行驱动：

```bash
go run ./cmd/reconcheck --profile accept --out reports/reconcile/accept-report.json
go run ./cmd/reconcheck --profile full   --out reports/reconcile/full-report.json
```

报告与实测证据：`reports/reconcile/`（`accept-report.json`、`full-report.json`、各日志与 `README.md`）。
