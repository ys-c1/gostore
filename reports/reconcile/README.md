# 块级分层对账 — 验收证据

## 事故与目标

两副本各 60GB。旧核对把整段 1GB 的摘要直接拿来比：一段不一致就整段重传；在“每个 1GB 段里坏一个 1MiB 块”的同构形态下，60 个段全部被判不一致，一次核对传输恰好 60GB。

新引擎 `internal/reconcile`（命令 `cmd/reconcheck`）把核对粒度降到 **1MiB 块**，用 **128bit 双种子 xxHash64 块指纹 + F=32 分层摘要树自顶向下剪枝**，只拉取摘要不一致的块；协议为紧凑二进制帧，跑在 `net.Pipe` 上，`CountingConn` 对每个方向的真实线报字节（含帧头）精确计数。

## 复现命令

```bash
make test                 # 全量 go test ./...（含 reconcile 16 个测试函数）
make acceptance            # vet + 全量 test + reconcile -race + 128MiB 门限驱动（约 2s 驱动）
make acceptance-full       # 上述检查 + 真实 2×60GiB 全尺度验收（约 90s 驱动 + 夹具复制）
# 或分步：
go build -trimpath -ldflags="-s -w" -o artifacts/reconcile/reconcheck ./cmd/reconcheck
./artifacts/reconcile/reconcheck --profile accept --out reports/reconcile/accept-report.json
./artifacts/reconcile/reconcheck --profile full   --out reports/reconcile/full-report.json
```

`make acceptance` 退出码 0 即七道门全过；脚本末尾用 Python 复核 JSON 的 `pass`。

## 六条验收标准（2026-12-12 06:45–06:46，WSL2 Ubuntu 26.04 / Go 1.26.8 / 16 核 / /dev/sdd SSD）

### 全尺度实测（`full-report.json`，真实 2×60GiB 文件）

夹具：`~/recon-data-gostore-reconcile/a.bin` 为 60GiB 确定性 workload；`b.bin` 由 `a.bin` 整盘复制后，在**每个 1GiB 段的第 37 个 1MiB 块**注入差异（块下标 `s*1024+37`，s=0..59），共 60 个差异块 = **60MiB 不一致量**，与题面事故同构。

| 验收条 | 门限 | 实测 | 结论 |
| --- | --- | --- | --- |
| 只传不一致的块 | 载荷==差异块、修复后一致 | 计划/传输/校验均为恰好 60 块、`block_data_bytes=62,914,560=60MiB`；修复后第二次 60GB 全量核对 `DiffBlocks=0` | ✅ |
| 传输量 ≤ 不一致量 ×1.2 | ≤ 1.20 | `wire_bytes=62,982,493`（约 60.07MiB），比率 **1.00108×**（元数据+帧开销约 65KB） | ✅ |
| 一次核对 ≤ 5 分钟 | ≤ 300s | 事故差异核对 **25.57s**；修复后完全一致复核 **25.98s**（各含两端 120GB 全量扫描建库）；门值取最大 25.976s | ✅（约 11.5× 余量） |
| 常驻内存 ≤ 64MiB | VmHWM ≤ 64MiB | 精简驱动（`-trimpath -ldflags="-s -w"`）**VmHWM=47.20MiB（49,496,064 B）**，VmRSS≈12.0MiB，HeapAlloc≈3.0MiB | ✅ |
| 并发核对观测块数一致 | 不一致=0 | 12 个并发会话（各自独立目标文件）全部观测 `TotalBlocks=512 / DiffBlocks=7 / DiffBytes=458,752 / DiffIndices` 与顺序参照逐值相同；另 8 个并发建库根摘要完全一致；`-race` 通过 | ✅ |
| 完全一致边界不退化 | 零差异、极小流量、不超时 | 两端完全一致时走 3 帧快路径：`DiffBlocks=0`、**`WireBytes=62`**（RootReq 18 + Root 34 + Done 10），耗时 25.98s，无全量块列表、无回退重传 | ✅ |

### 旧方案对照（同一差异布局，证据门）

`LegacyPlanFromBlockDiffs` 按旧 1GiB 段模型推算：60 个差异块分属 60 个不同的 1GiB 段 → 60 段全不一致 → 旧方案重传 `64,424,509,440 B = 60GiB`，与题面“一次核完传了 60GB”精确吻合。新引擎同布局 Wire=62,982,493 B → **省流 1022.9×**。

### 缩小验收（`accept-report.json`，128MiB 夹具，`make acceptance` 当次）

| 场景 | 差异块 | 差异量 | Wire | 比率 | 耗时 | SHA256 修复核验 |
| --- | --- | --- | --- | --- | --- | --- |
| single-block（256KiB 块） | 1 | 256KiB | 262,878 B | 1.00280 | 16ms | 一致 |
| scattered-8 | 8 | 2MiB | 2,100,377 B | 1.00154 | 14ms | 一致 |
| dense-64 | 64 | 16MiB | 16,788,929 B | 1.00070 | 21ms | 一致 |
| identical | 0 | 0 | **62 B** | 0 | 13ms | 一致 |

并发：12 会话 / 12 一致 / 0 不匹配 / 0 修复失败 / 8 并发建库根一致；驱动 VmHWM=42.32MiB。旧 4MiB 段方案真实扫描同一 dense 布局：32 段全部命中、重传 128MiB，对新引擎 8.0×。

## 正确性与工程验证

- `internal/reconcile` 共 16 个测试函数：xxHash64 已知答案向量（含空串/单字符/31-32-33 字节边界/256B/1000B/1MiB lane 路径，与独立 Python 参照及公开标准向量一致）、空/非整块边界、单字节翻转定位、散布块+末块、1MiB 块比率门、8 路并发计数一致、8 路并发建库根一致、尺寸不符拒绝、真实磁盘文件修复、线报编解码往返、内存度量可读性、事故形态旧方案复现、smoke 验收编排。
- `go test -count=1 ./...`：全部 43 个包 ok；`go test -race -count=1 ./internal/reconcile/...`：ok（2.36s）；`go vet ./...` 干净；`gofmt -l` 无输出。
- 传输计量是真实字节：消息经 `encoding/binary` 编码为帧，经 `net.Pipe` 的 `Read/Write` 传输，`CountingConn` 在每个 `Write` 上累加；报告中的 `wire_bytes` 为两端写入之和，块帧字节与 `block_data_bytes` 分项可对账。
- 内存口径为独立精简驱动进程 `/proc/self/status` 的 `VmHWM`（峰值常驻）；`go test`/`-race` 测试二进制自身 RSS 可达百 MiB，不作为该指标口径（与同仓其他验收驱动一致）。

## 证据文件

| 文件 | 内容 |
| --- | --- |
| `full-report.json` | 60GB 全尺度七道门 + 两场景 + 并发 + 旧方案对照结构化结果（`pass: true`） |
| `accept-report.json` | 128MiB 门限驱动报告（`pass: true`） |
| `full-run.log` / `accept-run.log` | 驱动中文摘要与门限表 |
| `full-make.log` | `make acceptance-full` 全流程日志，末尾 `FULL_MAKE_EXIT=0` |
| `go-test-all.log` / `go-test-race-reconcile.log` / `go-vet.log` | 全量测试、race、vet 输出 |
| `../artifacts/reconcile/` | 精简驱动二进制与两份报告副本（`reconcheck`、`*-report.json`） |

## 设计要点与边界

1. **为什么 1.2× 在小差异下也成立**：元数据走剪枝树，单差异块的摘要交换路径长度为树高（60GB/1MiB/F=32 时 H=4），每节点仅回传 F 个 16B 摘要；60 个散布差异块的全部控制报文约 65KB，相对 60MiB 差异量开销 0.108%。
2. **碰撞与完整性**：块指纹为双种子 64bit（128bit）；接收端对每个拉回的块重算指纹并与源端随块声明值比对，长度/顺序也校验；修复完整性在缩小场景用 SHA-256 全量比对、在 60GB 场景用修复后第二次全量根核对证明。
3. **并发模型**：`Reconcile` 每次调用新建 `net.Pipe`、两棵树与缓冲，无会话级可变状态；共享 `Store` 的读路径（`*os.File.ReadAt` / `MemStore` RLock）可并发。
4. **已声明边界**：当前协议要求两副本等长（题面两副本各 60GB）；尺寸不符返回 `ErrSizeMismatch`。变长卷的网格填充是明确的扩展点。
5. **数据与计时口径**：60GB 夹具位于仓库外 `~/recon-data-gostore-reconcile/`（不进入 git）；`a.bin` 为预生成的 60GiB 文件（零值确定性内容），`b.bin` 每次全量复制后注入；计时只包裹 `Reconcile`（两端扫描+协议+修复），不含夹具生成/复制。重复运行 `make acceptance-full` 会重建 `b.bin` 并复现全部指标。
