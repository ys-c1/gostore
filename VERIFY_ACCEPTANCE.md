# verify 模块验收：8 处静默损坏的全量检出与零错误读出

题面：块校验发现 8 处静默损坏，但旧链路只有 3 处被上报，剩下 5 处被读路径当成正确内容读出。
验收口径：损坏检测 100%、错误内容为 0、校验耗时 0.1 毫秒以内、常驻内存 32MB 以内；
并发校验观测结果一致；校验和为 0 这一边界上不退化。

复现入口：

```bash
bash scripts/verify_verify.sh        # gofmt/vet/全仓库测试/-race/基准/量化门禁，约 1 分钟
go run ./cmd/store verify            # 8/3/5 事故口径现场演示（退出码即结论）
go run ./cmd/verifycheck             # 量化门禁，写 reports/verify/accept.json 与 summary.json
go test -race -count=1 ./internal/verify/
go test -bench='Benchmark' -run='^$' ./internal/verify/
```

最近一次完整运行：2026-12-12 03:37 (+08:00)，Go go1.26.8 linux/amd64，
13th Gen Intel i7-13620H（16 逻辑核），WSL2 Ubuntu-26.04。脚本退出码 0，
`reports/verify/summary.json` 中 9 项门禁全部 `pass=true`。

## 1. 口径与实测对照

| 验收要求 | 门槛 | 本次实测（脚本运行，accept.json） | 结论 |
|---|---|---|---|
| 损坏检测 | 8/8 = 100%，编号一致 | 检出 `[7 12 18 26 33 41 52 64]`，8/8，`exactMatch=true` | PASS |
| 错误内容 | 0 处 | 读路径审计 `wrongContent=0`；8 个损坏块全部返回 `nil, ErrCorrupt`；57 个健康块与 Golden 逐字节一致 | PASS |
| 单块校验耗时 | p95 ≤ 100 µs（0.1ms） | 4KiB 块、3001 样本：median 0.143µs，p95 0.187µs，p99 0.189µs | PASS（约 500 倍余量） |
| 整场景批量耗时 | 典型 ≤ 100µs | 65 块≈256KiB、1001 样本：median 7.829µs，p95 8.023µs | PASS（约 13 倍余量） |
| 常驻内存 | VmHWM ≤ 32 MiB | VmRSS=7.41MiB，VmHWM=7.41MiB，HeapAlloc=0.88MiB | PASS（4 倍余量） |
| 并发结果一致 | 任意并发下编号向量相同、计数恒等 | 16 worker×50 轮=800 次纯校验，不一致 0；共享 Verifier 16×10：blocks=10400、corrupt=1280、上报=1280，恒等式成立；`go test -race -count=3` 通过 | PASS |
| 校验和为 0 边界 | 不退化 | 空块 CRC=0 判健康；`"abc"` 配 0 标签检出（CRC=0x352441c2）；骨架 `Block` 三组零值比较正确；场景 5 个零标签损坏 5/5 检出；合法零块 ID 1001 未误报 | PASS |
| 事故场景保真 | 旧行为恰为 3 上报 / 5 错误读出 | 旧模型上报 `[7 12 18]`，错误读出 `[26 33 41 52 64]`，正常交付 57 块 | PASS |
| 流式长稳 | 多轮结果一致、堆不增长 | 帧流 500 轮 / 32500 帧 / 125MiB，500/500 向量相同，耗时 7.9ms，HeapAlloc 1.18→0.86MiB | PASS |

连续 5 次直接运行编译后的 `bin/verifycheck`，`overall_pass` 均为 true，
单块 p95 在 0.145–0.204µs 之间，批量 median 在 7.82–7.88µs，VmHWM 在 7.36–7.64MiB。
分位统计里的个别 max 离群（单块最大 17.7µs、批量最大 156µs）来自调度抢占，
不影响 p95/median 门禁；这也是耗时门用分位而非单次 max 的原因。

基准（`-benchtime=200ms`，脚本日志 `reports/verify/go-bench.log`）：

```text
BenchmarkChecksum4K-16     2018560    116.9 ns/op    35037.38 MB/s
BenchmarkVerifyBlock4K-16  2046853    116.6 ns/op    35115.70 MB/s
BenchmarkVerifyScene64-16    29475    8590 ns/op     30518.33 MB/s
```

## 2. 8/3/5 场景是怎么构造的

场景由 `internal/verify/scene.go` 的 `BuildAcceptanceScene` 固定种子生成，
包内测试和 `cmd/verifycheck` 共用同一份构造，不存在两套口径：

- 64 个 4KiB 块（ID 1..64），载荷按块编号播种的 xorshift32 生成，
  写入时记录 CRC32-IEEE；另加 1 个合法空块（ID 1001，空载荷 CRC32 恰为 0）。
- 注入 8 处损坏，编号固定为 `[7, 12, 18, 26, 33, 41, 52, 64]`：

| 编号 | 注入方式 | 旧行为结果 | 修复后结果 |
|---|---|---|---|
| 7, 12, 18 | 单比特翻转，保留原非零标签 | 重算不符，进入旧上报链路（3 处） | 检出，ReadBlock 返回 ErrCorrupt |
| 26, 33, 41, 52, 64 | 多比特翻转且校验和标签清零 | `Sum==0` 被当成“无校验”跳过，损坏内容原样读出（5 处错误内容） | 无条件重算：computed≠stored(0)，5/5 检出，不交付内容 |

单字节非零翻转对 CRC-32 必然改变校验和（CRC 对 ≤32 位突发错误的检测保证），
所以每一处注入在正确实现下都确定可检出，不依赖概率。

`RunLegacyBaseline` 是刻意保留的事故对照模型，只用于验收，不是生产代码：
它复现旧链路的两个退化点——零值标签被当作“未设置校验”直接放行，
以及校验与交付顺序倒置（跳过校验的块直接进读路径）。
它的输出精确锁定题面的 3/5，证明验收场景确实覆盖了事故而不是自说自话。

## 3. 修复设计

骨架 `verify.go` 的 `Block{ID int; Sum, Now uint32}`、`Corrupt`、`Silent`
与原 `TestVerify` 原样保留，语义不变（`Sum != Now` 即损坏，按输入顺序返回编号）。
新增能力全部是加法：

- `block.go`：`Checksum`（CRC32-IEEE）、`DataBlock{ID, Data, Checksum}`、
  `Corruption{ID, Stored, Computed}`（实现 `error` 与 `Is(ErrCorrupt)`，
  支持 `errors.Is/As`）、`VerifyBlock`、`VerifyBlocks`（扫完整个批次，
  不因首个损坏提前返回）、`ReadBlock`（先校验后交付，失败返回 `nil`+错误）。
- `verifier.go`：`Reporter`/`ReporterFunc`/并发安全的 `SliceReporter`，
  以及 `Verifier`——纯校验内核无共享状态；计数用 `atomic.Int64`；
  上报回调在内部锁内串行化，并发下每个损坏恰好上报一次；`Stats()` 给一致快照。
- `stream.go`：12 字节帧头（ID/Checksum/Length，大端）+ 载荷的帧格式，
  `EncodeFrame` 与 `VerifyFrames`。流式校验只复用一个不超过 `maxPayload`
  （默认 1MiB）的缓冲，内存与流长度无关；截断返回 `ErrTruncatedFrame`，
  畸形长度返回 `ErrFrameTooLarge`。
- `scene.go`：上述确定性场景、旧基线与 `AuditReadPath` 读路径审计。

关键正确性选择：校验永远是“重算 + 无条件相等比较”。`0` 只是 uint32 的一个取值，
不是“无校验”哨兵；空块的合法零和与零标签损坏在同一套比较下分别得到健康/损坏。
读路径在任何情况下都不会在校验失败时返回字节，从结构上把“错误内容”钉死为 0。

性能上热路径是一次硬件加速 CRC32 + 比较，无堆分配（基准约 117ns/4KiB）；
批量与流式都不复制/缓存全量数据，因此耗时与内存都随块大小而非块总数失控。

## 4. 测试与产物

- `internal/verify/verify_test.go`：原有骨架测试，未改动。
- `internal/verify/acceptance_test.go`：12 个用例，覆盖场景确定性、8/8 检出、
  零错误读出、旧基线 3/5 保真、零和边界矩阵、错误 `Is/As`、
  16 worker 并发结果一致、共享 Verifier 计数/上报恒等、帧流 50 轮一致、
  截断/超大帧、0.1ms 延迟门与整场景防回归。
- `internal/verify/bench_test.go`：三个基准。
- `cmd/verifycheck/main.go`：9 项量化门禁，输出 `reports/verify/accept.json`
  （全量明细）与 `summary.json`（门禁摘要，任一失败退出码 1）。
- `cmd/store/main.go`：新增 `gostore verify` 现场演示；`gostore demo`
  与无参用法保持原 quorum 输出不变。
- `scripts/verify_verify.sh`：一键复现；`Makefile` 增加 `make verify`/`make accept`。
- `.gitignore` 忽略 `/bin/` 构建产物。

## 5. 复现与判读

```bash
cd /home/ys/feedback/uidreczz28kB04xPp1Z
bash scripts/verify_verify.sh
# 期望结尾打印 VERIFY_VERIFY_OK；summary.json 中 overall_pass=true。
```

脚本依次执行 gofmt（仅交付包）、`go vet`、`go test -count=1 ./...`
（全仓库 42 个包）、`go test -race ./internal/verify/`、基准、
构建 `bin/verifycheck`、`go run ./cmd/store verify`、量化门禁，
最后用 `python3 -I` 读 `summary.json` 打印并在有失败门时以非零码退出。
所有日志在 `reports/verify/`。
