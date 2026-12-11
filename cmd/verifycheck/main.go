// Command verifycheck 是 gostore/internal/verify 的量化验收程序。
//
// 它用与包内验收测试完全相同的固定场景（8 处损坏 / 旧链路 3 上报 / 5 错误读出）
// 逐项裁定题面门槛：
//
//	损坏检测 100%、错误内容 0、单块校验 p95 ≤ 0.1ms、进程常驻 VmHWM ≤ 32MiB、
//	并发校验结果一致、校验和为 0 边界不退化、流式长稳不退化。
//
// 产物：-report 指定的 accept.json（全量明细）与同目录 summary.json（门禁摘要）。
// 任一硬门失败时退出码为 1。
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/verify"
)

const (
	latencyGateUs     = 100.0 // 0.1 毫秒
	memoryGateMiB     = 32.0  // 32 MiB
	heapGrowthMiBGate = 8.0
)

// Gate 是单条门禁的裁定结果。
type Gate struct {
	Pass   bool   `json:"pass"`
	Gate   string `json:"gate"`
	Actual string `json:"actual"`
}

// LatencyStats 是一组耗时样本的分位统计（单位微秒）。
type LatencyStats struct {
	Samples  int     `json:"samples"`
	MinUs    float64 `json:"minUs"`
	MedianUs float64 `json:"medianUs"`
	P95Us    float64 `json:"p95Us"`
	P99Us    float64 `json:"p99Us"`
	MaxUs    float64 `json:"maxUs"`
	MeanUs   float64 `json:"meanUs"`
}

type zeroBoundaryReport struct {
	Pass                  bool   `json:"pass"`
	EmptyZeroValid        bool   `json:"emptyZeroChecksumValid"`
	NonEmptyZeroDetected  bool   `json:"nonEmptyZeroTagDetected"`
	PairZeroBoundary      bool   `json:"pairApiZeroBoundary"`
	SceneZeroTagsDetected int    `json:"sceneZeroTagCorruptionsDetected"`
	SceneZeroTagsTotal    int    `json:"sceneZeroTagCorruptionsTotal"`
	ZeroHealthyNotFlagged bool   `json:"legitimateZeroBlockNotFlagged"`
	Detail                string `json:"detail"`
}

type concurrencyReport struct {
	Workers          int   `json:"workers"`
	RoundsPerWorker  int   `json:"roundsPerWorker"`
	Observations     int64 `json:"observations"`
	CanonicalIDs     []int `json:"canonicalIds"`
	VectorMismatches int   `json:"vectorMismatches"`
	VectorsIdentical bool  `json:"vectorsIdentical"`
	SharedWorkers    int   `json:"sharedVerifierWorkers"`
	SharedRounds     int   `json:"sharedRoundsPerWorker"`
	SharedBlocks     int64 `json:"sharedBlocks"`
	SharedCorrupt    int64 `json:"sharedCorrupt"`
	ReporterEvents   int   `json:"reporterEvents"`
	CountsExact      bool  `json:"countsExact"`
}

type streamSoakReport struct {
	Pass            bool    `json:"pass"`
	Passes          int     `json:"passes"`
	FramesTotal     int     `json:"framesTotal"`
	BytesProcessed  int64   `json:"bytesProcessed"`
	IdenticalPasses int     `json:"identicalPasses"`
	ElapsedMS       float64 `json:"elapsedMs"`
	HeapBeforeMiB   float64 `json:"heapBeforeMiB"`
	HeapAfterMiB    float64 `json:"heapAfterMiB"`
	HeapGrowthMiB   float64 `json:"heapGrowthMiB"`
}

type memoryReport struct {
	GateMiB      float64 `json:"gateMiB"`
	VmRSSMiB     float64 `json:"vmRssMiB"`
	VmHWMMiB     float64 `json:"vmHwmMiB"`
	HeapAllocMiB float64 `json:"heapAllocMiB"`
	HeapInuseMiB float64 `json:"heapInuseMiB"`
	Pass         bool    `json:"pass"`
}

// AcceptReport 是 accept.json 的完整结构。
type AcceptReport struct {
	OK           bool               `json:"ok"`
	GeneratedAt  string             `json:"generatedAt"`
	GoVersion    string             `json:"goVersion"`
	HostCPU      string             `json:"hostCpu"`
	Config       map[string]any     `json:"config"`
	Scene        sceneReport        `json:"scene"`
	Detection    detectionReport    `json:"detection"`
	ReadPath     readPathReport     `json:"readPath"`
	Legacy       legacyReport       `json:"legacyBaseline"`
	ZeroBoundary zeroBoundaryReport `json:"zeroChecksumBoundary"`
	Timing       timingReport       `json:"timing"`
	Concurrency  concurrencyReport  `json:"concurrency"`
	StreamSoak   streamSoakReport   `json:"streamSoak"`
	Memory       memoryReport       `json:"memory"`
	Gates        map[string]Gate    `json:"gates"`
}

type sceneReport struct {
	BlockSize      int   `json:"blockSize"`
	BlockCount     int   `json:"blockCount"`
	TotalBlocks    int   `json:"totalBlocks"`
	CorruptIDs     []int `json:"corruptIds"`
	ReportedIDs    []int `json:"legacyReportedIds"`
	ZeroTagIDs     []int `json:"legacyZeroTagIds"`
	ZeroBoundaryID int   `json:"zeroBoundaryBlockId"`
}

type detectionReport struct {
	DetectedIDs   []int   `json:"detectedIds"`
	ExpectedIDs   []int   `json:"expectedIds"`
	Detected      int     `json:"detected"`
	Expected      int     `json:"expected"`
	DetectionRate float64 `json:"detectionRatePercent"`
	ExactMatch    bool    `json:"exactMatch"`
}

type readPathReport struct {
	WrongContent   int   `json:"wrongContent"`
	ExplicitErrors int   `json:"explicitErrors"`
	HealthyExact   int   `json:"healthyExact"`
	WrongIDs       []int `json:"wrongIds"`
	ErroredIDs     []int `json:"erroredIds"`
}

type legacyReport struct {
	Reported    []int `json:"reportedIds"`
	WrongRead   []int `json:"wrongReadIds"`
	DeliveredOK int   `json:"deliveredOk"`
	Matches3of8 bool  `json:"matchesIncident3Reported"`
	Matches5of8 bool  `json:"matchesIncident5WrongRead"`
}

type timingReport struct {
	GateUs           float64      `json:"gateUs"`
	PerBlock4K       LatencyStats `json:"perBlock4K"`
	SceneBatch       LatencyStats `json:"sceneBatch65Blocks"`
	PerBlockGatePass bool         `json:"perBlockP95GatePass"`
	BatchGatePass    bool         `json:"batchMedianGatePass"`
	GuardSink        uint32       `json:"timingGuardSink"`
}

type summaryFile struct {
	OverallPass bool            `json:"overall_pass"`
	GeneratedAt string          `json:"generatedAt"`
	Gates       map[string]Gate `json:"gates"`
}

func main() {
	reportPath := flag.String("report", "reports/verify/accept.json", "全量验收报告输出路径")
	summaryPath := flag.String("summary", "reports/verify/summary.json", "门禁摘要输出路径")
	samples := flag.Int("samples", 3001, "单块/批次耗时采样数")
	workers := flag.Int("workers", 16, "并发一致性 worker 数")
	rounds := flag.Int("rounds", 50, "每 worker 纯校验轮数")
	sharedWorkers := flag.Int("shared-workers", 16, "共享 Verifier 并发 worker 数")
	sharedRounds := flag.Int("shared-rounds", 10, "每共享 worker 校验轮数")
	streamPasses := flag.Int("stream-passes", 500, "帧流重复校验轮数（每轮 65 帧）")
	flag.Parse()

	now := time.Now()
	s := verify.BuildAcceptanceScene()
	gates := map[string]Gate{}
	failures := 0
	addGate := func(name, gateCriteria, actual string, pass bool) {
		gates[name] = Gate{Pass: pass, Gate: gateCriteria, Actual: actual}
		mark := "PASS"
		if !pass {
			mark = "FAIL"
			failures++
		}
		fmt.Printf("  [%s] %s\n         门槛: %s\n         实测: %s\n", mark, name, gateCriteria, actual)
	}

	fmt.Println("===== gostore/internal/verify 量化验收 =====")
	fmt.Printf("时间: %s  Go: %s  CPU: %s\n", now.Format(time.RFC3339), runtime.Version(), hostCPU())

	// ---------- 1. 损坏检测 100% ----------
	detected := verify.VerifyBlocks(s.Disk)
	detectedIDs := verify.CorruptIDs(detected)
	exactMatch := equalInts(detectedIDs, s.CorruptIDs)
	rate := 0.0
	if len(s.CorruptIDs) > 0 {
		rate = float64(len(detectedIDs)) / float64(len(s.CorruptIDs)) * 100
	}
	addGate("detection_100_percent",
		fmt.Sprintf("8 处损坏全部检出且编号一致（检出率 100%%）"),
		fmt.Sprintf("检出 %d/%d = %.0f%%，IDs=%v", len(detectedIDs), len(s.CorruptIDs), rate, detectedIDs),
		exactMatch && len(detectedIDs) == len(s.CorruptIDs))

	// ---------- 2. 读路径错误内容为 0 ----------
	audit := verify.AuditReadPath(s)
	addGate("zero_wrong_content",
		"任何损坏块都不返回内容；错误内容读数 = 0",
		fmt.Sprintf("错误内容=%d（%v），明确报错=%d（%v），健康逐字节一致=%d",
			audit.WrongContent, audit.WrongIDs, audit.ExplicitErrors, audit.ErroredIDs, audit.HealthyExact),
		audit.WrongContent == 0 && audit.ExplicitErrors == len(s.CorruptIDs))

	// ---------- 3. 旧事故基线 3/5 复现（场景保真） ----------
	leg := verify.RunLegacyBaseline(s)
	leg3 := equalInts(leg.Reported, s.ReportedIDs)
	leg5 := equalInts(leg.WrongRead, s.ZeroTagIDs)
	addGate("legacy_scene_fidelity_3_reported_5_wrong",
		"旧行为模型恰好复现 3 处上报、5 处错误读出",
		fmt.Sprintf("旧上报=%v（期望 %v）；旧错误读出=%v（期望 %v）；正常交付=%d",
			leg.Reported, s.ReportedIDs, leg.WrongRead, s.ZeroTagIDs, leg.DeliveredOK),
		leg3 && leg5 && len(leg.Reported) == 3 && len(leg.WrongRead) == 5)

	// ---------- 4. 校验和为 0 边界 ----------
	zb := evaluateZeroBoundary(s, detected)
	addGate("zero_checksum_boundary_no_regression",
		"Sum/Checksum==0 边界：合法零和块放行，零标签损坏必检出，骨架 Pair API 不退化",
		zb.Detail, zb.Pass)

	// ---------- 5. 耗时 ≤ 0.1ms ----------
	block4K := s.Golden[0]
	var guard uint32
	perBlock := measureLatency(*samples, 200, func() {
		c, ok := verify.VerifyBlock(block4K)
		if ok {
			guard ^= c.Computed ^ 0xFFFFFFFE // 健康块 c 为零值
		} else {
			guard ^= c.Computed
		}
	})
	batch := measureLatency(*samples/3+1, 50, func() {
		cs := verify.VerifyBlocks(s.Disk)
		for _, c := range cs {
			guard ^= c.Computed
		}
	})
	perBlockGate := perBlock.P95Us <= latencyGateUs
	batchGate := batch.MedianUs <= latencyGateUs
	addGate("latency_per_block_p95_le_100us",
		fmt.Sprintf("单块 %dKiB 校验 p95 ≤ %.0f µs（0.1ms）", verify.SceneBlockSize/1024, latencyGateUs),
		fmt.Sprintf("min=%.3f median=%.3f p95=%.3f p99=%.3f max=%.3f µs（%d 样本）",
			perBlock.MinUs, perBlock.MedianUs, perBlock.P95Us, perBlock.P99Us, perBlock.MaxUs, perBlock.Samples),
		perBlockGate)
	addGate("latency_scene_batch_median_le_100us",
		fmt.Sprintf("整场景 %d 块（≈%dKiB）批量校验 median ≤ %.0f µs",
			len(s.Disk), verify.SceneBlockSize*verify.SceneBlockCount/1024, latencyGateUs),
		fmt.Sprintf("median=%.3f p95=%.3f max=%.3f µs（%d 样本）",
			batch.MedianUs, batch.P95Us, batch.MaxUs, batch.Samples),
		batchGate)

	// ---------- 6. 并发一致性 ----------
	conc := runConcurrency(s, *workers, *rounds, *sharedWorkers, *sharedRounds)
	addGate("concurrent_results_consistent",
		fmt.Sprintf("%d worker×%d 轮并发校验，观测编号向量全部一致；共享 Verifier 计数恒等",
			*workers, *rounds),
		fmt.Sprintf("纯校验观测=%d 次，不一致=%d；共享 %d×%d：blocks=%d corrupt=%d 上报事件=%d countsExact=%v",
			conc.Observations, conc.VectorMismatches, conc.SharedWorkers, conc.SharedRounds,
			conc.SharedBlocks, conc.SharedCorrupt, conc.ReporterEvents, conc.CountsExact),
		conc.VectorsIdentical && conc.CountsExact && conc.VectorMismatches == 0)

	// ---------- 7. 流式长稳 + 有界内存路径 ----------
	soak := runStreamSoak(s, *streamPasses)
	addGate("stream_soak_consistent",
		fmt.Sprintf("帧流重复 %d 轮（每轮 %d 帧）损坏向量逐轮相同，堆增长 < %.0fMiB",
			*streamPasses, len(s.Disk), heapGrowthMiBGate),
		fmt.Sprintf("相同轮次=%d/%d，总帧=%d，载荷=%.1fMiB，耗时=%.1fms，堆 %.3f→%.3fMiB（增长 %.3f）",
			soak.IdenticalPasses, soak.Passes, soak.FramesTotal,
			float64(soak.BytesProcessed)/(1<<20), soak.ElapsedMS,
			soak.HeapBeforeMiB, soak.HeapAfterMiB, soak.HeapGrowthMiB),
		soak.Pass)

	// ---------- 8. 常驻内存 ≤ 32MB ----------
	mem := readMemory()
	addGate("resident_memory_hwm_le_32mib",
		fmt.Sprintf("验收进程 VmHWM ≤ %.0f MiB", memoryGateMiB),
		fmt.Sprintf("VmRSS=%.2f MiB VmHWM=%.2f MiB HeapAlloc=%.2f MiB HeapInuse=%.2f MiB",
			mem.VmRSSMiB, mem.VmHWMMiB, mem.HeapAllocMiB, mem.HeapInuseMiB),
		mem.Pass)

	overall := failures == 0
	fmt.Printf("\n===== 门禁汇总：%d 项，失败 %d，overall_pass=%v =====\n", len(gates), failures, overall)
	for name, g := range gates {
		fmt.Printf("  [%s] %s\n", mark(g.Pass), name)
	}

	report := AcceptReport{
		OK:          overall,
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
		HostCPU:     hostCPU(),
		Config: map[string]any{
			"samples":           *samples,
			"workers":           *workers,
			"rounds":            *rounds,
			"sharedWorkers":     *sharedWorkers,
			"sharedRounds":      *sharedRounds,
			"streamPasses":      *streamPasses,
			"latencyGateUs":     latencyGateUs,
			"memoryGateMiB":     memoryGateMiB,
			"heapGrowthGateMiB": heapGrowthMiBGate,
		},
		Scene: sceneReport{
			BlockSize:      s.BlockSize,
			BlockCount:     verify.SceneBlockCount,
			TotalBlocks:    len(s.Disk),
			CorruptIDs:     s.CorruptIDs,
			ReportedIDs:    s.ReportedIDs,
			ZeroTagIDs:     s.ZeroTagIDs,
			ZeroBoundaryID: s.ZeroBoundaryID,
		},
		Detection: detectionReport{
			DetectedIDs: detectedIDs, ExpectedIDs: s.CorruptIDs,
			Detected: len(detectedIDs), Expected: len(s.CorruptIDs),
			DetectionRate: rate, ExactMatch: exactMatch,
		},
		ReadPath: readPathReport{
			WrongContent: audit.WrongContent, ExplicitErrors: audit.ExplicitErrors,
			HealthyExact: audit.HealthyExact, WrongIDs: audit.WrongIDs, ErroredIDs: audit.ErroredIDs,
		},
		Legacy: legacyReport{
			Reported: leg.Reported, WrongRead: leg.WrongRead, DeliveredOK: leg.DeliveredOK,
			Matches3of8: leg3, Matches5of8: leg5,
		},
		ZeroBoundary: zb,
		Timing: timingReport{
			GateUs: latencyGateUs, PerBlock4K: perBlock, SceneBatch: batch,
			PerBlockGatePass: perBlockGate, BatchGatePass: batchGate, GuardSink: guard,
		},
		Concurrency: conc,
		StreamSoak:  soak,
		Memory:      mem,
		Gates:       gates,
	}
	if err := writeJSON(*reportPath, report); err != nil {
		fmt.Fprintf(os.Stderr, "写报告 %s 失败：%v\n", *reportPath, err)
		os.Exit(2)
	}
	summary := summaryFile{OverallPass: overall, GeneratedAt: report.GeneratedAt, Gates: gates}
	if err := writeJSON(*summaryPath, summary); err != nil {
		fmt.Fprintf(os.Stderr, "写摘要 %s 失败：%v\n", *summaryPath, err)
		os.Exit(2)
	}
	fmt.Printf("报告已写入：%s\n摘要已写入：%s\n", *reportPath, *summaryPath)
	if !overall {
		os.Exit(1)
	}
}

func mark(pass bool) string {
	if pass {
		return "PASS"
	}
	return "FAIL"
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// measureLatency 先 warmup 再逐次计时，返回样本分位统计。
func measureLatency(samples, warmup int, fn func()) LatencyStats {
	for i := 0; i < warmup; i++ {
		fn()
	}
	durs := make([]time.Duration, samples)
	var sum time.Duration
	for i := 0; i < samples; i++ {
		start := time.Now()
		fn()
		durs[i] = time.Since(start)
		sum += durs[i]
	}
	sorted := append([]time.Duration(nil), durs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	us := func(d time.Duration) float64 { return float64(d.Nanoseconds()) / 1000.0 }
	quantile := func(q float64) float64 {
		idx := int(float64(len(sorted)-1) * q)
		return us(sorted[idx])
	}
	return LatencyStats{
		Samples:  samples,
		MinUs:    us(sorted[0]),
		MedianUs: quantile(0.50),
		P95Us:    quantile(0.95),
		P99Us:    quantile(0.99),
		MaxUs:    us(sorted[len(sorted)-1]),
		MeanUs:   us(sum / time.Duration(samples)),
	}
}

func evaluateZeroBoundary(s verify.AcceptanceScene, detected []verify.Corruption) zeroBoundaryReport {
	r := zeroBoundaryReport{}
	// 1) 空内容 + 0 标签合法。
	_, ok := verify.VerifyBlock(verify.DataBlock{ID: s.ZeroBoundaryID, Data: []byte{}, Checksum: 0})
	r.EmptyZeroValid = ok
	// 2) 非空内容 + 0 标签必检出，且重算值固定（"abc" 的 CRC32-IEEE）。
	c, okABC := verify.VerifyBlock(verify.DataBlock{ID: -1, Data: []byte("abc"), Checksum: 0})
	r.NonEmptyZeroDetected = !okABC && c.Computed == 0x352441c2
	// 3) 骨架 Pair API 的 0 边界。
	pairOK := len(verify.Corrupt([]verify.Block{{ID: 1, Sum: 0, Now: 0}})) == 0 &&
		len(verify.Corrupt([]verify.Block{{ID: 2, Sum: 5, Now: 0}})) == 1 &&
		len(verify.Corrupt([]verify.Block{{ID: 3, Sum: 0, Now: 9}})) == 1
	r.PairZeroBoundary = pairOK
	// 4) 场景 5 个零标签损坏全部在检出集合中且 Stored==0。
	byID := map[int]verify.Corruption{}
	for _, c := range detected {
		byID[c.ID] = c
	}
	gotZero := 0
	for _, id := range s.ZeroTagIDs {
		if c, ok := byID[id]; ok && c.Stored == 0 && c.Computed != 0 {
			gotZero++
		}
	}
	r.SceneZeroTagsDetected = gotZero
	r.SceneZeroTagsTotal = len(s.ZeroTagIDs)
	_, r.ZeroHealthyNotFlagged = byID[s.ZeroBoundaryID]
	r.ZeroHealthyNotFlagged = !r.ZeroHealthyNotFlagged
	r.Pass = r.EmptyZeroValid && r.NonEmptyZeroDetected && r.PairZeroBoundary &&
		gotZero == len(s.ZeroTagIDs) && r.ZeroHealthyNotFlagged
	r.Detail = fmt.Sprintf(
		"空块零和合法=%v；非空零标签检出=%v(CRC abc=%#08x)；Pair 零边界=%v；场景零标签 %d/%d 检出；合法零块未误报=%v",
		r.EmptyZeroValid, r.NonEmptyZeroDetected, uint32(0x352441c2), r.PairZeroBoundary,
		gotZero, len(s.ZeroTagIDs), r.ZeroHealthyNotFlagged)
	return r
}

func runConcurrency(s verify.AcceptanceScene, workers, rounds, sharedWorkers, sharedRounds int) concurrencyReport {
	r := concurrencyReport{
		Workers: workers, RoundsPerWorker: rounds, CanonicalIDs: append([]int(nil), s.CorruptIDs...),
		SharedWorkers: sharedWorkers, SharedRounds: sharedRounds,
	}
	canonical := append([]int(nil), s.CorruptIDs...)
	var mismatch int64
	var observations int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				got := verify.CorruptIDs(verify.VerifyBlocks(s.Disk))
				atomic.AddInt64(&observations, 1)
				if !equalInts(got, canonical) {
					atomic.AddInt64(&mismatch, 1)
				}
			}
		}()
	}
	wg.Wait()
	r.Observations = observations
	r.VectorMismatches = int(mismatch)
	r.VectorsIdentical = mismatch == 0 && observations == int64(workers*rounds)

	rep := verify.NewSliceReporter()
	v := verify.NewVerifier(rep)
	var swg sync.WaitGroup
	for w := 0; w < sharedWorkers; w++ {
		swg.Add(1)
		go func() {
			defer swg.Done()
			for i := 0; i < sharedRounds; i++ {
				_ = v.Verify(s.Disk)
			}
		}()
	}
	swg.Wait()
	st := v.Stats()
	r.SharedBlocks = st.Blocks
	r.SharedCorrupt = st.Corrupt
	r.ReporterEvents = rep.Len()
	wantBlocks := int64(sharedWorkers*sharedRounds) * int64(len(s.Disk))
	wantCorrupt := int64(sharedWorkers*sharedRounds) * int64(len(s.CorruptIDs))
	r.CountsExact = st.Blocks == wantBlocks && st.Corrupt == wantCorrupt &&
		st.Healthy == st.Blocks-st.Corrupt && st.Reports == st.Corrupt &&
		r.ReporterEvents == int(wantCorrupt)
	return r
}

func runStreamSoak(s verify.AcceptanceScene, passes int) streamSoakReport {
	r := streamSoakReport{Passes: passes}
	var frameBuf bytes.Buffer
	for _, b := range s.Disk {
		_ = verify.EncodeFrame(&frameBuf, verify.Frame{ID: uint32(b.ID), Checksum: b.Checksum, Data: b.Data})
	}
	canonical := append([]int(nil), s.CorruptIDs...)

	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	r.HeapBeforeMiB = float64(before.HeapAlloc) / (1 << 20)

	start := time.Now()
	identical := 0
	totalFrames := 0
	var totalBytes int64
	for p := 0; p < passes; p++ {
		res, err := verify.VerifyFrames(bytes.NewReader(frameBuf.Bytes()), verify.NewSliceReporter(), 0)
		if err != nil {
			r.Pass = false
			return r
		}
		totalFrames += res.Frames
		totalBytes += res.Bytes
		if equalInts(verify.CorruptIDs(res.Corrupt), canonical) {
			identical++
		}
	}
	r.ElapsedMS = float64(time.Since(start).Microseconds()) / 1000.0
	r.FramesTotal = totalFrames
	r.BytesProcessed = totalBytes
	r.IdenticalPasses = identical

	var after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&after)
	r.HeapAfterMiB = float64(after.HeapAlloc) / (1 << 20)
	r.HeapGrowthMiB = r.HeapAfterMiB - r.HeapBeforeMiB
	r.Pass = identical == passes && r.HeapGrowthMiB < heapGrowthMiBGate
	return r
}

func readMemory() memoryReport {
	r := memoryReport{GateMiB: memoryGateMiB}
	if status, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, line := range strings.Split(string(status), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			val, err := strconv.ParseFloat(fields[1], 64)
			if err != nil {
				continue
			}
			switch fields[0] {
			case "VmRSS:":
				r.VmRSSMiB = val / 1024 // kB → MiB
			case "VmHWM:":
				r.VmHWMMiB = val / 1024
			}
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	r.HeapAllocMiB = float64(ms.HeapAlloc) / (1 << 20)
	r.HeapInuseMiB = float64(ms.HeapInuse) / (1 << 20)
	r.Pass = r.VmHWMMiB > 0 && r.VmHWMMiB <= memoryGateMiB
	return r
}

func hostCPU() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return runtime.GOARCH
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "model name") {
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return runtime.GOARCH
}

func writeJSON(path string, v any) error {
	if dir := dirOf(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func dirOf(p string) string {
	i := strings.LastIndex(p, "/")
	if i <= 0 {
		return ""
	}
	return p[:i]
}
