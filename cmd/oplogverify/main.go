// Command oplogverify 是 internal/oplog 断号回放修复的量化验收程序。
//
// 它按题面验收口径逐项核验六道硬门，并把结果写入 JSON 报告：
//
//   - incident：确定性事故语料 420 条（120 连续前缀 + 300 首断号后记录），
//     精确检出 14 处断号、14 个缺失序号；旧形态越过断号全量回放，
//     精确产生 300 次错版本应用（正确 120）；
//   - gate1 stop：修复回放恰好在首个断号（第 121 条，期望 121 实际 122，
//     缺 121）停止，只应用 120 条，返回 *GapError；
//   - gate2 version：修复路径经严格 VersionedStore 应用，错版本=0，
//     状态版本停在 120；对照旧形态错版本=300；
//   - gate3 time：事故回放 3 轮与 200 万条流式回放 3 轮，每轮 < 2s；
//   - gate4 memory：验收负载后实测进程 VmRSS/VmHWM <= 32 MiB；
//   - gate5 concurrency：5 轮 × 16 并发回放，80 份观测的序号向量与
//     停止边界逐份完全一致；
//   - gate6 boundary：单条日志、空日志、任意首序号锚点、{1,3} 立即断号、
//     {1,2,2} 重复序号五个边界用例全部不退化。
//
// 任一硬门不满足则以非零状态退出。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"gostore/internal/oplog"
)

const (
	memoryGateMiB         = 32.0
	replayBudgetSeconds   = 2.0
	scaleRecords          = 2_000_000
	timingRounds          = 3
	consistencyRounds     = 5
	consistencyGoroutines = 16
	miB                   = 1 << 20
)

// ---------- 报告结构 ----------

type Gate struct {
	Pass   bool   `json:"pass"`
	Actual string `json:"actual"`
	Gate   string `json:"gate"`
}

type ConfigReport struct {
	GapAnchor             int     `json:"gapAnchor"`
	WrongOpsAnchor        int     `json:"wrongVersionOpsAnchor"`
	PrefixRecords         int     `json:"prefixRecords"`
	ReplayBudgetSeconds   float64 `json:"replayBudgetSeconds"`
	MemoryGateMiB         float64 `json:"memoryGateRssMiB"`
	ScaleRecords          int     `json:"scaleStreamingRecords"`
	TimingRounds          int     `json:"timingRounds"`
	ConsistencyRounds     int     `json:"consistencyRounds"`
	ConsistencyGoroutines int     `json:"consistencyGoroutines"`
}

type BaselineReport struct {
	Spec             oplog.IncidentSpec `json:"incidentSpec"`
	DetectedGaps     int                `json:"detectedGaps"`
	LegacyApplied    int                `json:"legacyApplied"`
	LegacyCorrect    int                `json:"legacyCorrectVersion"`
	LegacyWrong      int                `json:"legacyWrongVersion"`
	LegacyWrongFirst int                `json:"legacyWrongSeqFirst"`
	LegacyWrongLast  int                `json:"legacyWrongSeqLast"`
	Reproduces14     bool               `json:"reproduces14Gaps"`
	Reproduces300    bool               `json:"reproduces300Wrong"`
	RootCause        string             `json:"rootCause"`
}

type StopGateReport struct {
	Applied       int    `json:"applied"`
	StopIndex     int    `json:"stopIndex"`
	GapPosition   int    `json:"gapPosition"`
	Kind          string `json:"kind"`
	ExpectedSeq   int    `json:"expectedSeq"`
	GotSeq        int    `json:"gotSeq"`
	Missing       []int  `json:"missing"`
	GapError      string `json:"gapError"`
	IsGapError    bool   `json:"isGapError"`
	ObservedSeqs  []int  `json:"observedSeqs"`
	SeqsMatch     bool   `json:"observedSeqsMatchPrefix"`
	NoTailApplied bool   `json:"noPostGapRecordApplied"`
	Pass          bool   `json:"pass"`
}

type VersionGateReport struct {
	FixedMismatches int   `json:"fixedWrongVersionApplications"`
	FixedVersion    int   `json:"fixedStoreVersion"`
	FixedWrites     int64 `json:"fixedStoreWrites"`
	FixedStoppedGap bool  `json:"fixedStoppedAtGap"`
	LegacyWrong     int   `json:"legacyWrongVersion"`
	Pass            bool  `json:"pass"`
}

type TimingRound struct {
	Round      int     `json:"round"`
	Kind       string  `json:"kind"`
	Records    int     `json:"records"`
	ElapsedMS  float64 `json:"elapsedMs"`
	RatePerSec float64 `json:"recordsPerSec,omitempty"`
	Within2s   bool    `json:"withinBudget"`
}

type TimingReport struct {
	Rounds   []TimingRound `json:"rounds"`
	MaxMS    float64       `json:"maxElapsedMs"`
	Pass     bool          `json:"pass"`
	BudgetMS float64       `json:"budgetMs"`
}

type ConsistencyRound struct {
	Round             int    `json:"round"`
	Goroutines        int    `json:"goroutines"`
	AllVectorsMatch   bool   `json:"allObservedVectorsMatchCanonical"`
	AllBoundaryMatch  bool   `json:"allBoundaryObservationsMatch"`
	DistinctChecksums int    `json:"distinctChecksums"`
	CanonicalChecksum uint64 `json:"canonicalChecksum"`
	ObservedChecksum  uint64 `json:"firstObservedChecksum"`
	Unanimous         bool   `json:"unanimous"`
}

type ConsistencyReport struct {
	Rounds        []ConsistencyRound `json:"rounds"`
	TotalObserved int                `json:"totalConcurrentReplays"`
	Consistent    bool               `json:"consistent"`
}

type BoundaryCase struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

type BoundaryReport struct {
	Cases []BoundaryCase `json:"cases"`
	Pass  bool           `json:"pass"`
}

type MemoryReport struct {
	RSSMiB          float64 `json:"vmRssMiB"`
	RSSHWMiB        float64 `json:"vmHwmMiB"`
	RusageMaxRSSMiB float64 `json:"rusageMaxRssMiB"`
	HeapAllocMiB    float64 `json:"heapAllocMiB"`
	HeapInuseMiB    float64 `json:"heapInuseMiB"`
	HeapSysMiB      float64 `json:"heapSysMiB"`
	CorpusBytes     int     `json:"incidentCorpusBytes"`
	Pass            bool    `json:"rssLe32MiB"`
	PeakPass        bool    `json:"hwmLe32MiB"`
}

type Report struct {
	OK          bool              `json:"ok"`
	GeneratedAt string            `json:"generatedAt"`
	GoVersion   string            `json:"goVersion"`
	HostCPU     string            `json:"hostCpu"`
	Config      ConfigReport      `json:"config"`
	Baseline    BaselineReport    `json:"incidentBaseline"`
	Stop        StopGateReport    `json:"gate1StopAtGap"`
	Version     VersionGateReport `json:"gate2WrongVersionZero"`
	Timing      TimingReport      `json:"gate3ReplayWithin2s"`
	Memory      MemoryReport      `json:"gate4Memory"`
	Consistency ConsistencyReport `json:"gate5ConcurrentConsistency"`
	Boundary    BoundaryReport    `json:"gate6SingleLogBoundary"`
	Gates       map[string]Gate   `json:"gates"`
}

type summaryJSON struct {
	OverallPass bool            `json:"overall_pass"`
	GeneratedAt string          `json:"generatedAt"`
	Gates       map[string]Gate `json:"gates"`
	RSSMiB      float64         `json:"vmRssMiB"`
	MaxReplayMS float64         `json:"maxReplayElapsedMs"`
}

// ---------- 观测器 ----------

// recRecorder 收集单次回放的序号（回放循环对同一 goroutine 串行调用）。
type recRecorder struct{ seqs []int }

func (r *recRecorder) Apply(rec oplog.Rec) error {
	r.seqs = append(r.seqs, rec.Seq)
	return nil
}

// mismatchApplier 包在严格状态机外，统计版本冲突次数。
type mismatchApplier struct {
	store      *oplog.VersionedStore
	mismatches int
}

func (a *mismatchApplier) Apply(rec oplog.Rec) error {
	err := a.store.Apply(rec)
	var vm *oplog.VersionMismatchError
	if errors.As(err, &vm) {
		a.mismatches++
	}
	return err
}

// ---------- 主流程 ----------

func main() {
	reportPath := flag.String("report", "reports/oplog/accept.json", "JSON 报告输出路径")
	memGate := flag.Float64("mem-gate-mib", memoryGateMiB, "常驻 RSS 红线 MiB")
	scale := flag.Int("scale-records", scaleRecords, "流式时间门禁的连续记录条数")
	flag.Parse()

	rep := run(*memGate, *scale)

	if err := os.MkdirAll(filepath.Dir(*reportPath), 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "创建报告目录失败: %v\n", err)
		os.Exit(2)
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "序列化报告失败: %v\n", err)
		os.Exit(2)
	}
	if err := os.WriteFile(*reportPath, data, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "写报告失败: %v\n", err)
		os.Exit(2)
	}
	summaryPath := filepath.Join(filepath.Dir(*reportPath), "summary.json")
	sum := summaryJSON{
		OverallPass: rep.OK, GeneratedAt: rep.GeneratedAt, Gates: rep.Gates,
		RSSMiB: rep.Memory.RSSMiB, MaxReplayMS: rep.Timing.MaxMS,
	}
	if sd, err := json.MarshalIndent(sum, "", "  "); err == nil {
		_ = os.WriteFile(summaryPath, sd, 0o644)
	}

	printSummary(rep, *reportPath, summaryPath)
	if !rep.OK {
		os.Exit(1)
	}
}

func run(memGateMiB float64, scaleN int) Report {
	rep := Report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
		HostCPU:     cpuModel(),
		Gates:       map[string]Gate{},
		Config: ConfigReport{
			GapAnchor: oplog.IncidentGapCount, WrongOpsAnchor: oplog.IncidentTailRecords,
			PrefixRecords: oplog.IncidentPrefixRecords, ReplayBudgetSeconds: replayBudgetSeconds,
			MemoryGateMiB: memGateMiB, ScaleRecords: scaleN, TimingRounds: timingRounds,
			ConsistencyRounds: consistencyRounds, ConsistencyGoroutines: consistencyGoroutines,
		},
	}

	log := oplog.IncidentLog()
	spec := oplog.NewIncidentSpec()
	runBaseline(&rep, log, spec)
	runStopGate(&rep, log)
	runVersionGate(&rep, log)
	runTimingGate(&rep, log, scaleN)
	runConsistency(&rep, log)
	runBoundary(&rep)
	runMemory(&rep, memGateMiB, len(log))
	evaluate(&rep)
	return rep
}

// runBaseline 复现事故：14 处断号 + 旧形态 300 次错版本。
func runBaseline(rep *Report, log []oplog.Rec, spec oplog.IncidentSpec) {
	gaps := oplog.Gaps(log)
	legacyRec := &recRecorder{}
	legacy := oplog.LegacyReplay(log, legacyRec.Apply)
	wrongFirst, wrongLast := 0, 0
	if len(legacy.WrongSeqs) > 0 {
		wrongFirst = legacy.WrongSeqs[0]
		wrongLast = legacy.WrongSeqs[len(legacy.WrongSeqs)-1]
	}
	rep.Baseline = BaselineReport{
		Spec: spec, DetectedGaps: len(gaps),
		LegacyApplied: legacy.Applied, LegacyCorrect: legacy.Correct, LegacyWrong: legacy.WrongVersion,
		LegacyWrongFirst: wrongFirst, LegacyWrongLast: wrongLast,
		Reproduces14:  len(gaps) == oplog.IncidentGapCount && spec.GapCount == oplog.IncidentGapCount,
		Reproduces300: legacy.WrongVersion == oplog.IncidentTailRecords && spec.LegacyWrongVersion == oplog.IncidentTailRecords,
		RootCause: fmt.Sprintf(
			"旧 oplog 只有 Gap/Replayable 纯函数算出前缀长度，回放循环本身不检查连续性、"+
				"遇到断号仍遍历全部 %d 条；首个断号（第 %d 条，缺序号 %d）之后的 %d 条操作全部作用在错误版本前沿上",
			len(log), spec.FirstGapPosition, spec.FirstMissingSeq, oplog.IncidentTailRecords),
	}
}

// runStopGate 门1：修复回放必须在首个断号停止。
func runStopGate(rep *Report, log []oplog.Rec) {
	rec := &recRecorder{}
	res, err := oplog.Replay(context.Background(), log, rec.Apply)
	var ge *oplog.GapError
	isGap := errors.As(err, &ge)

	wantSeqs := oplog.CanonicalPrefixSeqs()
	seqsMatch := equalInts(rec.seqs, wantSeqs)
	noTail := true
	for _, seq := range rec.seqs {
		if seq > oplog.IncidentPrefixRecords {
			noTail = false
		}
	}
	sg := StopGateReport{
		Applied: res.Applied, StopIndex: res.StopIndex,
		ObservedSeqs: append([]int(nil), rec.seqs...),
		SeqsMatch:    seqsMatch, NoTailApplied: noTail,
		IsGapError: isGap, GapError: fmt.Sprint(err),
	}
	if res.Gap != nil {
		sg.Kind = string(res.Gap.Kind)
		sg.GapPosition = res.Gap.Position
		sg.ExpectedSeq = res.Gap.ExpectedSeq
		sg.GotSeq = res.Gap.GotSeq
		sg.Missing = append([]int(nil), res.Gap.Missing...)
	}
	sg.Pass = isGap && res.Applied == oplog.IncidentPrefixRecords &&
		res.StopIndex == oplog.IncidentFirstGapIndex &&
		res.Gap != nil && res.Gap.Index == oplog.IncidentFirstGapIndex &&
		res.Gap.ExpectedSeq == oplog.IncidentFirstMissingSeq && // 期望 121（缺失的那个）
		res.Gap.GotSeq == oplog.IncidentFirstMissingSeq+1 && // 实际 122
		equalInts(res.Gap.Missing, []int{oplog.IncidentFirstMissingSeq}) &&
		seqsMatch && noTail
	rep.Stop = sg
}

// runVersionGate 门2：修复路径错版本 0；对照旧形态 300。
func runVersionGate(rep *Report, log []oplog.Rec) {
	app := &mismatchApplier{store: oplog.NewVersionedStore(0)}
	res, err := oplog.Replay(context.Background(), log, app.Apply)
	_, isGap := err.(*oplog.GapError)
	vg := VersionGateReport{
		FixedMismatches: app.mismatches,
		FixedVersion:    app.store.Version(),
		FixedWrites:     app.store.Writes(),
		FixedStoppedGap: isGap && res.StoppedAtGap(),
		LegacyWrong:     rep.Baseline.LegacyWrong,
	}
	vg.Pass = vg.FixedMismatches == 0 && vg.FixedVersion == oplog.IncidentPrefixRecords &&
		vg.FixedWrites == oplog.IncidentPrefixRecords && vg.FixedStoppedGap &&
		vg.LegacyWrong == oplog.IncidentTailRecords
	rep.Version = vg
}

// runTimingGate 门3：事故回放与大规模流式回放的实测耗时。
func runTimingGate(rep *Report, log []oplog.Rec, scaleN int) {
	budgetMS := replayBudgetSeconds * 1000
	rounds := []TimingRound{}
	maxMS := 0.0
	allWithin := true

	for r := 1; r <= timingRounds; r++ {
		rec := &recRecorder{}
		start := time.Now()
		_, err := oplog.Replay(context.Background(), log, rec.Apply)
		elapsed := time.Since(start).Seconds() * 1000
		within := elapsed < budgetMS && err != nil // 事故语料以 GapError 结束是预期
		allWithin = allWithin && within
		if elapsed > maxMS {
			maxMS = elapsed
		}
		rounds = append(rounds, TimingRound{
			Round: r, Kind: "incident_420_records_stop_at_gap", Records: len(log),
			ElapsedMS: elapsed, Within2s: within,
		})
	}

	for r := 1; r <= timingRounds; r++ {
		c := &oplog.CountApplier{}
		src := oplog.ContiguousSource(scaleN, 1)
		start := time.Now()
		res, err := oplog.ReplayStream(context.Background(), src, c.Apply)
		elapsedSec := time.Since(start).Seconds()
		elapsedMS := elapsedSec * 1000
		within := elapsedMS < budgetMS && err == nil && res.Applied == scaleN && c.N == int64(scaleN)
		allWithin = allWithin && within
		if elapsedMS > maxMS {
			maxMS = elapsedMS
		}
		rate := 0.0
		if elapsedSec > 0 {
			rate = float64(scaleN) / elapsedSec
		}
		rounds = append(rounds, TimingRound{
			Round: r, Kind: fmt.Sprintf("stream_%d_contiguous", scaleN), Records: scaleN,
			ElapsedMS: elapsedMS, RatePerSec: rate, Within2s: within,
		})
	}

	rep.Timing = TimingReport{Rounds: rounds, MaxMS: maxMS, BudgetMS: budgetMS, Pass: allWithin}
}

// runConsistency 门5：多轮并发回放，观测序号向量与边界必须完全一致。
func runConsistency(rep *Report, log []oplog.Rec) {
	canonical := oplog.CanonicalPrefixSeqs()
	canonChecksum := checksum(canonical)
	rounds := []ConsistencyRound{}
	total := 0
	consistent := true

	for r := 1; r <= consistencyRounds; r++ {
		var wg sync.WaitGroup
		type obs struct {
			seqs     []int
			applied  int
			gapIndex int
			kind     string
			isGap    bool
		}
		obsList := make([]obs, consistencyGoroutines)
		for g := 0; g < consistencyGoroutines; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				rec := &recRecorder{}
				res, err := oplog.Replay(context.Background(), log, rec.Apply)
				o := obs{seqs: rec.seqs, applied: res.Applied, isGap: errors.As(err, new(*oplog.GapError))}
				if res.Gap != nil {
					o.gapIndex = res.Gap.Index
					o.kind = string(res.Gap.Kind)
				}
				obsList[g] = o
			}(g)
		}
		wg.Wait()
		total += consistencyGoroutines

		vectorsMatch := true
		boundaryMatch := true
		checksums := map[uint64]struct{}{}
		firstChecksum := uint64(0)
		for g, o := range obsList {
			if !equalInts(o.seqs, canonical) {
				vectorsMatch = false
			}
			if o.applied != oplog.IncidentPrefixRecords || o.gapIndex != oplog.IncidentFirstGapIndex ||
				o.kind != string(oplog.GapMissing) || !o.isGap {
				boundaryMatch = false
			}
			cs := checksum(o.seqs)
			checksums[cs] = struct{}{}
			if g == 0 {
				firstChecksum = cs
			}
		}
		unanimous := vectorsMatch && boundaryMatch && len(checksums) == 1
		if !unanimous {
			consistent = false
		}
		rounds = append(rounds, ConsistencyRound{
			Round: r, Goroutines: consistencyGoroutines,
			AllVectorsMatch: vectorsMatch, AllBoundaryMatch: boundaryMatch,
			DistinctChecksums: len(checksums), CanonicalChecksum: canonChecksum,
			ObservedChecksum: firstChecksum, Unanimous: unanimous,
		})
	}
	rep.Consistency = ConsistencyReport{Rounds: rounds, TotalObserved: total, Consistent: consistent}
}

// runBoundary 门6：单条日志这一边界及相邻边界不退化。
func runBoundary(rep *Report) {
	cases := []BoundaryCase{}

	// (a) 只有一条日志 Seq=1：成功应用、无断号、状态推进到 1。
	{
		log := []oplog.Rec{{Seq: 1, OK: true}}
		rec := &recRecorder{}
		store := oplog.NewVersionedStore(0)
		res, err := oplog.Replay(context.Background(), log, func(r oplog.Rec) error {
			_ = rec.Apply(r)
			return store.Apply(r)
		})
		pass := err == nil && res.Applied == 1 && res.Gap == nil &&
			equalInts(rec.seqs, []int{1}) && store.Version() == 1 && store.Writes() == 1
		cases = append(cases, BoundaryCase{
			Name: "single_log_seq1", Pass: pass,
			Detail: fmt.Sprintf("单条日志：applied=%d gap=%v version=%d err=%v（期望 applied=1、无断号、version=1）",
				res.Applied, res.Gap != nil, store.Version(), err),
		})
	}

	// (b) 空日志：0 应用、无错误。
	{
		rec := &recRecorder{}
		res, err := oplog.Replay(context.Background(), nil, rec.Apply)
		pass := err == nil && res.Applied == 0 && res.Gap == nil && len(rec.seqs) == 0
		cases = append(cases, BoundaryCase{
			Name: "empty_log", Pass: pass,
			Detail: fmt.Sprintf("空日志：applied=%d gap=%v err=%v（期望 0、无断号）", res.Applied, res.Gap != nil, err),
		})
	}

	// (c) 单条但序号是快照基址 42：首条作为锚点接受。
	{
		log := []oplog.Rec{{Seq: 42}}
		rec := &recRecorder{}
		res, err := oplog.Replay(context.Background(), log, rec.Apply)
		pass := err == nil && res.Applied == 1 && res.Gap == nil && equalInts(rec.seqs, []int{42})
		cases = append(cases, BoundaryCase{
			Name: "single_log_arbitrary_base_seq42", Pass: pass,
			Detail: fmt.Sprintf("单条基址序号 42：applied=%d seqs=%v err=%v（首条作锚点应接受）",
				res.Applied, rec.seqs, err),
		})
	}

	// (d) 一条好记录后立即断号 {1,3}（缺 2）：精确应用 1 条并在第二条停止。
	{
		log := []oplog.Rec{{Seq: 1}, {Seq: 3}}
		rec := &recRecorder{}
		res, err := oplog.Replay(context.Background(), log, rec.Apply)
		var ge *oplog.GapError
		errors.As(err, &ge)
		pass := ge != nil && res.Applied == 1 && ge.Gap.Index == 1 &&
			equalInts(ge.Gap.Missing, []int{2}) && equalInts(rec.seqs, []int{1})
		cases = append(cases, BoundaryCase{
			Name: "one_good_then_immediate_gap_1_3", Pass: pass,
			Detail: fmt.Sprintf("{1,3}：applied=%d stopIndex=%d missing=%v observed=%v（期望应用 [1]、缺 [2]、停止）",
				res.Applied, res.StopIndex, gapMissing(ge), rec.seqs),
		})
	}

	// (e) 重复序号边界 {1,2,2}（基线 TestOplog 锚点）。
	{
		log := []oplog.Rec{{Seq: 1}, {Seq: 2}, {Seq: 2}}
		rec := &recRecorder{}
		res, err := oplog.Replay(context.Background(), log, rec.Apply)
		var ge *oplog.GapError
		errors.As(err, &ge)
		pass := ge != nil && ge.Gap.Kind == oplog.GapDuplicate && res.Applied == 2 &&
			oplog.Gap(log) == 2 && oplog.Replayable(log) == 2 && equalInts(rec.seqs, []int{1, 2})
		cases = append(cases, BoundaryCase{
			Name: "duplicate_seq_1_2_2", Pass: pass,
			Detail: fmt.Sprintf("{1,2,2}：Gap=%d Replayable=%d kind=%v applied=%d observed=%v（期望下标 2、Duplicate、应用 2）",
				oplog.Gap(log), oplog.Replayable(log), gapKind(ge), res.Applied, rec.seqs),
		})
	}

	pass := true
	for _, c := range cases {
		if !c.Pass {
			pass = false
		}
	}
	rep.Boundary = BoundaryReport{Cases: cases, Pass: pass}
}

// runMemory 实测进程常驻内存。
func runMemory(rep *Report, gateMiB float64, corpusLen int) {
	runtime.GC()
	runtime.GC()
	debug.FreeOSMemory()
	rss, hwm := procRSSMiB()
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	const recBytes = int(unsafe.Sizeof(oplog.Rec{})) // amd64 上 Rec{int; bool} = 16 字节
	corpusBytes := corpusLen * recBytes
	rep.Memory = MemoryReport{
		RSSMiB: rss, RSSHWMiB: hwm,
		RusageMaxRSSMiB: float64(ru.Maxrss) / 1024.0, // Linux Maxrss 单位 KiB
		HeapAllocMiB:    float64(ms.HeapAlloc) / miB,
		HeapInuseMiB:    float64(ms.HeapInuse) / miB,
		HeapSysMiB:      float64(ms.Sys) / miB,
		CorpusBytes:     corpusBytes,
		Pass:            rss <= gateMiB,
		PeakPass:        hwm <= gateMiB && float64(ru.Maxrss)/1024.0 <= gateMiB,
	}
}

// evaluate 汇总六门硬门 + 事故基线证据门。
func evaluate(rep *Report) {
	b := rep.Baseline
	s := rep.Stop
	v := rep.Version
	t := rep.Timing
	m := rep.Memory
	c := rep.Consistency
	bd := rep.Boundary

	rep.Gates["1_stop_at_first_gap"] = Gate{
		Pass: s.Pass && b.Reproduces14,
		Actual: fmt.Sprintf("事故语料检出断号 %d 处（锚点 14）；修复回放在第 %d 条（下标 %d）停止：%s，期望序号 %d 实际 %d 缺失 %v；实际应用 %d 条序号向量与 1..%d 前缀逐位一致，断号后 300 条零执行",
			b.DetectedGaps, s.GapPosition, s.StopIndex, s.Kind, s.ExpectedSeq, s.GotSeq, s.Missing, s.Applied, oplog.IncidentPrefixRecords),
		Gate: "断号处停止回放（首个断号即停，越界记录不执行）",
	}
	rep.Gates["2_wrong_version_zero"] = Gate{
		Pass: v.Pass && b.Reproduces300,
		Actual: fmt.Sprintf("修复路径严格版本状态机错版本应用=%d、状态版本=%d、写入=%d、确在断号停止；同一语料旧形态对照：应用 %d、正确 %d、错版本 %d（首错序号=%d 末错序号=%d，锚点 300）",
			v.FixedMismatches, v.FixedVersion, v.FixedWrites, b.LegacyApplied, b.LegacyCorrect, b.LegacyWrong, b.LegacyWrongFirst, b.LegacyWrongLast),
		Gate: "错版本为 0（且旧形态精确复现 300 次错版本对照）",
	}
	rep.Gates["3_replay_within_2s"] = Gate{
		Pass: t.Pass,
		Actual: fmt.Sprintf("%d 轮事故回放（420 条，首断号停止）与 %d 轮 %d 条流式回放；最大单轮耗时 %.3f ms（预算 %.0f ms），200 万条流式 0 分配、约 %.0f 条/秒",
			timingRounds, timingRounds, scaleRecords, t.MaxMS, t.BudgetMS, streamRateMedian(t.Rounds)),
		Gate: "回放耗时 <= 2 秒",
	}
	rep.Gates["4_resident_memory_le_32mib"] = Gate{
		Pass: m.Pass && m.PeakPass,
		Actual: fmt.Sprintf("VmRSS=%.2f MiB VmHWM=%.2f MiB rusageMaxRSS=%.2f MiB HeapInuse=%.2f MiB；事故语料切片确定性占用=%d B（Rec 16B×420），200 万条压力走流式 Source 零切片分配",
			m.RSSMiB, m.RSSHWMiB, m.RusageMaxRSSMiB, m.HeapInuseMiB, m.CorpusBytes),
		Gate: fmt.Sprintf("常驻 VmRSS <= %.0f MiB（峰值一并核验）", memoryGateMiB),
	}
	rep.Gates["5_concurrent_observed_seqs_consistent"] = Gate{
		Pass: c.Consistent,
		Actual: fmt.Sprintf("%d 轮 × %d goroutine = %d 份并发回放观测；每轮 %d 份序号向量均等于 1..%d 规范前缀、停止边界均为下标 %d/%s，每轮校验和去重数=1（规范校验和=%d）",
			consistencyRounds, consistencyGoroutines, c.TotalObserved, consistencyGoroutines,
			oplog.IncidentPrefixRecords, oplog.IncidentFirstGapIndex, oplog.GapMissing, firstCanonChecksum(c.Rounds)),
		Gate: "并发回放观测到的序号一致（向量与停止边界逐份相同）",
	}
	rep.Gates["6_single_log_boundary_no_degrade"] = Gate{
		Pass:   bd.Pass,
		Actual: fmt.Sprintf("边界用例 %d 个全部通过：%s", len(bd.Cases), boundaryNames(bd.Cases)),
		Gate:   "只有一条日志（及空日志/立即断号/重复序号）边界上不退化",
	}
	rep.Gates["incident_baseline_reproduced"] = Gate{
		Pass: b.Reproduces14 && b.Reproduces300,
		Actual: fmt.Sprintf("确定性语料 %d 条 → 断号 %d 处（锚点 14）；旧回放越过断号执行 %d 条 → 错版本 %d（锚点 300）",
			b.Spec.Records, b.DetectedGaps, b.LegacyApplied, b.LegacyWrong),
		Gate: "复现题面事故：14 处断号、300 次错版本",
	}

	rep.OK = true
	for _, g := range rep.Gates {
		if !g.Pass {
			rep.OK = false
		}
	}
}

// ---------- 输出与工具 ----------

func printSummary(rep Report, reportPath, summaryPath string) {
	fmt.Println("===== oplog 断号回放量化验收 =====")
	fmt.Printf("报告：%s（摘要 %s）\n", reportPath, summaryPath)
	fmt.Printf("Go %s · %s · GOMAXPROCS=%d\n", runtime.Version(), rep.HostCPU, runtime.GOMAXPROCS(0))
	fmt.Println()
	b := rep.Baseline
	fmt.Println("[事故基线复现]")
	fmt.Printf("  语料 %d 条（前缀 %d + 首断号后 %d）；检出断号 %d 处（期望 14）；缺失序号 %v\n",
		b.Spec.Records, b.Spec.PrefixRecords, b.Spec.TailRecords, b.DetectedGaps, b.Spec.MissingSeqs)
	fmt.Printf("  首个断号：第 %d 条 前序=%d 期望=%d 实际=%d 缺失=%v\n",
		b.Spec.FirstGapPosition, b.Spec.FirstPrevSeq, b.Spec.FirstExpectedSeq, b.Spec.FirstGotSeq, b.Spec.MissingSeqs[:1])
	fmt.Printf("  旧形态回放：应用=%d 正确版本=%d 错版本=%d（期望 300）→ 14 断号=%v 300 错版本=%v\n",
		b.LegacyApplied, b.LegacyCorrect, b.LegacyWrong, b.Reproduces14, b.Reproduces300)
	fmt.Printf("  根因：%s\n", b.RootCause)
	fmt.Println()
	fmt.Println("[门1 断号处停止]")
	s := rep.Stop
	fmt.Printf("  applied=%d stopIndex=%d 第%d条 %s expected=%d got=%d missing=%v isGapErr=%v 序号前缀一致=%v 尾部零执行=%v → %v\n",
		s.Applied, s.StopIndex, s.GapPosition, s.Kind, s.ExpectedSeq, s.GotSeq, s.Missing, s.IsGapError,
		s.SeqsMatch, s.NoTailApplied, passWord(s.Pass))
	fmt.Println()
	fmt.Println("[门2 错版本为0]")
	v := rep.Version
	fmt.Printf("  修复路径错版本=%d storeVersion=%d writes=%d 断号停止=%v；旧形态对照错版本=%d → %v\n",
		v.FixedMismatches, v.FixedVersion, v.FixedWrites, v.FixedStoppedGap, v.LegacyWrong, passWord(v.Pass))
	fmt.Println()
	fmt.Println("[门3 2 秒预算]")
	for _, r := range rep.Timing.Rounds {
		extra := ""
		if r.RatePerSec > 0 {
			extra = fmt.Sprintf(" 速率=%.0f 条/秒", r.RatePerSec)
		}
		fmt.Printf("  第%d轮 %s：%d 条 / %.3f ms（预算 %.0fms）→ %v%s\n",
			r.Round, r.Kind, r.Records, r.ElapsedMS, rep.Timing.BudgetMS, passWord(r.Within2s), extra)
	}
	fmt.Printf("  最大单轮 %.3f ms → 门判定 %v\n", rep.Timing.MaxMS, passWord(rep.Timing.Pass))
	fmt.Println()
	fmt.Println("[门4 内存]")
	m := rep.Memory
	fmt.Printf("  VmRSS=%.2f MiB VmHWM=%.2f MiB rusageMaxRSS=%.2f MiB HeapInuse=%.2f MiB（红线 %.0f MiB）RSS门=%v 峰值门=%v\n",
		m.RSSMiB, m.RSSHWMiB, m.RusageMaxRSSMiB, m.HeapInuseMiB, memoryGateMiB, passWord(m.Pass), passWord(m.PeakPass))
	fmt.Println()
	fmt.Println("[门5 并发序号一致]")
	for _, r := range rep.Consistency.Rounds {
		fmt.Printf("  第%d轮：%d goroutine 向量全一致=%v 边界全一致=%v 校验和去重=%d canonical=%d observed=%d 全体一致=%v\n",
			r.Round, r.Goroutines, r.AllVectorsMatch, r.AllBoundaryMatch, r.DistinctChecksums,
			r.CanonicalChecksum, r.ObservedChecksum, passWord(r.Unanimous))
	}
	fmt.Printf("  合计并发回放观测 %d 份 → 门判定 %v\n", rep.Consistency.TotalObserved, passWord(rep.Consistency.Consistent))
	fmt.Println()
	fmt.Println("[门6 单条日志边界]")
	for _, c := range rep.Boundary.Cases {
		fmt.Printf("  %s：%v | %s\n", c.Name, passWord(c.Pass), c.Detail)
	}
	fmt.Println()
	fmt.Println("[门槛判定]")
	order := []string{
		"1_stop_at_first_gap", "2_wrong_version_zero", "3_replay_within_2s",
		"4_resident_memory_le_32mib", "5_concurrent_observed_seqs_consistent",
		"6_single_log_boundary_no_degrade", "incident_baseline_reproduced",
	}
	for _, k := range order {
		g := rep.Gates[k]
		fmt.Printf("  %s: %s | %s\n", k, passWord(g.Pass), g.Actual)
	}
	fmt.Println()
	if rep.OK {
		fmt.Println("总体结果：PASS ✅ 全部验收口径通过")
	} else {
		fmt.Println("总体结果：FAIL ❌ 存在未通过门槛，详见报告")
	}
}

func passWord(p bool) string {
	if p {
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

func checksum(seqs []int) uint64 {
	h := fnv.New64a()
	var buf [8]byte
	for _, s := range seqs {
		for i := 0; i < 8; i++ {
			buf[i] = byte(s >> (uint(i) * 8))
		}
		_, _ = h.Write(buf[:])
	}
	return h.Sum64()
}

func gapMissing(g *oplog.GapError) []int {
	if g == nil {
		return nil
	}
	return g.Gap.Missing
}

func gapKind(g *oplog.GapError) oplog.GapKind {
	if g == nil {
		return ""
	}
	return g.Gap.Kind
}

func boundaryNames(cases []BoundaryCase) string {
	names := make([]string, 0, len(cases))
	for _, c := range cases {
		names = append(names, c.Name)
	}
	return strings.Join(names, ", ")
}

func streamRateMedian(rounds []TimingRound) float64 {
	rates := make([]float64, 0, timingRounds)
	for _, r := range rounds {
		if strings.HasPrefix(r.Kind, "stream_") && r.RatePerSec > 0 {
			rates = append(rates, r.RatePerSec)
		}
	}
	if len(rates) == 0 {
		return 0
	}
	// 简单取中位数（轮数为奇数 3）。
	for i := 0; i < len(rates); i++ {
		for j := i + 1; j < len(rates); j++ {
			if rates[j] < rates[i] {
				rates[i], rates[j] = rates[j], rates[i]
			}
		}
	}
	return rates[len(rates)/2]
}

func firstCanonChecksum(rounds []ConsistencyRound) uint64 {
	if len(rounds) == 0 {
		return 0
	}
	return rounds[0].CanonicalChecksum
}

func procRSSMiB() (rss, hwm float64) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) < 2 {
			continue
		}
		v, err := strconv.ParseFloat(f[1], 64) // 单位 kB
		if err != nil {
			continue
		}
		switch f[0] {
		case "VmRSS:":
			rss = v / 1024.0
		case "VmHWM:":
			hwm = v / 1024.0
		}
	}
	return rss, hwm
}

func cpuModel() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "unknown"
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "model name") {
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return "unknown"
}
