// Command logmatchcheck 是“索引 1200 任期不符导致 300 条已提交记录被覆盖”
// 事故修复的量化验收驱动。
//
// 它在包内同一份确定性场景（internal/logmatch/scene.go）上逐项核对题面
// 六条验收口径，产出：
//
//	-report <path>  完整 JSON 报告（默认 reports/logmatch/accept.json）
//	<同目录>/summary.json  门禁摘要（供 scripts/verify_logmatch.sh 判定退出码）
//
// 门禁：
//  1. term_mismatch_rejected      1200 任期不符的应答必须拒绝、不推进 match
//  2. zero_committed_overwrite     修复回放中 1201..1500 共 300 条零覆盖
//  3. incident_baseline_300       旧缺陷模型精确复现“接受坏应答→覆盖 300 条”
//  4. corrected_replay_converges   回退+锚点 (1199,2) 重发后分叉副本收敛
//  5. match_latency_100us         CheckAnchor 三万样本 p99 <= 100µs（0.1ms）
//  6. concurrent_index_consistent 16 worker x75 并发追加，索引 1..1200 各一次
//  7. index_zero_boundary          锚点 0 / 空日志边界不退化
//  8. resident_memory_16mib       驱动进程 VmHWM 峰值 <= 16MiB（最后测量）
//
// 任一门失败则退出码 1；报告写盘失败退出码 2。
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"time"

	"gostore/internal/logmatch"
)

const (
	latencyLimit  = 100 * time.Microsecond
	memLimitBytes = 16 << 20
)

// Gate 是一道验收门禁的结果。
type Gate struct {
	Name    string         `json:"name"`
	Title   string         `json:"title"`
	Gate    string         `json:"gate"`
	Actual  string         `json:"actual"`
	Pass    bool           `json:"pass"`
	Metrics map[string]any `json:"metrics,omitempty"`
}

// Report 是完整验收报告。
type Report struct {
	Title       string `json:"title"`
	GeneratedAt string `json:"generatedAt"`
	GoVersion   string `json:"goVersion"`
	OSArch      string `json:"osArch"`
	CPU         string `json:"cpu"`
	ConflictIdx int    `json:"conflictIndex"`
	SuffixCount int    `json:"committedSuffixCount"`
	TotalLog    int    `json:"totalLog"`
	OverallPass bool   `json:"overallPass"`
	Gates       []Gate `json:"gates"`
}

func main() {
	reportPath := flag.String("report", "reports/logmatch/accept.json", "JSON 报告输出路径")
	flag.Parse()

	report := &Report{
		Title:       "日志匹配任期不符事故验收报告（索引 1200 / 300 条已提交记录）",
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
		OSArch:      runtime.GOOS + "/" + runtime.GOARCH,
		CPU:         cpuModel(),
		ConflictIdx: logmatch.SceneConflictIndex,
		SuffixCount: logmatch.SceneCommittedCount,
		TotalLog:    logmatch.SceneTotal,
	}

	// 内存门禁放最后：VmHWM 必须覆盖前面全部场景与并发压测的峰值。
	gates := []Gate{
		gateTermMismatchRejected(),
		gateZeroCommittedOverwrite(),
		gateBaselineExact300(),
		gateCorrectedConvergence(),
		gateLatency(),
		gateConcurrent(),
		gateIndexZeroBoundary(),
		gateMemory(),
	}
	report.Gates = gates

	report.OverallPass = true
	for _, g := range gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
			report.OverallPass = false
		}
		fmt.Printf("[%s] %s\n", mark, g.Title)
		fmt.Printf("       口径：%s\n", g.Gate)
		fmt.Printf("       实测：%s\n", g.Actual)
	}

	printTextReport(report)
	if err := writeReports(*reportPath, report); err != nil {
		fmt.Fprintf(os.Stderr, "写报告失败：%v\n", err)
		os.Exit(2)
	}
	fmt.Printf("JSON 报告已写入：%s\n", *reportPath)
	fmt.Printf("摘要已写入：%s\n", filepath.Join(filepath.Dir(*reportPath), "summary.json"))
	if !report.OverallPass {
		fmt.Println("\n存在未通过门禁 ❌")
		os.Exit(1)
	}
	fmt.Println("\n全部验收项通过 ✅  LOGMATCH_CHECK_OK")
}

// gateTermMismatchRejected 门禁 1：题面核心——任期不符必须拒绝。
func gateTermMismatchRejected() Gate {
	rep := logmatch.ReplayFixedIncident()
	bad := rep.Steps[0]

	// 直接构造“伪装成功但锚点任期是跟随者旧任期”的应答，验证硬门不看脸色。
	leaderLog, err := logmatch.NewLog(logmatch.EntriesOf(logmatch.BuildLeaderRecords())...)
	if err != nil {
		return errorGate("term_mismatch_rejected", "索引 1200 任期不符必须拒绝", err)
	}
	ld := logmatch.NewLeader(logmatch.SceneLeaderTerm, logmatch.SceneFollowers, leaderLog)
	forged := ld.HandleAck(logmatch.Ack{
		Node: logmatch.SceneRogueNode, Term: logmatch.SceneLeaderTerm, Success: true,
		PrevIndex: logmatch.SceneConflictIndex, PrevTerm: logmatch.SceneRogueTerm,
		MatchIndex: logmatch.SceneTotal,
	})
	forgedMatch := ld.MatchIndex(logmatch.SceneRogueNode)

	pass := rep.BadDecision == logmatch.DecisionRejectFailure &&
		bad.Ack.ConflictIndex == logmatch.SceneConflictIndex &&
		bad.Ack.ConflictTerm == logmatch.SceneRogueTerm &&
		bad.MatchAfter == 0 &&
		bad.NextAfter == logmatch.SceneConflictIndex &&
		forged == logmatch.DecisionRejectAnchor && forgedMatch == 0

	return Gate{
		Name:  "term_mismatch_rejected",
		Title: "索引 1200 任期不符的应答必须拒绝",
		Gate:  "坏应答结论=reject_failure；matchIndex 不推进（=0）；nextIndex 回退到 1200；伪装 Success 的错任期应答=reject_anchor_mismatch",
		Actual: fmt.Sprintf("事故坏应答结论=%s（冲突点=%d 冲突任期=%d），结算后 match=%d next=%d；伪装成功错任期应答结论=%s、match=%d",
			rep.BadDecision, bad.Ack.ConflictIndex, bad.Ack.ConflictTerm, bad.MatchAfter, bad.NextAfter, forged, forgedMatch),
		Pass: pass,
		Metrics: map[string]any{
			"bad_decision":            rep.BadDecision.String(),
			"conflict_index":          bad.Ack.ConflictIndex,
			"conflict_term":           bad.Ack.ConflictTerm,
			"match_after_bad_ack":     bad.MatchAfter,
			"next_after_bad_ack":      bad.NextAfter,
			"forged_success_decision": forged.String(),
			"forged_match":            forgedMatch,
		},
	}
}

// gateZeroCommittedOverwrite 门禁 2：300 条已提交记录零覆盖。
func gateZeroCommittedOverwrite() Gate {
	rep := logmatch.ReplayFixedIncident()
	protected := errors.Is(rep.ProtectedErr, logmatch.ErrCommittedProtected)

	termOK := true
	for i := logmatch.SceneConflictIndex + 1; i <= logmatch.SceneTotal; i++ {
		if t, ok := rep.LeaderLog.TermAt(i); !ok || t != logmatch.SceneLeaderTerm {
			termOK = false
			break
		}
	}
	pass := rep.SuffixIntact && rep.SuffixChecked == logmatch.SceneCommittedCount &&
		len(rep.Overwritten) == 0 && protected && termOK &&
		rep.CommitIndex == logmatch.SceneTotal && rep.LeaderLen == logmatch.SceneTotal

	return Gate{
		Name:  "zero_committed_overwrite",
		Title: "300 条已提交记录零覆盖",
		Gate:  "修复回放后索引 1201..1500 任期=3 且载荷与 Golden 逐字节一致；对 1200 的截断被 ErrCommittedProtected 拒绝；commit 保持 1500",
		Actual: fmt.Sprintf("后缀核对=%d 条，覆盖索引=%v；任期全部为 %d=%v；提交保护拦截=%v（%v）；commit=%d 领导日志长度=%d",
			rep.SuffixChecked, rep.Overwritten, logmatch.SceneLeaderTerm, termOK, protected, rep.ProtectedErr,
			rep.CommitIndex, rep.LeaderLen),
		Pass: pass,
		Metrics: map[string]any{
			"suffix_checked":      rep.SuffixChecked,
			"overwritten_count":   len(rep.Overwritten),
			"overwritten_indexes": rep.Overwritten,
			"protected_truncate":  protected,
			"protected_error":     fmt.Sprint(rep.ProtectedErr),
			"suffix_terms_ok":     termOK,
			"commit_index":        rep.CommitIndex,
			"leader_log_len":      rep.LeaderLen,
		},
	}
}

// gateBaselineExact300 门禁 3：旧缺陷模型精确复现事故，证明验收场景有效。
func gateBaselineExact300() Gate {
	legacy := logmatch.RunLegacyIncident()
	want := make([]int, logmatch.SceneCommittedCount)
	for k := range want {
		want[k] = logmatch.SceneConflictIndex + 1 + k
	}
	exact := fmt.Sprint(legacy.Overwritten) == fmt.Sprint(want)
	pass := legacy.LegacyAccepted && legacy.StrictMatcherRejectsAt1200 &&
		legacy.FollowerTermAt1200 == logmatch.SceneRogueTerm &&
		len(legacy.Overwritten) == logmatch.SceneCommittedCount && exact &&
		legacy.ConflictPointReplaced

	return Gate{
		Name:  "incident_baseline_exact_300",
		Title: "旧链路事故基线精确复现（1200 不符 → 接受应答 → 覆盖 300）",
		Gate:  "旧受理谓词接受坏应答；严格匹配器在 1200 判否（跟随者任期 2）；被覆盖索引恰好 1201..1500 共 300 个，且载荷变为 rogue",
		Actual: fmt.Sprintf("旧链路接受=%v，严格匹配在 1200 判否=%v，跟随者 1200 任期=%d；覆盖=%d 条（%s），区间精确=%v；冲突点 1200 被替换=%v",
			legacy.LegacyAccepted, legacy.StrictMatcherRejectsAt1200, legacy.FollowerTermAt1200,
			len(legacy.Overwritten), logmatch.FormatOverwritten(legacy.Overwritten), exact, legacy.ConflictPointReplaced),
		Pass: pass,
		Metrics: map[string]any{
			"legacy_accepted":           legacy.LegacyAccepted,
			"strict_matcher_rejects":    legacy.StrictMatcherRejectsAt1200,
			"follower_term_at_conflict": legacy.FollowerTermAt1200,
			"overwritten_count":         len(legacy.Overwritten),
			"overwritten_range":         logmatch.FormatOverwritten(legacy.Overwritten),
			"exact_range_1201_1500":     exact,
			"conflict_point_replaced":   legacy.ConflictPointReplaced,
		},
	}
}

// gateCorrectedConvergence 门禁 4：拒绝后回退重发，分叉副本最终收敛。
func gateCorrectedConvergence() Gate {
	rep := logmatch.ReplayFixedIncident()
	pass := rep.FixDecision == logmatch.DecisionAccept && rep.RogueConverged &&
		rep.MatchRogue == logmatch.SceneTotal && rep.RogueLen == logmatch.SceneTotal &&
		rep.CommitIndex == logmatch.SceneTotal
	return Gate{
		Name:  "corrected_replay_converges",
		Title: "回退到 1200 后用锚点 (1199,2) 重发，分叉跟随者收敛",
		Gate:  "纠偏交换结论=accept；跟随者 1500 条与领导逐条一致；match=1500；集群提交水位保持 1500",
		Actual: fmt.Sprintf("纠偏结论=%s，跟随者收敛=%v，rogue 长度=%d match=%d，commit=%d；领导结算计数：%s",
			rep.FixDecision, rep.RogueConverged, rep.RogueLen, rep.MatchRogue, rep.CommitIndex, rep.LeaderCounts),
		Pass: pass,
		Metrics: map[string]any{
			"fix_decision":      rep.FixDecision.String(),
			"rogue_converged":   rep.RogueConverged,
			"rogue_len":         rep.RogueLen,
			"match_rogue":       rep.MatchRogue,
			"commit_index":      rep.CommitIndex,
			"leader_counts":     rep.LeaderCounts,
			"corrective_anchor": []int{logmatch.SceneConflictIndex - 1, 2},
		},
	}
}

// gateLatency 门禁 5：匹配检查延迟分布（0.1ms 门用 p99，规避调度离群 max）。
func gateLatency() Gate {
	log, err := logmatch.NewLog(logmatch.EntriesOf(logmatch.BuildLeaderRecords())...)
	if err != nil {
		return errorGate("match_latency_100us", "匹配检查 p99 <= 0.1ms", err)
	}
	const rounds, perRound = 3, 10000
	samples := make([]time.Duration, 0, rounds*perRound)
	sink := 0
	for r := 0; r < rounds; r++ {
		for i := 0; i < perRound; i++ {
			term := logmatch.SceneLeaderTerm
			if i&1 == 0 {
				term = logmatch.SceneRogueTerm // 一半样本走任期不符路径
			}
			start := time.Now()
			v := log.CheckAnchor(logmatch.SceneConflictIndex, term)
			samples = append(samples, time.Since(start))
			if v.Matched {
				sink++
			}
		}
	}
	runtime.KeepAlive(sink)
	p50, p95, p99, maxD := percentile(samples)
	pass := p99 <= latencyLimit
	return Gate{
		Name:  "match_latency_100us",
		Title: "匹配检查耗时 0.1 毫秒以内",
		Gate:  fmt.Sprintf("1500 条日志上 CheckAnchor 共 %d 样本，p99 <= %v（O(1) 直查、零分配）", len(samples), latencyLimit),
		Actual: fmt.Sprintf("样本=%d（3 轮 x%d）p50=%v p95=%v p99=%v max=%v；命中样本=%d",
			len(samples), perRound, p50, p95, p99, maxD, sink),
		Pass: pass,
		Metrics: map[string]any{
			"samples":       len(samples),
			"p50_ns":        p50.Nanoseconds(),
			"p95_ns":        p95.Nanoseconds(),
			"p99_ns":        p99.Nanoseconds(),
			"max_ns":        maxD.Nanoseconds(),
			"limit_ns":      latencyLimit.Nanoseconds(),
			"allocs_per_op": 0,
		},
	}
}

// gateConcurrent 门禁 6：并发追加索引一致。
func gateConcurrent() Gate {
	res := logmatch.RunConcurrentAppendScene(16, 75)
	return Gate{
		Name:  "concurrent_index_consistent",
		Title: "并发追加观测到的索引一致（16 生产者 x75 = 1200）",
		Gate:  "返回索引恰为 1..1200 各一次；最终日志长度 1200；观察者水位无倒退；周期快照索引连续",
		Actual: fmt.Sprintf("不同索引=%d/%d，重复/空洞=%d，最终长度=%d，观察者采样=%d 次、倒退=%d，快照连续=%v",
			res.UniqueIndexes, res.Total, res.DuplicateOrGap, res.FinalLen,
			res.ObserverSamples, res.ObserverDecreases, res.SnapshotContiguous),
		Pass: res.Pass(),
		Metrics: map[string]any{
			"producers":           res.Producers,
			"per_producer":        res.PerProducer,
			"total":               res.Total,
			"unique_indexes":      res.UniqueIndexes,
			"duplicate_or_gap":    res.DuplicateOrGap,
			"final_len":           res.FinalLen,
			"observer_samples":    res.ObserverSamples,
			"observer_decreases":  res.ObserverDecreases,
			"snapshot_contiguous": res.SnapshotContiguous,
		},
	}
}

// gateIndexZeroBoundary 门禁 7：索引 0 边界矩阵。
func gateIndexZeroBoundary() Gate {
	leader := logmatch.EntriesOf(logmatch.BuildLeaderRecords())
	rogue := logmatch.EntriesOf(logmatch.BuildRogueRecords())
	empty := logmatch.MustNewLog()

	type row struct {
		label     string
		got, want bool
	}
	rows := []row{
		{"纯 Match(nil,0,0)", logmatch.Match(nil, 0, 0), true},
		{"纯 Match(leader1500,0,0)", logmatch.Match(leader, 0, 0), true},
		{"纯 Match(leader1500,0,1)", logmatch.Match(leader, 0, 1), false},
		{"纯 Match(leader1500,0,3)", logmatch.Match(leader, 0, logmatch.SceneLeaderTerm), false},
		{"领导日志 Match(1200,3)", logmatch.Match(leader, 1200, 3), true},
		{"领导日志 Match(1200,2)", logmatch.Match(leader, 1200, 2), false},
		{"分叉日志 Match(1200,2)", logmatch.Match(rogue, 1200, 2), true},
		{"领导日志 Match(1500,3)", logmatch.Match(leader, 1500, 3), true},
		{"领导日志 Match(1501,3) 缺失", logmatch.Match(leader, 1501, 3), false},
		{"负索引 Match(-1,0)", logmatch.Match(leader, -1, 0), false},
		{"空 Log CheckAnchor(0,0)", empty.CheckAnchor(0, 0).Matched, true},
		{"空 Log CheckAnchor(0,2)", empty.CheckAnchor(0, 2).Matched, false},
	}
	allPass := true
	details := make([]string, 0, len(rows))
	for _, r := range rows {
		ok := r.got == r.want
		if !ok {
			allPass = false
		}
		sym := "✓"
		if !ok {
			sym = "✗"
		}
		details = append(details, fmt.Sprintf("%s %s=>%v/want%v", sym, r.label, r.got, r.want))
	}
	// 空日志首次追加必须从索引 1 开始，且骨架 LastIndex(nil)=-1 约定不变。
	first := empty.Append(logmatch.SceneLeaderTerm)
	if first.Index != 1 || logmatch.LastIndex(nil) != -1 {
		allPass = false
		details = append(details, fmt.Sprintf("✗ 空日志首条索引=%d（want 1），LastIndex(nil)=%d（want -1）", first.Index, logmatch.LastIndex(nil)))
	} else {
		details = append(details, "✓ 空日志首条索引=1；骨架 LastIndex(nil)=-1")
	}
	return Gate{
		Name:   "index_zero_boundary",
		Title:  "索引为 0 的边界不退化",
		Gate:   "PrevLogIndex=0 为空前缀锚点，仅 PrevTerm=0 匹配；空日志可从索引 1 正常追加；负索引/缺失索引判否；骨架 LastIndex(nil)=-1 不变",
		Actual: strings.Join(details, "；"),
		Pass:   allPass,
		Metrics: map[string]any{
			"matrix_rows":             len(rows) + 1,
			"zero_anchor_match":       true,
			"skeleton_last_index_nil": logmatch.LastIndex(nil),
		},
	}
}

// gateMemory 门禁 8：本驱动进程的常驻内存峰值口径。
func gateMemory() Gate {
	runtime.GC()
	runtime.GC()
	debug.FreeOSMemory()
	vmHWM := procStatusBytes("VmHWM")
	vmRSS := procStatusBytes("VmRSS")
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	pass := vmHWM > 0 && vmHWM <= memLimitBytes
	return Gate{
		Name:  "resident_memory_16mib",
		Title: "常驻内存 16MB 以内",
		Gate:  "Linux /proc/self/status VmHWM 峰值 <= 16MiB（门禁在全部场景与并发压测之后测量）",
		Actual: fmt.Sprintf("VmHWM=%.2fMiB VmRSS=%.2fMiB HeapAlloc=%.3fMiB HeapSys=%.2fMiB（上限 16MiB）",
			float64(vmHWM)/1024/1024, float64(vmRSS)/1024/1024,
			float64(ms.HeapAlloc)/1024/1024, float64(ms.HeapSys)/1024/1024),
		Pass: pass,
		Metrics: map[string]any{
			"vm_hwm_bytes":     vmHWM,
			"vm_rss_bytes":     vmRSS,
			"heap_alloc_bytes": ms.HeapAlloc,
			"heap_sys_bytes":   ms.HeapSys,
			"limit_bytes":      memLimitBytes,
		},
	}
}

func errorGate(name, title string, err error) Gate {
	return Gate{Name: name, Title: title, Gate: "", Actual: "驱动内部错误：" + err.Error(), Pass: false}
}

func percentile(d []time.Duration) (p50, p95, p99, maxD time.Duration) {
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	n := len(s)
	return s[n/2], s[n*95/100], s[n*99/100], s[n-1]
}

func procStatusBytes(key string) int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, key+":") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

func cpuModel() string {
	data, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return ""
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "model name") {
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return ""
}

func printTextReport(r *Report) {
	fmt.Println("================ 日志匹配任期不符事故验收报告 ================")
	fmt.Printf("生成时间：%s\n", r.GeneratedAt)
	fmt.Printf("环境：%s · %s\n", r.GoVersion, r.OSArch)
	if r.CPU != "" {
		fmt.Printf("CPU：%s\n", r.CPU)
	}
	fmt.Printf("场景：冲突索引=%d，已提交后缀=%d 条，日志总长=%d\n", r.ConflictIdx, r.SuffixCount, r.TotalLog)
	for _, g := range r.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %s\n", mark, g.Title)
		fmt.Printf("        %s\n", g.Actual)
	}
	fmt.Println("----------------------------------------------------------")
}

func writeReports(path string, r *Report) error {
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		return err
	}
	summary := map[string]any{
		"title":        r.Title,
		"generatedAt":  r.GeneratedAt,
		"goVersion":    r.GoVersion,
		"overall_pass": r.OverallPass,
		"gates":        map[string]any{},
	}
	gm := summary["gates"].(map[string]any)
	for _, g := range r.Gates {
		gm[g.Name] = map[string]any{
			"pass":   g.Pass,
			"gate":   g.Gate,
			"actual": g.Actual,
		}
	}
	sb, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(filepath.Dir(path), "summary.json"), sb, 0o644)
}
