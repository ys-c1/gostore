// Command commitcheck 是“多数派落盘提交”事故修复的量化验收驱动。
//
// 它在真实文件 WAL 上回放题面事故并逐项核对验收口径，产出：
//
//	-report <path>   完整 JSON 报告（默认 reports/commit/accept.json）
//	<同目录>/summary.json  门禁摘要（供 scripts/verify.sh 判定退出码）
//
// 门禁：
//  1. majority_durable_commit   只在 >=3/5 真正 fsync 后提交（2/5 零提交）
//  2. zero_loss_incident_replay 题面时间线：原两副本毁盘后 1200 条全恢复
//  3. decision_latency_5ms      纯多数派判定 p99/max <= 5ms
//  4. resident_memory_16mib       驱动二进制 VmHWM 峰值 <= 16MiB
//  5. concurrent_index_consistent 16 生产者 x75 并发提交，索引恰为 1..1200
//  6. exact_half_boundary        各副本数 q-1/q/q+1 边界矩阵不退化
//  7. incident_baseline         旧门槛 n/2=2 复现“两副本提交→双故障→丢 1200”
//  8. arbitrary_double_fault      五副本全落盘后任意两副本毁盘仍恢复 1200
//
// 任一门失败则退出码 1。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/commit"
	"gostore/internal/duracluster"
)

const (
	recordCount   = 1200
	latencyLimit  = 5 * time.Millisecond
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
	RecordCount int    `json:"recordCount"`
	OverallPass bool   `json:"overallPass"`
	Gates       []Gate `json:"gates"`
}

func main() {
	reportPath := flag.String("report", "reports/commit/accept.json", "JSON 报告输出路径")
	flag.Parse()

	report := &Report{
		Title:       "多数派落盘提交验收报告（五副本 / 1200 条事故回放）",
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
		OSArch:      runtime.GOOS + "/" + runtime.GOARCH,
		CPU:         cpuModel(),
		RecordCount: recordCount,
	}

	root, err := os.MkdirTemp("", "commitcheck-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "创建临时目录失败：%v\n", err)
		os.Exit(2)
	}
	defer os.RemoveAll(root)

	scenarios := [][]Gate{
		gateMajorityAndLoss(root),
		gateLatency(),
		gateConcurrent(root),
		gateBoundary(),
		gateBaseline(root),
		gateArbitraryDoubleFault(root),
		gateMemory(),
	}
	for _, gs := range scenarios {
		for _, g := range gs {
			report.Gates = append(report.Gates, g)
			mark := "PASS"
			if !g.Pass {
				mark = "FAIL"
			}
			fmt.Printf("[%s] %s\n", mark, g.Title)
			fmt.Printf("       口径：%s\n", g.Gate)
			fmt.Printf("       实测：%s\n", g.Actual)
		}
	}

	report.OverallPass = true
	for _, g := range report.Gates {
		if !g.Pass {
			report.OverallPass = false
		}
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
	fmt.Println("\n全部验收项通过 ✅")
}

func payload(i int) []byte { return []byte(fmt.Sprintf("v-%06d", i)) }

func failedGate(name, title, criterion, actual string) Gate {
	return Gate{Name: name, Title: title, Gate: criterion, Actual: "驱动内部错误：" + actual, Pass: false}
}

// gateMajorityAndLoss 承载门禁 1+2，共享同一条题面时间线集群。
func gateMajorityAndLoss(root string) []Gate {
	dir := filepath.Join(root, "fixed")
	c, err := duracluster.New(duracluster.Config{Nodes: 5, Term: 1, DataDir: dir})
	if err != nil {
		g := failedGate("majority_durable_commit", "只在多数派落盘后提交", "5 副本 >=3 个 fsync 后才提交", err.Error())
		return []Gate{g, g}
	}
	defer c.Close()

	records := make([]duracluster.Record, 0, recordCount)
	phase1Premature := 0
	for i := 1; i <= recordCount; i++ {
		rec, err := c.Propose(payload(i)) // r0 真实 fsync
		if err != nil {
			g := failedGate("majority_durable_commit", "只在多数派落盘后提交", "", err.Error())
			return []Gate{g}
		}
		records = append(records, rec)
		if err := c.PersistOn(1, rec); err != nil { // r1 真实 fsync
			g := failedGate("majority_durable_commit", "只在多数派落盘后提交", "", err.Error())
			return []Gate{g}
		}
		if c.CommitIndex() > 0 {
			phase1Premature++
		}
	}
	phase1Commit := c.CommitIndex()
	wmPhase1 := c.DurableWatermarks()

	// 第三副本恰好补齐到多数派边界。
	boundarySteps := 0
	for _, rec := range records {
		if err := c.PersistOn(2, rec); err != nil {
			g := failedGate("majority_durable_commit", "只在多数派落盘后提交", "", err.Error())
			return []Gate{g}
		}
		if c.CommitIndex() == rec.Index {
			boundarySteps++
		}
	}
	finalCommit := c.CommitIndex()
	_, decisionMax := c.DecisionStats()

	// 原事故中的两个落盘副本同时故障并毁盘。
	if err := c.Crash(0, true); err != nil {
		return []Gate{failedGate("zero_loss_incident_replay", "事故回放丢失为 0", "", err.Error())}
	}
	if err := c.Crash(1, true); err != nil {
		return []Gate{failedGate("zero_loss_incident_replay", "事故回放丢失为 0", "", err.Error())}
	}
	res := c.RecoverFromSurvivors(records, 2, 3, 4)

	g1Pass := phase1Commit == 0 && phase1Premature == 0 &&
		wmPhase1[0] == recordCount && wmPhase1[1] == recordCount &&
		finalCommit == recordCount && boundarySteps == recordCount && c.Quorum() == 3
	g2Pass := res.Recovered == recordCount && len(res.Missing) == 0 && len(res.Mismatch) == 0

	metrics := map[string]any{
		"phase1_durable_watermarks": wmPhase1,
		"phase1_commit_index":       phase1Commit,
		"phase1_premature_commits":  phase1Premature,
		"boundary_commit_steps":     boundarySteps,
		"final_commit_index":        finalCommit,
		"quorum":                    c.Quorum(),
		"decision_max_latency_ns":   decisionMax.Nanoseconds(),
		"recovered":                 res.Recovered,
		"missing":                   len(res.Missing),
		"mismatch":                  len(res.Mismatch),
		"recovered_from_replica":    res.FromReplica,
	}
	g1 := Gate{
		Name:  "majority_durable_commit",
		Title: "只在多数派落盘后提交（5 副本门槛=3）",
		Gate:  "任意索引的落盘确认副本数 < 3 时 commitIndex 必须为 0；恰好 3 时必须推进",
		Actual: fmt.Sprintf("阶段一仅 r0/r1 落盘：commitIndex=%d（提前提交次数=%d），水位=%v；阶段二 r2 补齐后 %d/%d 条逐条提交，最终 commit=%d，生产判定 max=%v",
			phase1Commit, phase1Premature, wmPhase1, boundarySteps, recordCount, finalCommit, decisionMax),
		Pass:    g1Pass,
		Metrics: metrics,
	}
	g2 := Gate{
		Name:  "zero_loss_incident_replay",
		Title: "题面事故回放：两原始副本双故障后 1200 条零丢失",
		Gate:  "r0/r1 毁盘后从存活 r2 WAL 恢复 1200/1200，missing=0 mismatch=0",
		Actual: fmt.Sprintf("r0/r1 同时故障并删除 WAL；存活副本恢复=%d/%d，缺失=%d，载荷错配=%d；各存活副本帧数=%v",
			res.Recovered, recordCount, len(res.Missing), len(res.Mismatch), res.FromReplica),
		Pass:    g2Pass,
		Metrics: metrics,
	}
	return []Gate{g1, g2}
}

// gateLatency 门禁 3：纯判定延迟分布。
func gateLatency() []Gate {
	vec := []int{recordCount, recordCount, recordCount, 0, 0} // 5 副本恰好 3 票边界
	const rounds, perRound = 3, 10000
	all := make([]time.Duration, 0, rounds*perRound)
	sink := 0
	for r := 0; r < rounds; r++ {
		for i := 0; i < perRound; i++ {
			start := time.Now()
			got := commit.DurableCommitIndex(vec, 3)
			all = append(all, time.Since(start))
			sink += got
		}
	}
	runtime.KeepAlive(sink)
	p50, p99, p999, maxD := percentile(all)
	pass := p99 <= latencyLimit && maxD <= latencyLimit
	return []Gate{{
		Name:  "decision_latency_5ms",
		Title: "提交判定耗时 5 毫秒以内",
		Gate:  "多数派判定（排序计数）p99 与 max 均 <= 5ms",
		Actual: fmt.Sprintf("样本=%d（3 轮 x%d）p50=%v p99=%v p999=%v max=%v（上限 %v）",
			len(all), perRound, p50, p99, p999, maxD, latencyLimit),
		Pass: pass,
		Metrics: map[string]any{
			"samples": len(all), "p50_ns": p50.Nanoseconds(), "p99_ns": p99.Nanoseconds(),
			"p999_ns": p999.Nanoseconds(), "max_ns": maxD.Nanoseconds(), "limit_ns": latencyLimit.Nanoseconds(),
		},
	}}
}

// gateConcurrent 门禁 5：并发提交索引一致性 + 并发观测单调。
func gateConcurrent(root string) []Gate {
	const producers, per = 16, 75
	const total = producers * per
	dir := filepath.Join(root, "concurrent")
	c, err := duracluster.New(duracluster.Config{Nodes: 5, Term: 1, DataDir: dir})
	if err != nil {
		return []Gate{failedGate("concurrent_index_consistent", "并发提交观测到的索引一致", "", err.Error())}
	}
	defer c.Close()

	type pair struct {
		idx  int
		data string
	}
	results := make(chan pair, total)
	stop := make(chan struct{})
	var obsWg sync.WaitGroup
	var observerLast atomic.Int64
	var decreases atomic.Int64
	var samples atomic.Int64
	obsWg.Add(1)
	go func() {
		defer obsWg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			ci := int64(c.CommitIndex())
			last := observerLast.Load()
			if ci < last {
				decreases.Add(1)
			}
			for {
				cur := observerLast.Load()
				if ci <= cur || observerLast.CompareAndSwap(cur, ci) {
					break
				}
			}
			samples.Add(1)
			runtime.Gosched()
		}
	}()

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for j := 0; j < per; j++ {
				data := fmt.Sprintf("writer-%02d-item-%03d", p, j)
				idx, ci, err := c.Submit([]byte(data))
				if err != nil {
					fmt.Fprintf(os.Stderr, "并发 Submit 失败：%v\n", err)
					return
				}
				if ci < idx {
					fmt.Fprintf(os.Stderr, "提交水位 %d < 索引 %d\n", ci, idx)
				}
				results <- pair{idx: idx, data: data}
			}
		}(p)
	}
	wg.Wait()
	close(results)

	// 等并发观察者真正读到最终水位后再停止，避免停止信号竞态导致假失败。
	if fc := c.CommitIndex(); fc != total {
		return []Gate{failedGate("concurrent_index_consistent", "并发提交观测到的索引一致",
			"结算提交水位应为 1200", fmt.Sprintf("commit=%d", fc))}
	}
	deadline := time.Now().Add(5 * time.Second)
	for observerLast.Load() < total && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	close(stop)
	obsWg.Wait()

	countByIndex := make(map[int]int, total)
	dataByIndex := make(map[int]string, total)
	for p := range results {
		countByIndex[p.idx]++
		dataByIndex[p.idx] = p.data
	}
	unique := len(countByIndex)
	badIndexes := 0
	for i := 1; i <= total; i++ {
		if countByIndex[i] != 1 {
			badIndexes++
		}
	}
	finalCommit := c.CommitIndex()
	obsFinal := observerLast.Load()
	dec := decreases.Load()
	smp := samples.Load()

	walConsistent := true
	walFrames := []int{}
	for r := 0; r < 5; r++ {
		recs, err := c.ReplayReplica(r)
		if err != nil || len(recs) != total {
			walConsistent = false
			walFrames = append(walFrames, -1)
			continue
		}
		walFrames = append(walFrames, len(recs))
		for k, rec := range recs {
			wantIdx := k + 1
			if rec.Index != wantIdx || string(rec.Data) != dataByIndex[wantIdx] {
				walConsistent = false
			}
		}
	}

	pass := unique == total && badIndexes == 0 && finalCommit == total && obsFinal == total && dec == 0 && walConsistent
	return []Gate{{
		Name:  "concurrent_index_consistent",
		Title: "并发提交观测到的索引一致（16 生产者 x75 = 1200）",
		Gate:  "返回索引恰为 1..1200 各一次；并发观测水位无倒退；五副本 WAL 索引→载荷完全一致",
		Actual: fmt.Sprintf("不同索引=%d/%d，重复/空洞索引=%d，结算 commit=%d，观察者终值=%d（采样 %d 次），水位倒退=%d，五副本 WAL 帧数=%v 且逐索引载荷一致=%v",
			unique, total, badIndexes, finalCommit, obsFinal, smp, dec, walFrames, walConsistent),
		Pass: pass,
		Metrics: map[string]any{
			"producers": producers, "per_producer": per, "total": total,
			"unique_indexes": unique, "duplicate_or_gap_indexes": badIndexes,
			"final_commit_index": finalCommit, "observer_final": obsFinal,
			"observer_samples": smp, "observer_decreases": dec,
			"wal_frames": walFrames, "wal_payloads_consistent": walConsistent,
		},
	}}
}

// gateBoundary 门禁 6：“副本数恰好过半”边界矩阵。
func gateBoundary() []Gate {
	type row struct {
		N, Q, Acks, Got int
	}
	var rows []row
	allPass := true
	details := []string{}
	for n := 1; n <= 9; n++ {
		q := n/2 + 1
		for _, acks := range []int{q - 1, q, q + 1} {
			if acks < 0 || acks > n {
				continue
			}
			durable := make([]int, n)
			for i := 0; i < acks; i++ {
				durable[i] = 100
			}
			got := commit.DurableCommitIndex(durable, q)
			want := 0
			if acks >= q {
				want = 100
			}
			ok := got == want
			if !ok {
				allPass = false
			}
			rows = append(rows, row{n, q, acks, got})
			tag := "q-1下沿"
			if acks == q {
				tag = "恰好q"
			} else if acks == q+1 {
				tag = "q+1"
			}
			sym := "✓"
			if !ok {
				sym = "✗"
			}
			details = append(details, fmt.Sprintf("n=%d q=%d acks=%d[%s]=>%d/want%d%s", n, q, acks, tag, got, want, sym))
		}
	}
	// 题面主边界 n=5 精确 3 票的判定延迟采样。
	vec := []int{1200, 1200, 1200, 0, 0}
	var maxD time.Duration
	for i := 0; i < 2000; i++ {
		s := time.Now()
		_ = commit.DurableCommitIndex(vec, 3)
		if d := time.Since(s); d > maxD {
			maxD = d
		}
	}
	if maxD > latencyLimit {
		allPass = false
	}
	return []Gate{{
		Name:   "exact_half_boundary_no_degrade",
		Title:  "副本数恰好过半边界不退化（n=1..9 的 q-1/q/q+1）",
		Gate:   "acks=q-1 不提交；acks=q（恰好过半）立即提交且延迟不退化；偶数 n 的一半(n/2)不被误判",
		Actual: strings.Join(details, "；") + fmt.Sprintf("；n=5 精确 3 票 2000 次判定 max=%v", maxD),
		Pass:   allPass,
		Metrics: map[string]any{
			"matrix_rows": len(rows), "boundary_max_latency_ns": maxD.Nanoseconds(), "n5_q3_vector": vec,
		},
	}}
}

// gateBaseline 门禁 7：修复前模型复现事故（验收有效性对照）。
func gateBaseline(root string) []Gate {
	const n = 5
	qBuggy := n / 2 // 错误门槛：2，漏掉 +1
	dir := filepath.Join(root, "baseline")
	c, err := duracluster.New(duracluster.Config{Nodes: n, Term: 1, DataDir: dir})
	if err != nil {
		return []Gate{failedGate("incident_baseline_reproduced", "修复前模型可复现事故", "", err.Error())}
	}
	defer c.Close()

	legacyCommit := 0
	expected := make([]duracluster.Record, 0, recordCount)
	for i := 1; i <= recordCount; i++ {
		rec, err := c.Propose(payload(i)) // r0
		if err != nil {
			return []Gate{failedGate("incident_baseline_reproduced", "修复前模型可复现事故", "", err.Error())}
		}
		expected = append(expected, rec)
		if err := c.PersistOn(1, rec); err != nil { // 仅 r0/r1 两副本落盘
			return []Gate{failedGate("incident_baseline_reproduced", "修复前模型可复现事故", "", err.Error())}
		}
		legacyCommit = legacyQuorumCommit(c.DurableWatermarks(), qBuggy)
	}
	legacyFalseCommits := legacyCommit
	if err := c.Crash(0, true); err != nil {
		return []Gate{failedGate("incident_baseline_reproduced", "修复前模型可复现事故", "", err.Error())}
	}
	if err := c.Crash(1, true); err != nil {
		return []Gate{failedGate("incident_baseline_reproduced", "修复前模型可复现事故", "", err.Error())}
	}
	res := c.RecoverFromSurvivors(expected, 2, 3, 4)
	pass := legacyFalseCommits == recordCount && res.Recovered == 0 && len(res.Missing) == recordCount
	return []Gate{{
		Name:  "incident_baseline_reproduced",
		Title: "修复前模型复现事故（验收有效性对照）",
		Gate:  "旧门槛 n/2=2 下仅两副本落盘即判提交 1200；两副本毁盘后恢复 0、丢失 1200",
		Actual: fmt.Sprintf("旧规则误提交=%d/%d；双副本毁盘后存活副本恢复=%d，丢失=%d（题面事故完整复现）",
			legacyFalseCommits, recordCount, res.Recovered, len(res.Missing)),
		Pass: pass,
		Metrics: map[string]any{
			"buggy_quorum": qBuggy, "legacy_committed": legacyFalseCommits,
			"recovered_after_double_destroy": res.Recovered, "lost": len(res.Missing),
		},
	}}
}

// gateArbitraryDoubleFault 门禁 8：五副本全部落盘后任意两副本毁盘仍零丢失。
func gateArbitraryDoubleFault(root string) []Gate {
	dir := filepath.Join(root, "arbitrary")
	c, err := duracluster.New(duracluster.Config{Nodes: 5, Term: 1, DataDir: dir})
	if err != nil {
		return []Gate{failedGate("arbitrary_double_fault_zero_loss", "任意双副本故障零丢失", "", err.Error())}
	}
	defer c.Close()
	expected := make([]duracluster.Record, 0, recordCount)
	for i := 1; i <= recordCount; i++ {
		idx, ci, err := c.Submit(payload(i)) // 全部 5 副本真实 fsync
		if err != nil {
			return []Gate{failedGate("arbitrary_double_fault_zero_loss", "任意双副本故障零丢失", "", err.Error())}
		}
		if idx != i || ci != i {
			return []Gate{failedGate("arbitrary_double_fault_zero_loss", "任意双副本故障零丢失",
				"Submit 返回索引与提交水位应逐条等于序号",
				fmt.Sprintf("第 %d 次 Submit idx=%d ci=%d", i, idx, ci))}
		}
		expected = append(expected, duracluster.Record{Index: i, Term: 1, Data: payload(i)})
	}
	if err := c.Crash(1, true); err != nil {
		return []Gate{failedGate("arbitrary_double_fault_zero_loss", "任意双副本故障零丢失", "", err.Error())}
	}
	if err := c.Crash(3, true); err != nil { // 任意两个（r1、r3）同时毁盘
		return []Gate{failedGate("arbitrary_double_fault_zero_loss", "任意双副本故障零丢失", "", err.Error())}
	}
	res := c.RecoverFromSurvivors(expected, 0, 2, 4)
	pass := res.Recovered == recordCount && len(res.Missing) == 0 && len(res.Mismatch) == 0
	return []Gate{{
		Name:  "arbitrary_double_fault_zero_loss",
		Title: "五副本全落盘后任意两副本毁盘：1200 条仍可完整恢复",
		Gate:  "崩溃集合 {r1,r3} 并删除 WAL；从 {r0,r2,r4} 恢复 1200/1200",
		Actual: fmt.Sprintf("恢复=%d/%d missing=%d mismatch=%d 存活副本帧数=%v",
			res.Recovered, recordCount, len(res.Missing), len(res.Mismatch), res.FromReplica),
		Pass: pass,
		Metrics: map[string]any{
			"crashed_destroyed": []int{1, 3}, "survivors": []int{0, 2, 4},
			"recovered": res.Recovered, "missing": len(res.Missing), "mismatch": len(res.Mismatch),
		},
	}}
}

// gateMemory 门禁 4：本驱动二进制的常驻内存峰值口径。
func gateMemory() []Gate {
	runtime.GC()
	runtime.GC()
	debug.FreeOSMemory()
	vmHWM := procStatusBytes("VmHWM")
	vmRSS := procStatusBytes("VmRSS")
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	pass := vmHWM > 0 && vmHWM <= memLimitBytes
	return []Gate{{
		Name:  "resident_memory_16mib",
		Title: "常驻内存 16MB 以内（精简二进制峰值常驻口径）",
		Gate:  "Linux /proc/self/status VmHWM 峰值 <= 16MiB",
		Actual: fmt.Sprintf("VmHWM=%.2fMiB VmRSS=%.2fMiB HeapAlloc=%.2fMiB HeapSys=%.2fMiB（上限 16MiB）",
			float64(vmHWM)/1024/1024, float64(vmRSS)/1024/1024,
			float64(ms.HeapAlloc)/1024/1024, float64(ms.HeapSys)/1024/1024),
		Pass: pass,
		Metrics: map[string]any{
			"vm_hwm_bytes": vmHWM, "vm_rss_bytes": vmRSS,
			"heap_alloc_bytes": ms.HeapAlloc, "heap_sys_bytes": ms.HeapSys,
			"limit_bytes": memLimitBytes,
		},
	}}
}

// legacyQuorumCommit 是修复前判定的驱动内对照：错误门槛 q=n/2 下的第 q 大水位。
func legacyQuorumCommit(durable []int, q int) int {
	if q <= 0 || len(durable) < q {
		return 0
	}
	ordered := append([]int(nil), durable...)
	sort.Ints(ordered)
	return ordered[len(ordered)-q]
}

func percentile(d []time.Duration) (p50, p99, p999, maxD time.Duration) {
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	n := len(s)
	return s[n/2], s[n*99/100], s[n*999/1000], s[n-1]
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
	fmt.Println("================ 多数派落盘提交验收报告 ================")
	fmt.Printf("生成时间：%s\n", r.GeneratedAt)
	fmt.Printf("环境：%s · %s\n", r.GoVersion, r.OSArch)
	if r.CPU != "" {
		fmt.Printf("CPU：%s\n", r.CPU)
	}
	for _, g := range r.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %s\n", mark, g.Title)
		fmt.Printf("        %s\n", g.Actual)
	}
	fmt.Println("--------------------------------------------------")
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
