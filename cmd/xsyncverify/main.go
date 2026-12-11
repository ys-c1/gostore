// Command xsyncverify 是跨集群时钟冲突修复的一键验收驱动。
//
// 它不使用任何替身实现：裁决走 internal/xcluster 的生产代码 Decide/Apply，
// 事故对照是驱动内一个忠实复刻“后到无条件覆盖”的朴素模型，跑同一份
// 300 轮事故时序，用来证明负载确实能复现题面的 300 次回滚。
//
// 六项验收口径全部落成可判定检查并写入 JSON：
//  1. 按时钟保留较新值（300/300 轮终值等于高时钟记录）；
//  2. 错误覆盖计数为 0（wrongOverwrites=rollbacks=0）；
//  3. 同步决策 p99 ≤ 0.1ms（逐次计时真实 Decide）；
//  4. 进程峰值常驻内存 VmHWM ≤ 32MiB（/proc/self/status 真实读数）；
//  5. 并发同步下两集群终态一致、并发读观测不到时钟倒退；
//  6. 两集群时钟相等边界上按 Origin 确定性收敛，零分歧。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/xcluster"
)

const (
	limitDecisionP99Ns = int64(100_000) // 0.1 毫秒
	limitMemoryBytes   = int64(32 << 20)
	defaultJobUID      = "reczz28kBH0VVmeQ"
)

// Check 是一条验收项的机器可读结果。
type Check struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Value  any    `json:"value,omitempty"`
	Limit  any    `json:"limit,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// MemoryReport 是进程内存口径。
type MemoryReport struct {
	RSSBytes   int64 `json:"rssBytes"`
	HWMBytes   int64 `json:"hwmBytes"`
	LimitBytes int64 `json:"limitBytes"`
	HeapAlloc  int64 `json:"heapAllocBytes"`
	HeapSys    int64 `json:"heapSysBytes"`
}

// Metrics 汇总场景计数。
type Metrics struct {
	RoundsCorrect            int   `json:"roundsCorrect"`
	WrongOverwrites          int64 `json:"wrongOverwrites"`
	Rollbacks                int64 `json:"rollbacks"`
	ErroneousOverwrites      int64 `json:"erroneousOverwrites"`
	NaiveRollbacks           int64 `json:"naiveRollbacks"`
	NaiveReproducedIncident  bool  `json:"naiveReproducedIncident"`
	TwoClusterMismatches     int64 `json:"twoClusterMismatches"`
	ConcurrentApplies        int64 `json:"concurrentApplies"`
	ConcurrentMismatches     int64 `json:"concurrentMismatches"`
	ObservedClockRegressions int64 `json:"observedClockRegressions"`
	BoundaryRounds           int   `json:"boundaryRounds"`
	TieMismatches            int64 `json:"tieMismatches"`
	LegacyTieDivergences     int64 `json:"legacyTieDivergences"`
}

// Report 是落盘的完整验收报告。
type Report struct {
	UID             string                `json:"uid"`
	GeneratedAt     string                `json:"generatedAt"`
	Pass            bool                  `json:"pass"`
	Rounds          int                   `json:"rounds"`
	Readers         int                   `json:"readers"`
	LatencySamples  int                   `json:"latencySamples"`
	Checks          []Check               `json:"checks"`
	Metrics         Metrics               `json:"metrics"`
	DecisionLatency xcluster.LatencyStats `json:"decisionLatency"`
	ApplyLatency    xcluster.LatencyStats `json:"applyLatency"`
	Memory          MemoryReport          `json:"memory"`
}

// naiveArrival 复刻题面缺陷：到达即覆盖（后到赢），不看时钟。
type naiveArrival struct {
	cur       xcluster.Record
	has       bool
	rollbacks int64
}

func (s *naiveArrival) apply(r xcluster.Record) {
	if s.has && r.Clock < s.cur.Clock {
		s.rollbacks++
	}
	s.cur, s.has = r, true
}

// legacyTiePair 复刻修复前的等时钟行为：Prefer(local,remote)=
// local.Clock >= remote.Clock，等时钟时本地恒胜，两个集群因此分叉。
type legacyTiePair struct {
	divergences int64
}

func (p *legacyTiePair) round(a, b xcluster.Record) {
	c1, c2 := a, b
	if !(c1.Clock >= b.Clock) { // 本地 c1 视角的旧 Prefer
		c1 = b
	}
	if !(c2.Clock >= a.Clock) { // 本地 c2 视角的旧 Prefer
		c2 = a
	}
	if c1 != c2 {
		p.divergences++
	}
}

func main() {
	roundsN := flag.Int("rounds", 300, "事故轮次（题面为 300）")
	boundaryN := flag.Int("boundary-rounds", 300, "等时钟边界演练轮次")
	samples := flag.Int("latency-samples", 200000, "决策延迟逐次采样数")
	readers := flag.Int("readers", 4, "并发观测读协程数")
	out := flag.String("out", "artifacts/xcluster-report.json", "JSON 报告输出路径")
	uid := flag.String("uid", defaultJobUID, "作业 UID（写入报告）")
	flag.Parse()

	if *roundsN <= 0 || *boundaryN <= 0 || *samples <= 0 || *readers <= 0 {
		fmt.Fprintln(os.Stderr, "参数必须全部为正数")
		os.Exit(2)
	}

	rep := &Report{
		UID:            *uid,
		GeneratedAt:    time.Now().Format(time.RFC3339),
		Rounds:         *roundsN,
		Readers:        *readers,
		LatencySamples: *samples,
		Checks:         []Check{},
	}
	passAll := true
	addCheck := func(c Check) {
		rep.Checks = append(rep.Checks, c)
		if !c.Pass {
			passAll = false
		}
		line := "[PASS] " + c.Name
		if !c.Pass {
			line = "[FAIL] " + c.Name
		}
		fmt.Println(line)
		if c.Detail != "" {
			fmt.Println("       " + c.Detail)
		}
	}

	fmt.Println("================ 跨集群时钟冲突验收报告 ================")
	fmt.Printf("生成时间：%s\n", rep.GeneratedAt)
	fmt.Printf("负载：事故 %d 轮（高时钟先到、低时钟后到）；等时钟边界 %d 轮；并发读 %d；延迟样本 %d\n",
		*roundsN, *boundaryN, *readers, *samples)

	rounds := xcluster.BuildIncidentRounds(*roundsN, "c1", "c2", "k")

	// ---- 检查 1+2：事故复现对照与修复后 300 轮零覆盖 ----
	naive := &naiveArrival{}
	fixed := xcluster.NewCluster("sync-ingress")
	roundsCorrect := 0
	for _, rd := range rounds {
		naive.apply(rd.High)
		naive.apply(rd.Low)

		fixed.Apply(rd.High)
		d := fixed.Apply(rd.Low)
		got, ok := fixed.Get("k")
		if ok && got == rd.High && d.Action == xcluster.ActionRejectedStale {
			roundsCorrect++
		}
	}
	st := fixed.Stats()
	rep.Metrics.RoundsCorrect = roundsCorrect
	rep.Metrics.WrongOverwrites = st.WrongOverwrites
	rep.Metrics.Rollbacks = st.Rollbacks
	rep.Metrics.ErroneousOverwrites = st.WrongOverwrites
	rep.Metrics.NaiveRollbacks = naive.rollbacks
	rep.Metrics.NaiveReproducedIncident = naive.rollbacks == int64(*roundsN)

	addCheck(Check{
		ID: "clock_newer_kept", Name: "按时钟保留较新值",
		Pass: roundsCorrect == *roundsN, Value: roundsCorrect, Limit: *roundsN,
		Detail: fmt.Sprintf("%d/%d 轮终值等于 Clock 更大的记录（裁决顺序 (Clock 降序, Origin 升序)，与到达顺序无关）",
			roundsCorrect, *roundsN),
	})
	addCheck(Check{
		ID: "wrong_overwrite_zero", Name: "被覆盖为 0：错误覆盖与回滚计数",
		Pass:  st.WrongOverwrites == 0 && st.Rollbacks == 0,
		Value: map[string]int64{"wrongOverwrites": st.WrongOverwrites, "rollbacks": st.Rollbacks},
		Limit: 0,
		Detail: fmt.Sprintf("修复引擎 wrongOverwrites=%d rollbacks=%d；同一事故时序上忠实的“后到覆盖”对照模型复现 naiveRollbacks=%d（%s）",
			st.WrongOverwrites, st.Rollbacks, naive.rollbacks,
			map[bool]string{true: "事故负载真实成立", false: "对照模型未复现 300 次回滚，验收场景无效"}[rep.Metrics.NaiveReproducedIncident]),
	})
	if !rep.Metrics.NaiveReproducedIncident {
		passAll = false
	}

	// ---- 检查 5a：两个集群双向同步逐轮收敛 ----
	ca := xcluster.NewCluster("c1")
	cb := xcluster.NewCluster("c2")
	var twoMismatch int64
	for _, rd := range rounds {
		ca.Apply(rd.A)
		cb.Apply(rd.B)
		ca.Apply(rd.B)
		cb.Apply(rd.A)
		ra, _ := ca.Get("k")
		rb, _ := cb.Get("k")
		if ra != rd.High || rb != rd.High || ra != rb {
			twoMismatch++
		}
	}
	rep.Metrics.TwoClusterMismatches = twoMismatch

	// ---- 检查 5b：并发同步风暴 + 并发读时钟观测 ----
	ccA := xcluster.NewCluster("c1")
	ccB := xcluster.NewCluster("c2")
	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	var regressions atomic.Int64
	for i := 0; i < *readers; i++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			lastA, lastB := -1, -1
			for {
				select {
				case <-stop:
					return
				default:
				}
				if r, ok := ccA.Get("k"); ok {
					if r.Clock < lastA {
						regressions.Add(1)
					} else if r.Clock > lastA {
						lastA = r.Clock
					}
				}
				if r, ok := ccB.Get("k"); ok {
					if r.Clock < lastB {
						regressions.Add(1)
					} else if r.Clock > lastB {
						lastB = r.Clock
					}
				}
				runtime.Gosched()
			}
		}()
	}

	var concurrentMismatch atomic.Int64
	var concurrentApplies int64
	for _, rd := range rounds {
		var gw sync.WaitGroup
		for _, cl := range []*xcluster.Cluster{ccA, ccB} {
			for _, r := range []xcluster.Record{rd.A, rd.B} {
				gw.Add(1)
				concurrentApplies++
				go func(cl *xcluster.Cluster, r xcluster.Record) {
					defer gw.Done()
					cl.Apply(r)
				}(cl, r)
			}
		}
		gw.Wait()
		ra, _ := ccA.Get("k")
		rb, _ := ccB.Get("k")
		if ra != rd.High || rb != rd.High {
			concurrentMismatch.Add(1)
		}
	}
	close(stop)
	readerWG.Wait()

	rep.Metrics.ConcurrentApplies = concurrentApplies
	rep.Metrics.ConcurrentMismatches = concurrentMismatch.Load()
	rep.Metrics.ObservedClockRegressions = regressions.Load()
	ccStA, ccStB := ccA.Stats(), ccB.Stats()
	concurrentOK := rep.Metrics.ConcurrentMismatches == 0 &&
		rep.Metrics.ObservedClockRegressions == 0 &&
		ccStA.Rollbacks == 0 && ccStB.Rollbacks == 0

	addCheck(Check{
		ID: "concurrent_clocks_consistent", Name: "并发同步观测到的时钟一致",
		Pass: concurrentOK,
		Value: map[string]int64{
			"concurrentApplies":        rep.Metrics.ConcurrentApplies,
			"concurrentMismatches":     rep.Metrics.ConcurrentMismatches,
			"observedClockRegressions": rep.Metrics.ObservedClockRegressions,
			"clusterRollbacks":         ccStA.Rollbacks + ccStB.Rollbacks,
		},
		Limit: 0,
		Detail: fmt.Sprintf("每轮 4 个并发 Apply（两集群×两条记录）共 %d 次；结算不一致=%d；%d 个读协程飞行观测时钟倒退=%d；两集群回滚=%d",
			rep.Metrics.ConcurrentApplies, rep.Metrics.ConcurrentMismatches, *readers,
			rep.Metrics.ObservedClockRegressions, ccStA.Rollbacks+ccStB.Rollbacks),
	})
	addCheck(Check{
		ID: "two_cluster_converge", Name: "双向同步两集群终态一致",
		Pass: twoMismatch == 0, Value: twoMismatch, Limit: 0,
		Detail: fmt.Sprintf("300 轮本地写+双向交叉同步后，每轮两集群均等于时钟胜者，分歧轮数=%d", twoMismatch),
	})

	// ---- 检查 6：等时钟边界 ----
	boundary := xcluster.BuildEqualClockRounds(*boundaryN, "c1", "c2", "k")
	var tieMismatch int64
	legacy := &legacyTiePair{}
	tieA := xcluster.NewCluster("c1")
	tieB := xcluster.NewCluster("c2")
	for _, rd := range boundary {
		legacy.round(rd.A, rd.B)

		for _, ord := range [][2]xcluster.Record{{rd.A, rd.B}, {rd.B, rd.A}} {
			c := xcluster.NewCluster("tie-ingress")
			c.Apply(ord[0])
			c.Apply(ord[1])
			got, _ := c.Get("k")
			if got != rd.High {
				tieMismatch++
			}
		}

		tieA.Apply(rd.A)
		tieB.Apply(rd.B)
		tieA.Apply(rd.B)
		tieB.Apply(rd.A)
		ra, _ := tieA.Get("k")
		rb, _ := tieB.Get("k")
		if ra != rd.High || rb != rd.High || ra != rb {
			tieMismatch++
		}
	}
	rep.Metrics.BoundaryRounds = *boundaryN
	rep.Metrics.TieMismatches = tieMismatch
	rep.Metrics.LegacyTieDivergences = legacy.divergences

	addCheck(Check{
		ID: "equal_clock_boundary", Name: "两集群时钟相等边界不退化",
		Pass: tieMismatch == 0 && legacy.divergences == int64(*boundaryN),
		Value: map[string]int64{
			"tieMismatches":        tieMismatch,
			"legacyTieDivergences": legacy.divergences,
		},
		Limit: 0,
		Detail: fmt.Sprintf("等时钟 %d 轮，每轮覆盖两种到达顺序+双向同步，按 Origin 字典序收敛到同一记录，分歧=%d；旧的 >= 本地决胜对照在同负载下每轮分叉（divergences=%d）",
			*boundaryN, tieMismatch, legacy.divergences),
	})

	// ---- 检查 3：同步决策延迟（逐次计时真实 Decide）----
	latA := xcluster.Record{Key: "k", Origin: "c1", Clock: 1 << 30, Value: 1}
	latB := xcluster.Record{Key: "k", Origin: "c2", Clock: 1<<30 - 1, Value: 2}
	var sink xcluster.Record
	for i := 0; i < 10000; i++ {
		sink = xcluster.Decide(latA, latB)
	}
	rep.DecisionLatency = xcluster.MeasureLatency(*samples, func() {
		sink = xcluster.Decide(latA, latB)
	})
	applyCluster := xcluster.NewCluster("latency-apply")
	applyCluster.Apply(xcluster.Record{Key: "k", Origin: "c1", Clock: 1_000_000, Value: 1})
	applySamples := *samples / 10
	if applySamples <= 0 {
		applySamples = 10000
	}
	rep.ApplyLatency = xcluster.MeasureLatency(applySamples, func() {
		_ = applyCluster.Apply(xcluster.Record{Key: "k", Origin: "c2", Clock: 1, Value: 2})
	})
	latOK := rep.DecisionLatency.P99Ns <= limitDecisionP99Ns
	addCheck(Check{
		ID: "decision_latency_0_1ms", Name: "同步决策 0.1 毫秒以内",
		Pass: latOK,
		Value: map[string]int64{
			"p50Ns":      rep.DecisionLatency.P50Ns,
			"p99Ns":      rep.DecisionLatency.P99Ns,
			"maxNs":      rep.DecisionLatency.MaxNs,
			"applyP99Ns": rep.ApplyLatency.P99Ns,
		},
		Limit: map[string]int64{"p99Ns": limitDecisionP99Ns},
		Detail: fmt.Sprintf("Decide 逐次采样 %d：p50=%dns p95=%dns p99=%dns max=%dns mean=%.1fns（门限 p99≤100000ns）；含锁与地图写回的 Apply p99=%dns",
			rep.DecisionLatency.Samples, rep.DecisionLatency.P50Ns, rep.DecisionLatency.P95Ns,
			rep.DecisionLatency.P99Ns, rep.DecisionLatency.MaxNs, rep.DecisionLatency.MeanNs, rep.ApplyLatency.P99Ns),
	})
	_ = sink

	// ---- 检查 4：常驻内存（真实 /proc 读数，VmHWM 为峰值高水位）----
	runtime.GC()
	rss, hwm, memErr := xcluster.ProcessMemory()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rep.Memory = MemoryReport{
		RSSBytes:   rss,
		HWMBytes:   hwm,
		LimitBytes: limitMemoryBytes,
		HeapAlloc:  int64(ms.HeapAlloc),
		HeapSys:    int64(ms.HeapSys),
	}
	memOK := memErr == nil && hwm > 0 && hwm <= limitMemoryBytes
	memDetail := fmt.Sprintf("VmRSS=%.2fMiB VmHWM=%.2fMiB（32MiB 上限）HeapAlloc=%.2fMiB",
		float64(rss)/1048576, float64(hwm)/1048576, float64(ms.HeapAlloc)/1048576)
	if memErr != nil {
		memDetail = "读取内存失败：" + memErr.Error()
	}
	addCheck(Check{
		ID: "resident_memory_32mb", Name: "常驻内存 32MB 以内",
		Pass: memOK, Value: hwm, Limit: limitMemoryBytes, Detail: memDetail,
	})

	rep.Pass = passAll
	fmt.Println()
	if rep.Pass {
		fmt.Println("================ 总体结论：PASS（六项验收全部满足）================")
	} else {
		fmt.Println("================ 总体结论：FAIL（存在未满足的验收项）================")
	}
	fmt.Println("证据 JSON：" + *out)

	if dir := filepath.Dir(*out); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintln(os.Stderr, "创建报告目录失败:", err)
			os.Exit(1)
		}
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, "序列化报告失败:", err)
		os.Exit(1)
	}
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "写报告失败:", err)
		os.Exit(1)
	}

	if !rep.Pass {
		os.Exit(1)
	}
}
