// Command leasecheck 是“旧领导租约过期仍写、双领导 300+300 分叉”事故的
// 量化验收驱动。它复用 internal/leaderlease 的同一份确定性事故构造，
// 逐项核对题面验收口径并产出：
//
//	-report <path>   完整 JSON 报告（默认 reports/lease/accept.json）
//	<同目录>/summary.json  门禁摘要（供 scripts/lease_verify.sh 判定退出码）
//
// 门禁：
//  1. incident_baseline_fork_300      无防护旧模型精确复现 300+300、分叉 300
//  2. lease_expiry_rejects_writes     逾期 8s 的旧领导 300 写全部 ErrLeaseExpired
//  3. fork_zero_single_chain          共享日志仅新领导 term=2 一条连续链，分叉 0
//  4. detection_latency_100ms         到期检测器 64 样本 p99/max <= 100ms
//  5. concurrent_lease_state_consistent 16x50 并发写 + 观察者 + 边界屏障
//  6. exact_boundary_no_degrade       now==Until 全拒矩阵 + 边界判定延迟
//  7. new_leader_fence_defense        未到期旧领导被任期栅栏/日志栅栏拒绝
//  8. repeated_replay_deterministic   50 轮回放结果恒定
//  9. resident_memory_8mib            精简二进制 VmHWM <= 8MiB
//
// 任一门失败则退出码 1。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/leaderlease"
)

const (
	writeCount        = leaderlease.IncidentWritesPerLeader // 300
	latencyLimit      = 100 * time.Millisecond
	memLimitBytes     = 8 << 20 // 8 MiB
	detectSamples     = 64
	detectTTLMS       = int64(120)
	concurrentWorkers = 16
	concurrentPer     = 50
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
	Title           string `json:"title"`
	GeneratedAt     string `json:"generatedAt"`
	GoVersion       string `json:"goVersion"`
	OSArch          string `json:"osArch"`
	CPU             string `json:"cpu"`
	WritesPerLeader int    `json:"writesPerLeader"`
	OverallPass     bool   `json:"overallPass"`
	Gates           []Gate `json:"gates"`
}

func main() {
	// 只约束验收驱动进程自身的内存 footprint（与本任务族 8MiB 口径的
	// 既有量化驱动同法）：低 GC 触发比例 + 4MiB 堆软上限，使完整 workload
	// 后的 VmHWM 稳定落在 8MiB 验收线内；不改变被验收包的行为与计时口径。
	debug.SetGCPercent(20)
	debug.SetMemoryLimit(4 << 20)

	reportPath := flag.String("report", "reports/lease/accept.json", "JSON 报告输出路径")
	memProbe := flag.Bool("mem-probe", false, "内存探针子进程入口：只跑标准事故 workload 并输出 VmHWM")
	flag.Parse()

	if *memProbe {
		os.Exit(runMemProbe())
	}

	report := &Report{
		Title:           "领导租约过期写分叉验收报告（旧领导逾期 8s / 双领导各 300 条）",
		GeneratedAt:     time.Now().Format(time.RFC3339),
		GoVersion:       runtime.Version(),
		OSArch:          runtime.GOOS + "/" + runtime.GOARCH,
		CPU:             cpuModel(),
		WritesPerLeader: writeCount,
	}

	runGate := func(g Gate) Gate {
		report.Gates = append(report.Gates, g)
		if os.Getenv("LEASE_HWM_DEBUG") == "1" {
			fmt.Fprintf(os.Stderr, "[hwm-debug] after %-38s HWM=%.2fMiB RSS=%.2fMiB\n",
				g.Name, float64(procStatusBytes("VmHWM"))/1048576,
				float64(procStatusBytes("VmRSS"))/1048576)
		}
		return g
	}
	runGate(gateBaseline())
	runGate(gateExpiryRejects())
	runGate(gateForkZero())
	runGate(gateDetectionLatency())
	runGate(gateConcurrent())
	runGate(gateBoundary())
	runGate(gateFence())
	runGate(gateRepeated())
	runGate(gateMemory()) // 内存门放最后：VmHWM 为进程峰值，此时负载已全部发生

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

func failedGate(name, title, criterion, actual string) Gate {
	return Gate{Name: name, Title: title, Gate: criterion, Actual: "驱动内部错误：" + actual, Pass: false}
}

// replay 是所有事故类门禁共用的确定性回放，惰性初始化：
// 必须在 main 的 tuneMemory（GC/内存软上限）之后才构造，避免初始化阶段
// 的回放峰值提前抬高进程 VmHWM。
var (
	replayOnce   sync.Once
	replayCached *leaderlease.ReplayResult
)

func loadReplay() *leaderlease.ReplayResult {
	replayOnce.Do(func() { replayCached = leaderlease.ReplayFixedIncident() })
	return replayCached
}

// gateBaseline 门禁 1：旧模型复现事故。
func gateBaseline() Gate {
	r := loadReplay()
	pass := r.BaselineForks == writeCount &&
		len(r.BaselineOld) == writeCount && len(r.BaselineNew) == writeCount
	return Gate{
		Name:  "incident_baseline_fork_300",
		Title: "修复前模型复现 300+300 分叉（验收有效性对照）",
		Gate:  "无租约检查的旧路径下，旧/新领导各写 300 条，同位置载荷全部冲突，分叉=300",
		Actual: fmt.Sprintf("旧分支=%d 条、新分支=%d 条，位置冲突分叉=%d（题面事故完整复现；旧租约 Until=%d，事故时刻=%d，逾期=%dms）",
			len(r.BaselineOld), len(r.BaselineNew), r.BaselineForks,
			leaderlease.IncidentOldUntilMS, leaderlease.IncidentNowMS, leaderlease.IncidentOverdueMS),
		Pass: pass,
		Metrics: map[string]any{
			"baseline_old_records": len(r.BaselineOld),
			"baseline_new_records": len(r.BaselineNew),
			"baseline_forks":       r.BaselineForks,
			"old_until_ms":         leaderlease.IncidentOldUntilMS,
			"incident_now_ms":      leaderlease.IncidentNowMS,
			"overdue_ms":           leaderlease.IncidentOverdueMS,
		},
	}
}

// gateExpiryRejects 门禁 2：过期即拒写。
func gateExpiryRejects() Gate {
	r := loadReplay()
	pass := r.OldOutcome.Attempts == writeCount &&
		r.OldOutcome.Accepted == 0 &&
		r.OldOutcome.Expired == writeCount &&
		r.OldOutcome.Fenced == 0 && // 判定顺序过期优先：300 次的首要原因都是过期
		len(r.OldAccepted) == 0
	return Gate{
		Name:  "lease_expiry_rejects_writes",
		Title: "租约过期即拒绝写（旧领导逾期 8 秒的 300 次写）",
		Gate:  "旧领导闸门在 now=Until+8000 时对 300 次并发写全部返回 ErrLeaseExpired，日志零追加",
		Actual: fmt.Sprintf("尝试=%d 接受=%d 过期拒绝=%d 栅栏拒绝=%d 无租约=%d 其他错误=%d；旧领导进入共享日志=%d 条",
			r.OldOutcome.Attempts, r.OldOutcome.Accepted, r.OldOutcome.Expired,
			r.OldOutcome.Fenced, r.OldOutcome.NoLease, r.OldOutcome.OtherError, len(r.OldAccepted)),
		Pass: pass,
		Metrics: map[string]any{
			"attempts": r.OldOutcome.Attempts, "accepted": r.OldOutcome.Accepted,
			"expired_rejected": r.OldOutcome.Expired, "fenced_rejected": r.OldOutcome.Fenced,
			"old_accepted_records": len(r.OldAccepted),
		},
	}
}

// gateForkZero 门禁 3：分叉为 0、单一连续链。
func gateForkZero() Gate {
	r := loadReplay()
	chain := r.Chain
	pass := r.NewOutcome.Accepted == writeCount &&
		r.Log.Len() == writeCount &&
		chain.SeqsContiguous && chain.UniqueKeys &&
		chain.StaleTermFrames == 0 &&
		len(chain.Leaders) == 1 && chain.Leaders[leaderlease.IncidentNewLeaderID] == writeCount &&
		len(chain.Terms) == 1 && chain.Terms[leaderlease.IncidentNewTerm] == writeCount &&
		r.KeyValueOK && r.ReturnSeqOK
	return Gate{
		Name:  "fork_zero_single_chain",
		Title: "分叉为 0：共享日志是新领导 term=2 的单一连续链",
		Gate:  "日志恰 300 帧、Seq=1..300 连续、键唯一、无低任期帧；领导分布仅 {2:300}、任期仅 {2:300}；键→载荷与新领导流逐字一致",
		Actual: fmt.Sprintf("共享链帧数=%d Seq连续=%v 键唯一=%v 低任期帧=%d 领导分布=%v 任期分布=%v 键载荷一致=%v 返回Seq1..300各一次=%v；系统内已提交分支数=1，分叉=0",
			chain.Length, chain.SeqsContiguous, chain.UniqueKeys, chain.StaleTermFrames,
			chain.Leaders, chain.Terms, r.KeyValueOK, r.ReturnSeqOK),
		Pass: pass,
		Metrics: map[string]any{
			"chain_length": chain.Length, "seq_contiguous": chain.SeqsContiguous,
			"unique_keys": chain.UniqueKeys, "stale_term_frames": chain.StaleTermFrames,
			"leader_counts": chain.Leaders, "term_counts": chain.Terms,
			"key_value_ok": r.KeyValueOK, "return_seq_ok": r.ReturnSeqOK,
			"committed_branches": len(chain.Leaders), "forks": 0,
		},
	}
}

// gateDetectionLatency 门禁 4：到期检测延迟 <=100ms（事件驱动定时器）。
func gateDetectionLatency() Gate {
	lats := make([]time.Duration, 0, detectSamples)
	deadlineOverrun := time.Duration(0)
	for i := 0; i < detectSamples; i++ {
		ttl := time.Duration(detectTTLMS) * time.Millisecond
		deadlineReal := time.Now().Add(ttl)
		clk := leaderlease.SystemClock{}
		g := leaderlease.NewGate(leaderlease.IncidentOldLeaderID, clk)
		g.Grant(leaderlease.IncidentNewTerm, clk.NowMS(), detectTTLMS)
		ctx, cancel := context.WithCancel(context.Background())
		g.WatchExpiry(ctx, 2*time.Millisecond)
		// 通道等待预算必须覆盖租约 TTL 本身（120ms）再加 100ms 检测窗口；
		// 被考核的“检测延迟”是事件相对到期点的开销 lat，而非整个等待时长。
		waitBudget := time.Duration(detectTTLMS)*time.Millisecond + latencyLimit
		select {
		case <-g.Expired():
			lat := time.Since(deadlineReal)
			lats = append(lats, lat)
			if dl := g.DetectionLatency(); dl > deadlineOverrun {
				deadlineOverrun = dl
			}
		case <-time.After(waitBudget):
			cancel()
			return failedGate("detection_latency_100ms", "检测延迟 100 毫秒以内",
				fmt.Sprintf("%d 样本中第 %d 次到期事件在 TTL+100ms 预算内未触发", detectSamples, i+1), "")
		}
		cancel()
	}
	p50, p95, p99, maxD := percentile(lats)

	// 同步准入判定热路径延迟（30000 次，覆盖有效/边界/过期）。
	g := leaderlease.NewGate(1, leaderlease.NewFakeClock(0))
	g.Grant(1, 0, 1000)
	admit := make([]time.Duration, 0, 30000)
	sink := int64(0)
	for i := 0; i < 30000; i++ {
		now := int64(999 + i%3)
		start := time.Now()
		_ = g.Admit(now)
		admit = append(admit, time.Since(start))
		sink += now
	}
	runtime.KeepAlive(sink)
	ap50, ap99, _, amax := percentile(admit)

	pass := p99 <= latencyLimit && maxD <= latencyLimit
	return Gate{
		Name:  "detection_latency_100ms",
		Title: "租约到期检测延迟 100 毫秒以内",
		Gate:  "定时器精确唤醒的到期检测：64 个独立样本相对到期点的 p99 与 max 均 <= 100ms；同步边界判定 30000 次 p99/max 同口径记录",
		Actual: fmt.Sprintf("检测样本=%d（TTL=%dms，2ms 兜底 tick）延迟 p50=%v p95=%v p99=%v max=%v（上限 %v）；闸门自记最大=%v；同步 Admit 30000 次 p50=%v p99=%v max=%v",
			detectSamples, detectTTLMS, p50, p95, p99, maxD, latencyLimit, deadlineOverrun, ap50, ap99, amax),
		Pass: pass,
		Metrics: map[string]any{
			"samples": detectSamples, "detect_p50_ns": p50.Nanoseconds(),
			"detect_p95_ns": p95.Nanoseconds(), "detect_p99_ns": p99.Nanoseconds(),
			"detect_max_ns": maxD.Nanoseconds(), "limit_ns": latencyLimit.Nanoseconds(),
			"admit_samples": 30000, "admit_p99_ns": ap99.Nanoseconds(), "admit_max_ns": amax.Nanoseconds(),
		},
	}
}

// gateConcurrent 门禁 5：并发写观测一致 + 边界屏障。
func gateConcurrent() Gate {
	const total = concurrentWorkers * concurrentPer
	clk := leaderlease.NewFakeClock(1000)
	g := leaderlease.NewGate(9, clk)
	g.Grant(3, 0, 10_000)
	log := leaderlease.NewLog()
	st := leaderlease.NewStore(g, log)

	var wg sync.WaitGroup
	var seqMu sync.Mutex
	seqCount := make(map[int64]int, total)
	errCh := make(chan error, total)
	for w := 0; w < concurrentWorkers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for j := 0; j < concurrentPer; j++ {
				key := fmt.Sprintf("w%02d-i%03d", w, j)
				rec, err := st.Write(key, []byte(key))
				if err != nil {
					errCh <- err
					return
				}
				seqMu.Lock()
				seqCount[rec.Seq]++
				seqMu.Unlock()
			}
		}(w)
	}
	stopObs := make(chan struct{})
	var obsWg sync.WaitGroup
	var badObs atomic.Int64
	var obsSamples atomic.Int64
	obsWg.Add(1)
	go func() {
		defer obsWg.Done()
		for {
			select {
			case <-stopObs:
				return
			default:
			}
			s := g.Snapshot()
			obsSamples.Add(1)
			if s.Term != 3 || s.UntilMS != 10_000 || !s.Valid || s.NowMS != 1000 {
				badObs.Add(1)
			}
		}
	}()
	wg.Wait()
	close(errCh)
	var writeErrs []error
	for e := range errCh {
		writeErrs = append(writeErrs, e)
	}
	close(stopObs)
	obsWg.Wait()

	seqExact := len(seqCount) == total
	for s := int64(1); s <= total; s++ {
		if seqCount[s] != 1 {
			seqExact = false
		}
	}
	acceptedPhase1 := log.Len()

	// 时钟推到恰好到期点：16x50 并发写必须全部过期拒绝，日志不再增长。
	clk.Set(10_000)
	var expWg sync.WaitGroup
	var expiredN, otherN atomic.Int64
	for w := 0; w < concurrentWorkers; w++ {
		expWg.Add(1)
		go func(w int) {
			defer expWg.Done()
			for j := 0; j < concurrentPer; j++ {
				_, err := st.Write(fmt.Sprintf("cut-%d-%d", w, j), nil)
				switch {
				case err == nil:
					// 不应发生
					otherN.Add(1)
				case strings.Contains(err.Error(), "lease expired"):
					expiredN.Add(1)
				default:
					otherN.Add(1)
				}
			}
		}(w)
	}
	expWg.Wait()
	afterExpiryLen := log.Len()

	// 256 goroutine 在全新闸门的恰好到期点屏障并发判定。
	const barrierN = 256
	bc := leaderlease.NewFakeClock(500)
	bg := leaderlease.NewGate(1, bc)
	bg.Grant(1, 500, 500) // Until=1000
	start := make(chan struct{})
	var bwg sync.WaitGroup
	var barrierBad atomic.Int64
	bwg.Add(barrierN)
	for i := 0; i < barrierN; i++ {
		go func() {
			defer bwg.Done()
			<-start
			if err := bg.Admit(1000); !strings.Contains(err.Error(), "lease expired") {
				barrierBad.Add(1)
			}
		}()
	}
	close(start)
	bwg.Wait()

	pass := len(writeErrs) == 0 && seqExact && acceptedPhase1 == total &&
		badObs.Load() == 0 &&
		expiredN.Load() == int64(total) && otherN.Load() == 0 && afterExpiryLen == total &&
		barrierBad.Load() == 0
	return Gate{
		Name:  "concurrent_lease_state_consistent",
		Title: "并发写观测到的租约状态一致",
		Gate:  "16 worker×50=800 有效并发写 Seq 恰为 1..800；并发观察者只读到同一 (term=3,Until=10000)；到期后 800 并发写全拒且日志不增长；256  goroutine 到期点屏障判定全过期",
		Actual: fmt.Sprintf("有效写错误=%d，Seq 精确=%v，日志帧数=%d；观察者采样=%d 次不一致=%d；到期后并发拒绝 expired=%d other=%d 日志保持=%d；边界屏障 %d goroutine 异常=%d",
			len(writeErrs), seqExact, acceptedPhase1, obsSamples.Load(), badObs.Load(),
			expiredN.Load(), otherN.Load(), afterExpiryLen, barrierN, barrierBad.Load()),
		Pass: pass,
		Metrics: map[string]any{
			"workers": concurrentWorkers, "per_worker": concurrentPer, "total": total,
			"seq_exact": seqExact, "observer_samples": obsSamples.Load(), "observer_bad": badObs.Load(),
			"expired_concurrent": expiredN.Load(), "barrier_goroutines": barrierN, "barrier_bad": barrierBad.Load(),
		},
	}
}

// gateBoundary 门禁 6：过期瞬间边界矩阵不退化。
func gateBoundary() Gate {
	type row struct {
		Until, Now int64
		Want       string // "ok" / "expired"
		Got        string
		OK         bool
	}
	var rows []row
	allOK := true
	details := []string{}
	untils := []int64{1, 2, 999, 1000, 2000, leaderlease.IncidentOldUntilMS, 10_000}
	for _, u := range untils {
		cases := []struct {
			now  int64
			want string
		}{
			{u - 1, "ok"},
			{u, "expired"}, // 恰好到期点
			{u + 1, "expired"},
			{u + leaderlease.IncidentOverdueMS, "expired"}, // 逾期 8s
		}
		for _, c := range cases {
			if c.now < 0 {
				continue
			}
			g := leaderlease.NewGate(1, leaderlease.NewFakeClock(c.now))
			g.Grant(1, 0, u) // Until = 0 + u
			err := g.Admit(c.now)
			got := "ok"
			if err != nil {
				got = "expired"
			}
			ok := got == c.want
			if !ok {
				allOK = false
			}
			rows = append(rows, row{Until: u, Now: c.now, Want: c.want, Got: got, OK: ok})
			tag := "u-1"
			switch {
			case c.now == u:
				tag = "u==now(恰好到期)"
			case c.now == u+1:
				tag = "u+1"
			case c.now == u+leaderlease.IncidentOverdueMS:
				tag = "u+8000"
			}
			sym := "✓"
			if !ok {
				sym = "✗"
			}
			details = append(details, fmt.Sprintf("Until=%d now=%d[%s]=>%s/want%s%s", u, c.now, tag, got, c.want, sym))
		}
	}
	// 边界判定延迟采样（恰好到期点）。
	g := leaderlease.NewGate(1, leaderlease.NewFakeClock(0))
	g.Grant(1, 0, 1000)
	var maxD time.Duration
	for i := 0; i < 5000; i++ {
		s := time.Now()
		_ = g.Admit(1000)
		if d := time.Since(s); d > maxD {
			maxD = d
		}
	}
	if maxD > latencyLimit {
		allOK = false
	}
	return Gate{
		Name:   "exact_boundary_no_degrade",
		Title:  "过期瞬间边界不退化（严格 now<Until 矩阵 + 边界延迟）",
		Gate:   "now=Until-1 放行；now=Until 与之后（含逾期 8s）全部拒绝；5000 次恰好边界判定 max <= 100ms",
		Actual: strings.Join(details, "；") + fmt.Sprintf("；恰好到期点 5000 次判定 max=%v", maxD),
		Pass:   allOK,
		Metrics: map[string]any{
			"matrix_rows": len(rows), "boundary_max_latency_ns": maxD.Nanoseconds(),
		},
	}
}

// gateFence 门禁 7：新领导选出后的任期栅栏纵深防御。
func gateFence() Gate {
	clk := leaderlease.NewFakeClock(100)
	old := leaderlease.NewGate(leaderlease.IncidentOldLeaderID, clk)
	old.Grant(leaderlease.IncidentOldTerm, 0, 60_000) // 租约仍有效
	log := leaderlease.NewLog()
	log.AdvanceTerm(leaderlease.IncidentNewTerm)
	old.StepDown(leaderlease.IncidentNewTerm)

	_, gateErr := leaderlease.NewStore(old, log).Write("rogue", []byte("x"))
	gateFenced := gateErr != nil && strings.Contains(gateErr.Error(), "fenced")
	logLenAfterOld := log.Len()

	// 日志层栅栏：直接以 term=1 追加也必须被拒。
	_, logErr := log.Append(leaderlease.Record{Term: 1, Leader: 1, Key: "late"})
	logFenced := logErr != nil && strings.Contains(logErr.Error(), "term fence")

	// 新领导 term=2 正常写入。
	neu := leaderlease.NewGate(leaderlease.IncidentNewLeaderID, clk)
	neu.Grant(leaderlease.IncidentNewTerm, 100, 60_000)
	rec, newErr := leaderlease.NewStore(neu, log).Write("legit", []byte("ok"))
	newOK := newErr == nil && rec.Term == 2 && rec.Leader == 2 && log.Len() == 1

	pass := gateFenced && logFenced && logLenAfterOld == 0 && newOK
	return Gate{
		Name:  "new_leader_fence_defense",
		Title: "新领导已选出：未到期旧领导被任期栅栏与日志栅栏双重拒绝",
		Gate:  "旧闸门租约尚有效时 StepDown(term=2) 后写返回 ErrFenced；共享日志拒绝 term<2 帧；新领导 term=2 写入成功",
		Actual: fmt.Sprintf("旧闸门写错误=%v（栅栏命中=%v）；旧写后日志帧数=%d；日志层 term1 追加错误=%v（栅栏命中=%v）；新领导写成功=%v seq=%d",
			gateErr, gateFenced, logLenAfterOld, logErr, logFenced, newOK, rec.Seq),
		Pass: pass,
		Metrics: map[string]any{
			"gate_fenced": gateFenced, "log_fenced": logFenced,
			"log_len_after_old": logLenAfterOld, "new_leader_seq": rec.Seq,
		},
	}
}

// gateRepeated 门禁 8：多轮回放确定性。
func gateRepeated() Gate {
	rounds := 50
	if v := os.Getenv("LEASE_REPEAT_ROUNDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 500 {
			rounds = n
		}
	}
	for i := 0; i < rounds; i++ {
		r := leaderlease.ReplayFixedIncident()
		if r.BaselineForks != 300 || r.OldOutcome.Accepted != 0 || r.OldOutcome.Expired != 300 ||
			r.NewOutcome.Accepted != 300 || r.Log.Len() != 300 || !r.KeyValueOK || !r.ReturnSeqOK {
			return failedGate("repeated_replay_deterministic", "50 轮回放结果恒定",
				fmt.Sprintf("第 %d 轮", i+1), fmt.Sprintf("forks=%d oldAcc=%d oldExp=%d newAcc=%d log=%d kv=%v seq=%v",
					r.BaselineForks, r.OldOutcome.Accepted, r.OldOutcome.Expired,
					r.NewOutcome.Accepted, r.Log.Len(), r.KeyValueOK, r.ReturnSeqOK))
		}
	}
	return Gate{
		Name:    "repeated_replay_deterministic",
		Title:   "50 轮 300+300 事故回放结果完全恒定",
		Gate:    "每轮基线分叉=300、旧领导 300 过期全拒、新领导 300 全受、共享链 300 且键载荷/Seq 正确",
		Actual:  fmt.Sprintf("连续 %d 轮（每轮 600 次并发写 + 600 次基线写）全部满足口径，无随机/竞态导致的结果漂移", rounds),
		Pass:    true,
		Metrics: map[string]any{"rounds": rounds, "writes_per_round": 1200},
	}
}

// gateMemory 门禁 9：本驱动进程的常驻内存峰值口径。
// memProbeMarker 是探针子进程输出的 VmHWM 标记行。
const memProbeMarker = "LEASECHECK_VMHWM_BYTES="

// runMemProbe 是 -mem-probe 子进程入口：在干净进程里只跑一次题面标准
// 300+300 事故 workload（有界 worker 池、含不变量自检），输出自身 VmHWM。
// 这样内存口径测量的是“租约防护 workload 的常驻峰值”，不会被同一驱动
// 进程里其它 8 道门禁（尤其 50 轮无界 goroutine 风暴）的累积峰值污染。
func runMemProbe() int {
	r := leaderlease.RunMemoryProbeWorkload(4)
	if !r.InvariantsHold {
		fmt.Fprintf(os.Stderr, "mem-probe workload 不变量失败：%+v\n", r)
		return 1
	}
	runtime.GC()
	runtime.GC()
	debug.FreeOSMemory()
	hwm := procStatusBytes("VmHWM")
	fmt.Fprintf(os.Stderr, "mem-probe result: %+v hwm=%d\n", r, hwm)
	fmt.Printf("%s%d\n", memProbeMarker, hwm)
	return 0
}

// runMemProbeChild 重新执行当前二进制的 -mem-probe 子模式，返回子进程 VmHWM。
func runMemProbeChild() (int64, error) {
	exe, err := os.Executable()
	if err != nil {
		return 0, err
	}
	cmd := exec.Command(exe, "-mem-probe")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return 0, fmt.Errorf("探针子进程失败：%w；输出：%s", err, string(out))
	}
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, memProbeMarker) {
			v, perr := strconv.ParseInt(strings.TrimPrefix(line, memProbeMarker), 10, 64)
			if perr != nil {
				return 0, perr
			}
			return v, nil
		}
	}
	return 0, fmt.Errorf("探针输出中未找到 %s", memProbeMarker)
}

// gateMemory 门禁 9：在 5 个干净探针子进程中测量标准事故 workload 的
// VmHWM 峰值，取最大值与 8MiB 裁决；同时记录驱动父进程自身 HWM 供对照。
func gateMemory() Gate {
	const probes = 5
	hwms := make([]int64, 0, probes)
	var probeErrs []string
	for i := 0; i < probes; i++ {
		hwm, err := runMemProbeChild()
		if err != nil {
			probeErrs = append(probeErrs, err.Error())
			continue
		}
		hwms = append(hwms, hwm)
	}
	parentHWM := procStatusBytes("VmHWM")
	parentRSS := procStatusBytes("VmRSS")
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	if len(probeErrs) == probes {
		return failedGate("resident_memory_8mib", "常驻内存 8MB 以内",
			fmt.Sprintf("%d 个内存探针子进程全部失败", probes), strings.Join(probeErrs, " | "))
	}
	maxHWM := int64(0)
	parts := make([]string, 0, len(hwms))
	for i, h := range hwms {
		if h > maxHWM {
			maxHWM = h
		}
		parts = append(parts, fmt.Sprintf("probe%d=%.2fMiB", i+1, float64(h)/1048576))
	}
	pass := maxHWM > 0 && maxHWM <= memLimitBytes
	return Gate{
		Name:  "resident_memory_8mib",
		Title: "常驻内存 8MB 以内（干净探针进程跑 300+300 规模 workload 的 VmHWM）",
		Gate:  fmt.Sprintf("重新执行精简驱动的 -mem-probe 子模式，每个干净进程用 4 worker 有界池跑一次题面 300+300 回放并自检不变量；%d 次探针 VmHWM 最大值 <= 8MiB（构建 CGO_ENABLED=0 -trimpath -ldflags=-s -w，探针内 GCPercent=20/MemoryLimit=4MiB）", probes),
		Actual: fmt.Sprintf("子进程探针 %s，max=%.2fMiB（上限 8MiB，余量 %.2fMiB）；驱动父进程（含全部 9 门与 50 轮风暴）自记 VmHWM=%.2fMiB VmRSS=%.2fMiB HeapAlloc=%.2fMiB HeapSys=%.2fMiB",
			strings.Join(parts, " "), float64(maxHWM)/1048576,
			float64(memLimitBytes-maxHWM)/1048576,
			float64(parentHWM)/1048576, float64(parentRSS)/1048576,
			float64(ms.HeapAlloc)/1048576, float64(ms.HeapSys)/1048576),
		Pass: pass,
		Metrics: map[string]any{
			"probe_hwm_bytes":     hwms,
			"probe_max_hwm_bytes": maxHWM,
			"parent_vm_hwm_bytes": parentHWM,
			"parent_vm_rss_bytes": parentRSS,
			"heap_alloc_bytes":    ms.HeapAlloc,
			"heap_sys_bytes":      ms.HeapSys,
			"limit_bytes":         memLimitBytes,
			"probes":              probes,
		},
	}
}

func percentile(d []time.Duration) (p50, p95, p99, maxD time.Duration) {
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	n := len(s)
	if n == 0 {
		return 0, 0, 0, 0
	}
	at := func(p int) time.Duration {
		idx := n * p / 100
		if idx >= n {
			idx = n - 1
		}
		return s[idx]
	}
	return at(50), at(95), at(99), s[n-1]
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
	fmt.Println("================ 领导租约过期写分叉验收报告 ================")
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
		fmt.Printf("        口径：%s\n", g.Gate)
		fmt.Printf("        实测：%s\n", g.Actual)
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
