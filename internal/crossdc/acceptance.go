package crossdc

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/health"
	"gostore/internal/lagmon"
)

// AcceptanceConfig 是验收 workload 的参数。默认值锚定题目事故规模与
// 验收阈值；测试可用 FastAcceptanceConfig 缩小演练轮次。
type AcceptanceConfig struct {
	// 稳态跨地域复制演练（虚拟时间）。
	SteadyMs         int64 // 演练时长（ms）
	SteadyRatePerSec int   // 主端写入速率（条/s）

	// 事故同构突发：8s、1500 条/s、共 12000 条。
	BurstEntries    int
	BurstMs         int64
	BurstRatePerSec int

	// 零丢失切换轮次。
	SwitchRounds    int
	WritesPerRound  int
	PartitionRounds int // 前若干轮在切换前注入链路中断

	// 并发滞后观测。
	Observers         int
	ObserverSamples   int
	ConcurrencyWrites int

	// 网络中断边界演练。
	PartitionAfterMs int64 // 先正常跑多久再断链
	PartitionMs      int64 // 断链持续多久
	PostRecoveryMs   int64 // 恢复后继续负载多久

	// 验收阈值。
	LagLimitMs       int64
	PendingLimit     int
	MemoryLimitBytes int64
	CheckMemory      bool

	RunBaseline bool
}

// DefaultAcceptanceConfig 返回完整验收参数（cmd/lagcheck 使用）。
func DefaultAcceptanceConfig() AcceptanceConfig {
	return AcceptanceConfig{
		SteadyMs:          15000,
		SteadyRatePerSec:  1000,
		BurstEntries:      IncidentBurstEntries,
		BurstMs:           IncidentBurstDuration,
		BurstRatePerSec:   IncidentBurstRatePerSec,
		SwitchRounds:      20,
		WritesPerRound:    1500,
		PartitionRounds:   5,
		Observers:         32,
		ObserverSamples:   200,
		ConcurrencyWrites: 2000,
		PartitionAfterMs:  4000,
		PartitionMs:       5000,
		PostRecoveryMs:    3000,
		LagLimitMs:        LagLimitMs,
		PendingLimit:      PendingLimit,
		MemoryLimitBytes:  16 << 20, // 验收：常驻内存 16MB 以内
		CheckMemory:       true,
		RunBaseline:       true,
	}
}

// FastAcceptanceConfig 返回 go test 使用的缩小参数；所有验收项与
// 代码路径与完整配置相同，只减少轮次/采样数，保证 `go test ./...`
// 在共享负载机器上也能快速、稳定地跑完。
func FastAcceptanceConfig() AcceptanceConfig {
	c := DefaultAcceptanceConfig()
	c.SteadyMs = 4000
	c.SwitchRounds = 6
	c.WritesPerRound = 600
	c.PartitionRounds = 2
	c.Observers = 16
	c.ObserverSamples = 64
	c.ConcurrencyWrites = 800
	c.PartitionAfterMs = 1000
	c.PartitionMs = 2000
	c.PostRecoveryMs = 1000
	c.CheckMemory = false
	return c
}

// Check 是单项验收结果。
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// SteadyMetrics 是稳态演练实测极值。
type SteadyMetrics struct {
	Writes       int   `json:"writes"`
	MaxLagMs     int64 `json:"maxLagMs"`
	MaxPending   int   `json:"maxPending"`
	MaxHeadAgeMs int64 `json:"maxHeadAgeMs"`
	MaxInFlight  int   `json:"maxInFlight"`
	BatchesSent  int64 `json:"batchesSent"`
}

// FailoverMetrics 是多轮切换的汇总。
type FailoverMetrics struct {
	Rounds                 int   `json:"rounds"`
	TotalWrites            int   `json:"totalWrites"`
	TotalLost              int   `json:"totalLost"`
	FailedPromotions       int   `json:"failedPromotions"`
	ChecksumMismatches     int   `json:"checksumMismatches"`
	GapRounds              int   `json:"gapRounds"`
	MaxDrainMs             int64 `json:"maxDrainMs"`
	PartitionRounds        int   `json:"partitionRounds"`
	RefusedDuringPartition int   `json:"refusedDuringPartition"`
	RecoveredPromoted      int   `json:"recoveredPromoted"`
}

// ConcurrencyMetrics 是并发观测一致性审计结果。
type ConcurrencyMetrics struct {
	Observers           int   `json:"observers"`
	SamplesPerObserver  int   `json:"samplesPerObserver"`
	CoherenceViolations int64 `json:"coherenceViolations"`
	SnapshotMismatches  int64 `json:"snapshotMismatches"`
	SettledEqual        bool  `json:"settledEqual"`
	FinalPending        int   `json:"finalPending"`
	FinalLagMs          int64 `json:"finalLagMs"`
}

// PartitionMetrics 是网络中断边界演练结果。
type PartitionMetrics struct {
	GateDetectMs              int64 `json:"gateDetectMs"`
	VerdictDetectMs           int64 `json:"verdictDetectMs"`
	RefusedSwitchDuringOutage bool  `json:"refusedSwitchDuringOutage"`
	RecoveryDrainMs           int64 `json:"recoveryDrainMs"`
	RecoveryPromoted          bool  `json:"recoveryPromoted"`
	RecoveryLost              int   `json:"recoveryLost"`
	RecoveredWrites           int   `json:"recoveredWrites"`
	PostMaxLagMs              int64 `json:"postRecoveryMaxLagMs"`
	PostMaxPending            int   `json:"postRecoveryMaxPending"`
	StaleSampleUnhealthy      bool  `json:"staleSampleUnhealthy"`
	IncidentStatUnhealthy     bool  `json:"incidentStatUnhealthy"`
}

// MemoryMetrics 是验收驱动进程的内存口径。
type MemoryMetrics struct {
	RSSBytes       int64 `json:"rssBytes"`
	HWMBytes       int64 `json:"hwmBytes"`
	HeapAllocBytes int64 `json:"heapAllocBytes"`
	LimitBytes     int64 `json:"limitBytes"`
	Checked        bool  `json:"checked"`
}

// Report 是一次完整验收的结构化报告。
type Report struct {
	Pass        bool             `json:"pass"`
	GeneratedAt string           `json:"generatedAt"`
	Config      AcceptanceConfig `json:"config"`
	Checks      []Check          `json:"checks"`

	Steady      SteadyMetrics      `json:"steady"`
	Failover    FailoverMetrics    `json:"failover"`
	Concurrency ConcurrencyMetrics `json:"concurrency"`
	Partition   PartitionMetrics   `json:"partition"`
	Memory      MemoryMetrics      `json:"memory"`
	Baseline    *BaselineResult    `json:"baseline,omitempty"`
}

// RunAcceptance 执行全部验收项并返回报告；任一项不满足时 Pass=false。
func RunAcceptance(cfg AcceptanceConfig) *Report {
	r := &Report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		Config:      cfg,
	}

	r.Steady = runSteady(cfg)
	if cfg.RunBaseline {
		b := RunBaselineIncident()
		r.Baseline = &b
	}
	r.Failover = runFailoverRounds(cfg)
	r.Concurrency = runConcurrencyDrill(cfg)
	r.Partition = runPartitionDrill(cfg)

	// 所有演练引擎都已离开作用域；强制回收后度量进程峰值口径。
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	r.Memory.HeapAllocBytes = int64(ms.HeapAlloc)
	r.Memory.RSSBytes, r.Memory.HWMBytes = ReadProcessRSS()
	r.Memory.LimitBytes = cfg.MemoryLimitBytes
	r.Memory.Checked = cfg.CheckMemory

	baselineOK := true
	if r.Baseline != nil {
		b := r.Baseline
		baselineOK = b.BurstEntries == IncidentBurstEntries &&
			b.CheckpointLagMs == IncidentLagMs && b.CheckpointPending == IncidentPending &&
			b.OldHealthyVerdict && b.OldLost == IncidentLost &&
			b.OldFeederQueue == IncidentPending && b.OldHeadAgeMs == IncidentLagMs &&
			b.FixedPromoted && b.FixedLost == 0 && b.FixedDrainWithin1s
	}

	lagOK := r.Steady.Writes > 0 && r.Steady.MaxLagMs <= cfg.LagLimitMs
	pendingOK := r.Steady.MaxPending <= cfg.PendingLimit
	zeroLossOK := r.Failover.Rounds == cfg.SwitchRounds &&
		r.Failover.TotalLost == 0 && r.Failover.FailedPromotions == 0 &&
		r.Failover.ChecksumMismatches == 0 && r.Failover.GapRounds == 0 &&
		(r.Baseline == nil || (r.Baseline.FixedPromoted && r.Baseline.FixedLost == 0))
	obsOK := r.Concurrency.CoherenceViolations == 0 &&
		r.Concurrency.SnapshotMismatches == 0 && r.Concurrency.SettledEqual
	boundaryOK := r.Partition.RefusedSwitchDuringOutage &&
		r.Partition.RecoveryPromoted && r.Partition.RecoveryLost == 0 &&
		r.Partition.PostMaxLagMs <= cfg.LagLimitMs &&
		r.Partition.PostMaxPending <= cfg.PendingLimit &&
		r.Partition.StaleSampleUnhealthy && r.Partition.IncidentStatUnhealthy &&
		r.Partition.GateDetectMs <= 100
	memOK := !cfg.CheckMemory || (r.Memory.HWMBytes > 0 && r.Memory.HWMBytes <= cfg.MemoryLimitBytes)

	r.Checks = []Check{
		{
			Name: "复制滞后控制在 1 秒以内",
			OK:   lagOK,
			Detail: fmt.Sprintf("稳态 %d 条写入全程最大滞后=%dms（上限 %dms），最大队首年龄=%dms，最大在途批次=%d",
				r.Steady.Writes, r.Steady.MaxLagMs, cfg.LagLimitMs, r.Steady.MaxHeadAgeMs, r.Steady.MaxInFlight),
		},
		{
			Name: "复制积压控制在 1000 条以内",
			OK:   pendingOK,
			Detail: fmt.Sprintf("全程最大积压=%d 条（上限 %d 条），累计发送批次=%d",
				r.Steady.MaxPending, cfg.PendingLimit, r.Steady.BatchesSent),
		},
		{
			Name: "切换零丢失",
			OK:   zeroLossOK,
			Detail: fmt.Sprintf("%d 轮切换共 %d 条写入，丢失=%d，失败提升=%d，校验和不一致=%d，序号空洞轮=%d，最大排水=%dms；事故同构 12000 条队列新引擎排水丢失=0、耗时=%dms",
				r.Failover.Rounds, r.Failover.TotalWrites, r.Failover.TotalLost,
				r.Failover.FailedPromotions, r.Failover.ChecksumMismatches, r.Failover.GapRounds,
				r.Failover.MaxDrainMs, func() int64 {
					if r.Baseline != nil {
						return r.Baseline.FixedDrainMs
					}
					return 0
				}()),
		},
		{
			Name: "常驻内存 16MB 以内",
			OK:   memOK,
			Detail: func() string {
				if !cfg.CheckMemory {
					return fmt.Sprintf("go test 进程不度量 RSS 阈值（HeapAlloc=%d 字节）；由 cmd/lagcheck 独立驱动按 VmHWM 度量", r.Memory.HeapAllocBytes)
				}
				return fmt.Sprintf("VmHWM 峰值 RSS=%.2fMiB，VmRSS=%.2fMiB，HeapAlloc=%.2fMiB（上限 16MiB）",
					float64(r.Memory.HWMBytes)/1048576, float64(r.Memory.RSSBytes)/1048576,
					float64(r.Memory.HeapAllocBytes)/1048576)
			}(),
		},
		{
			Name: "并发复制观测到的滞后一致",
			OK:   obsOK,
			Detail: fmt.Sprintf("%d 个并发观测者各采样 %d 次，快照内部不自洽=%d，结算后并发读数不一致=%d；结算读数 Pending=%d、Lag=%dms（要求 Applied==Commit 且 Pending==0）",
				r.Concurrency.Observers, r.Concurrency.SamplesPerObserver,
				r.Concurrency.CoherenceViolations, r.Concurrency.SnapshotMismatches,
				r.Concurrency.FinalPending, r.Concurrency.FinalLagMs),
		},
		{
			Name: "网络中断边界不退化",
			OK:   boundaryOK,
			Detail: fmt.Sprintf("断链后链路闸门 %dms 内判不健康、滞后裁决 %dms 越线；中断中切换被拒绝=%v；恢复后排水 %dms 提升成功、丢失=%d；恢复后最大滞后=%dms/积压=%d；陈旧采样判不健康=%v；事故读数判不健康=%v",
				r.Partition.GateDetectMs, r.Partition.VerdictDetectMs,
				r.Partition.RefusedSwitchDuringOutage, r.Partition.RecoveryDrainMs,
				r.Partition.RecoveryLost, r.Partition.PostMaxLagMs, r.Partition.PostMaxPending,
				r.Partition.StaleSampleUnhealthy, r.Partition.IncidentStatUnhealthy),
		},
		{
			Name: "修复前对照模型可复现事故（验收有效性对照）",
			OK:   baselineOK,
			Detail: func() string {
				if r.Baseline == nil {
					return "未运行对照"
				}
				b := r.Baseline
				return fmt.Sprintf("旧停等管道 %dms 突发后：应用=%d、积压=%d、队首年龄=%dms；旧健康闸门对 %dms/%d 条读数判健康=%v；旧无屏障切换丢失=%d；新引擎处理同一 %d 条：排水=%dms、提升=%v、丢失=%d、1s 内排完=%v",
					b.BurstDurationMs, b.OldFeederApplied, b.OldFeederQueue, b.OldHeadAgeMs,
					b.CheckpointLagMs, b.CheckpointPending, b.OldHealthyVerdict, b.OldLost,
					b.BurstEntries, b.FixedDrainMs, b.FixedPromoted, b.FixedLost, b.FixedDrainWithin1s)
			}(),
		},
	}

	r.Pass = true
	for _, c := range r.Checks {
		if !c.OK {
			r.Pass = false
		}
	}
	return r
}

// loadTicks 按 ratePerSec 的整数累加器在 [0, durationMs) 内生产并驱动引擎。
// 每个虚拟 ms 先生产该时刻到期的写入（提交时刻= t），再 Tick 一次。
func loadTicks(e *Engine, durationMs, ratePerSec int64) (produced int) {
	acc := 0
	for t := int64(0); t < durationMs; t++ {
		acc += int(ratePerSec)
		n := acc / 1000
		acc -= n * 1000
		for i := 0; i < n; i++ {
			seq := e.CommitSeq() + 1
			e.Produce(t, fmt.Sprintf("load-k-%06d", seq), fmt.Sprintf("load-v-%06d", seq))
			produced++
		}
		e.Tick(t)
	}
	return produced
}

func runSteady(cfg AcceptanceConfig) SteadyMetrics {
	e := NewEngine(DefaultConfig())
	writes := loadTicks(e, cfg.SteadyMs, int64(cfg.SteadyRatePerSec))
	e.DrainBarrier(5000)
	return SteadyMetrics{
		Writes:       writes,
		MaxLagMs:     e.MaxLagMs,
		MaxPending:   e.MaxPending,
		MaxHeadAgeMs: e.MaxHeadAgeMs,
		MaxInFlight:  e.MaxInFlight,
		BatchesSent:  e.BatchesSent,
	}
}

func runFailoverRounds(cfg AcceptanceConfig) FailoverMetrics {
	m := FailoverMetrics{Rounds: cfg.SwitchRounds, PartitionRounds: cfg.PartitionRounds}
	for round := 0; round < cfg.SwitchRounds; round++ {
		e := NewEngine(DefaultConfig())
		loadTicks(e, int64(cfg.WritesPerRound), 1000) // 每 ms 一条
		m.TotalWrites += cfg.WritesPerRound

		if round < cfg.PartitionRounds {
			e.SetPartition(true, int64(cfg.WritesPerRound))
			// 中断期间尝试切换：排水 1ms 不可能追平，必须被闸门拒绝。
			refused := e.PromoteZeroLoss(1)
			if !refused.Promoted && refused.Missing > 0 {
				m.RefusedDuringPartition++
			}
			e.SetPartition(false, int64(cfg.WritesPerRound))
		}

		out := e.PromoteZeroLoss(10000)
		if out.Promoted {
			m.RecoveredPromoted++
		} else {
			m.FailedPromotions++
		}
		if out.Missing != 0 {
			m.TotalLost += int(out.Missing)
		}
		if !out.ChecksumMatch {
			m.ChecksumMismatches++
		}
		if !out.Contiguous {
			m.GapRounds++
		}
		if out.DrainMs > m.MaxDrainMs {
			m.MaxDrainMs = out.DrainMs
		}
	}
	return m
}

// runConcurrencyDrill 用真实 goroutine 驱动一个引擎：一个驱动 goroutine
// 生产+复制+切换排水，Observers 个观测 goroutine 并发读取同一个
// lagmon.Gauge，审计每个快照的内部自洽性与版本单调性；结算后再用
// 屏障让所有观测者同时读一次，要求读数完全一致且已追平。
func runConcurrencyDrill(cfg AcceptanceConfig) ConcurrencyMetrics {
	m := ConcurrencyMetrics{Observers: cfg.Observers, SamplesPerObserver: cfg.ObserverSamples}
	e := NewEngine(DefaultConfig())

	var driverWg sync.WaitGroup
	driverWg.Add(1)
	go func() {
		defer driverWg.Done()
		loadTicks(e, int64(cfg.ConcurrencyWrites), 1000)
		e.PromoteZeroLoss(5000)
	}()

	var obsWg sync.WaitGroup
	var violations int64
	for o := 0; o < cfg.Observers; o++ {
		obsWg.Add(1)
		go func() {
			defer obsWg.Done()
			var lastVersion uint64
			for i := 0; i < cfg.ObserverSamples; i++ {
				r, ok := e.Gauge().Snapshot()
				if !ok {
					continue
				}
				if !r.Coherent() || r.Version < lastVersion {
					atomic.AddInt64(&violations, 1)
				}
				lastVersion = r.Version
				runtime.Gosched()
			}
		}()
	}
	obsWg.Wait()
	driverWg.Wait()
	m.CoherenceViolations = atomic.LoadInt64(&violations)

	// 结算后并发一致读：屏障同时释放。
	barrier := make(chan struct{})
	finals := make([]lagmon.Reading, cfg.Observers)
	var readWg sync.WaitGroup
	for i := 0; i < cfg.Observers; i++ {
		readWg.Add(1)
		go func(i int) {
			defer readWg.Done()
			<-barrier
			finals[i], _ = e.Gauge().Snapshot()
		}(i)
	}
	close(barrier)
	readWg.Wait()

	m.SettledEqual = true
	for i := 1; i < cfg.Observers; i++ {
		if finals[i] != finals[0] {
			m.SnapshotMismatches++
			m.SettledEqual = false
		}
	}
	m.FinalPending = finals[0].Pending
	m.FinalLagMs = finals[0].LagMs
	if finals[0].AppliedSeq != finals[0].CommitSeq || finals[0].Pending != 0 {
		m.SettledEqual = false
	}
	return m
}

func runPartitionDrill(cfg AcceptanceConfig) PartitionMetrics {
	m := PartitionMetrics{GateDetectMs: -1, VerdictDetectMs: -1}
	e := NewEngine(DefaultConfig())

	// 正常负载阶段。
	loadTicks(e, cfg.PartitionAfterMs, int64(cfg.SteadyRatePerSec))
	partStart := cfg.PartitionAfterMs
	partEnd := partStart + cfg.PartitionMs

	// 断链期间主端继续接收写入（1000/s），复制面停摆。
	e.SetPartition(true, partStart)
	acc := 0
	for t := partStart; t < partEnd; t++ {
		acc += cfg.SteadyRatePerSec
		n := acc / 1000
		acc -= n * 1000
		for i := 0; i < n; i++ {
			seq := e.CommitSeq() + 1
			e.Produce(t, fmt.Sprintf("part-k-%06d", seq), fmt.Sprintf("part-v-%06d", seq))
		}
		r := e.Tick(t)
		if m.GateDetectMs < 0 && e.Gate().Snapshot(t) == health.StateUnhealthy {
			m.GateDetectMs = t - partStart
		}
		if m.VerdictDetectMs < 0 {
			if v := e.Verdict(t); !v.OK() {
				m.VerdictDetectMs = t - partStart
			}
		}
		_ = r
	}

	// 中断边界上尝试切换：当前状态远未追平，必须拒绝带病提升。
	cur := e.PromoteCurrent()
	m.RefusedSwitchDuringOutage = !cur.Promoted && cur.Missing > 0

	// 恢复链路：排水屏障 + 零丢失闸门。
	e.SetPartition(false, partEnd)
	out := e.PromoteZeroLoss(10000)
	m.RecoveryDrainMs = out.DrainMs
	m.RecoveryPromoted = out.Promoted
	m.RecoveryLost = int(out.Missing)

	// 恢复后继续负载，统计恢复窗口内的滞后/积压极值。
	postEnd := partEnd + cfg.PostRecoveryMs
	acc = 0
	for t := partEnd; t < postEnd; t++ {
		acc += cfg.SteadyRatePerSec
		n := acc / 1000
		acc -= n * 1000
		for i := 0; i < n; i++ {
			seq := e.CommitSeq() + 1
			e.Produce(t, fmt.Sprintf("post-k-%06d", seq), fmt.Sprintf("post-v-%06d", seq))
		}
		r := e.Tick(t)
		if r.LagMs > m.PostMaxLagMs {
			m.PostMaxLagMs = r.LagMs
		}
		if r.Pending > m.PostMaxPending {
			m.PostMaxPending = r.Pending
		}
	}
	e.DrainBarrier(5000)
	m.RecoveredWrites = int(e.CommitSeq())

	// 陈旧采样分支：读数本身在阈值内，但样本年龄超限 -> 必须不健康。
	stale := EvaluateAcceptance(Stat{LagMs: 50, Pending: 10}, 20000, 18000)
	m.StaleSampleUnhealthy = !stale.OK() && stale.Stale
	// 事故读数用验收阈值裁决 -> 必须不健康。
	incident := EvaluateAcceptance(IncidentStat, IncidentLagMs, IncidentLagMs)
	m.IncidentStatUnhealthy = !incident.OK()
	return m
}
