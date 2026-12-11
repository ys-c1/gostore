package split

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// 验收题面锚点与硬门。
const (
	// AcceptanceLimit 是主验收场景使用的分片上限。
	AcceptanceLimit = 100
	// AcceptanceWindowKeys 是题面事故锚点：分裂窗口中被路由到旧分片的 300 个键。
	AcceptanceWindowKeys = 300
	// AcceptanceSplitBudget 是“分裂耗时 200 毫秒以内”的硬门（按每一次分裂的最大值卡）。
	AcceptanceSplitBudget = 200 * time.Millisecond
	// AcceptanceMemoryBudgetBytes 是“常驻内存 32MB 以内”的硬门。
	AcceptanceMemoryBudgetBytes int64 = 32 << 20
	// stormWriters / stormKeysPerWriter 构成 4000 键并发风暴。
	stormWriters       = 16
	stormKeysPerWriter = 250
	// windowLimit 让 300 键窗口内发生多次分裂，最大化路由切换与写入重叠。
	windowLimit = 16
	// probeKeys 是单次大分片分裂时延探针的键数。
	probeKeys = 5000
)

// ErrLegacyOldShardFrozen 是题面所述旧实现“分裂窗口内旧分片冻结、拒绝写入”的参考错误。
// 仅存在于 legacyIncidentStore 对照模型中，产品 Manager 不返回该错误。
var ErrLegacyOldShardFrozen = errors.New("split(legacy-reference): old shard frozen during split window")

// GateResult 是一条验收门禁的结果。
type GateResult struct {
	Name   string  `json:"name"`
	Pass   bool    `json:"pass"`
	Detail string  `json:"detail"`
	Value  float64 `json:"value,omitempty"`
	Limit  float64 `json:"limit,omitempty"`
}

// AcceptanceReport 是一次完整验收运行的结构化证据，go test 与 cmd/splitverify 共用同一份场景。
type AcceptanceReport struct {
	GeneratedAt time.Time    `json:"generatedAt"`
	Pass        bool         `json:"pass"`
	Gates       []GateResult `json:"gates"`

	// 边界：大小恰好等于上限。
	Limit                      int  `json:"limit"`
	BoundaryKeysBeforeLimit    int  `json:"boundaryKeysBeforeLimit"`
	BoundaryShardsAtLimit      int  `json:"boundaryShardsAtLimit"`
	BoundaryDecisionAtEquality bool `json:"boundaryDecisionAtEquality"`
	BoundaryDecisionBelow      bool `json:"boundaryDecisionBelow"`
	BoundaryVerifiedKeys       int  `json:"boundaryVerifiedKeys"`

	// 4000 键并发风暴。
	StormWriters               int    `json:"stormWriters"`
	StormKeysPerWriter         int    `json:"stormKeysPerWriter"`
	StormTotalKeys             int    `json:"stormTotalKeys"`
	StormWriteFailures         int64  `json:"stormWriteFailures"`
	StormFirstWriteError       string `json:"stormFirstWriteError,omitempty"`
	StormSamples               int64  `json:"stormSamples"`
	StormConsistencyViolations int64  `json:"stormConsistencyViolations"`
	StormVerifiedKeys          int    `json:"stormVerifiedKeys"`
	StormWallNs                int64  `json:"stormWallNs"`

	// 300 键分裂窗口。
	WindowLimit         int   `json:"windowLimit"`
	WindowKeys          int   `json:"windowKeys"`
	WindowWriteFailures int64 `json:"windowWriteFailures"`
	WindowSamples       int64 `json:"windowSamples"`
	WindowViolations    int64 `json:"windowConsistencyViolations"`
	WindowVerifiedKeys  int   `json:"windowVerifiedKeys"`

	// 分裂耗时。
	SplitCount   int           `json:"splitCount"`
	MaxSplitNs   time.Duration `json:"maxSplitNs"`
	MeanSplitNs  time.Duration `json:"meanSplitNs"`
	P99SplitNs   time.Duration `json:"p99SplitNs"`
	ProbeKeys    int           `json:"probeKeys"`
	ProbeSplitNs time.Duration `json:"probeSplitNs"`
	LatencyOK    bool          `json:"latencyOK"`

	// 路由分区一致性。
	ConsistencyOK  bool   `json:"consistencyOK"`
	ConsistencyErr string `json:"consistencyErr,omitempty"`

	// 旧缺陷对照（题面事故的参考模型，用于证明夹具能检出缺陷）。
	LegacyDecisionAtLimit  bool `json:"legacyDecisionAtLimit"`
	LegacyDecisionAtDouble bool `json:"legacyDecisionAtDouble"`
	LegacyWindowWrites     int  `json:"legacyWindowWrites"`
	LegacyFailures         int  `json:"legacyFailures"`
	LegacyCanaryOK         bool `json:"legacyCanaryOK"`

	// 内存（由 cmd/splitverify 读取 /proc 后填入；go test 不卡 RSS）。
	MemoryReadOK   bool  `json:"memoryReadOK"`
	MemoryRSSBytes int64 `json:"memoryRssBytes,omitempty"`
	MemoryHWMBytes int64 `json:"memoryHwmBytes,omitempty"`
}

// AddGate 追加一条门禁并重算总通过状态。
func (r *AcceptanceReport) AddGate(g GateResult) {
	r.Gates = append(r.Gates, g)
	r.Pass = true
	for _, x := range r.Gates {
		if !x.Pass {
			r.Pass = false
		}
	}
}

// ApplyMemoryGate 用真实 /proc 读数追加 32MiB 内存门；读不到时判失败。
func (r *AcceptanceReport) ApplyMemoryGate(rssBytes, hwmBytes int64, ok bool) {
	r.MemoryReadOK = ok
	r.MemoryRSSBytes = rssBytes
	r.MemoryHWMBytes = hwmBytes
	g := GateResult{Name: "常驻内存 ≤ 32 MiB（VmRSS 与峰值 VmHWM 同时约束）", Limit: 32}
	if !ok {
		g.Pass = false
		g.Detail = "无法读取 /proc/self/status，内存门按失败处理（不允许把读取失败当成 0 通过）"
		r.AddGate(g)
		return
	}
	rssMiB := float64(rssBytes) / (1 << 20)
	hwmMiB := float64(hwmBytes) / (1 << 20)
	r.Pass = rssBytes <= AcceptanceMemoryBudgetBytes && hwmBytes <= AcceptanceMemoryBudgetBytes
	g.Pass = r.Pass
	g.Value = rssMiB
	g.Detail = fmt.Sprintf("VmRSS=%.2f MiB, VmHWM=%.2f MiB（预算 32 MiB；RSS≤预算=%v, HWM≤预算=%v）",
		rssMiB, hwmMiB, rssBytes <= AcceptanceMemoryBudgetBytes, hwmBytes <= AcceptanceMemoryBudgetBytes)
	r.AddGate(g)
}

// RunAcceptance 执行题面的全部功能、一致性与耗时场景，返回结构化报告。
// 该函数只驱动产品代码 Manager；旧缺陷仅以 legacyIncidentStore 对照模型出现。
func RunAcceptance() (*AcceptanceReport, error) {
	rep := &AcceptanceReport{GeneratedAt: time.Now(), Limit: AcceptanceLimit}

	// ---------- 场景 1：边界 —— 恰好等于上限必须立即分裂，且不退化 ----------
	boundary, err := NewManager(Config{Limit: AcceptanceLimit})
	if err != nil {
		return nil, err
	}
	for i := 0; i < AcceptanceLimit-1; i++ {
		if _, err := boundary.Write(fmt.Sprintf("b-%05d", i)); err != nil {
			return nil, fmt.Errorf("boundary pre-limit write %d: %w", i, err)
		}
	}
	rep.BoundaryKeysBeforeLimit = boundary.TotalKeys()
	rep.BoundaryDecisionBelow = ShouldSplit(Shard{Keys: AcceptanceLimit - 1, Limit: AcceptanceLimit})
	rep.BoundaryDecisionAtEquality = ShouldSplit(Shard{Keys: AcceptanceLimit, Limit: AcceptanceLimit})

	// 第 Limit 个键（下标 Limit-1）使大小恰好等于上限。
	res, err := boundary.Write(fmt.Sprintf("b-%05d", AcceptanceLimit-1))
	if err != nil {
		return nil, fmt.Errorf("boundary at-limit write: %w", err)
	}
	rep.BoundaryShardsAtLimit = len(boundary.Snapshot())
	boundaryOK := res.Split &&
		rep.BoundaryShardsAtLimit == 2 &&
		!rep.BoundaryDecisionBelow &&
		rep.BoundaryDecisionAtEquality
	for i := 0; i < AcceptanceLimit; i++ {
		ok, err := boundary.Has(fmt.Sprintf("b-%05d", i))
		if err != nil || !ok {
			break
		}
		rep.BoundaryVerifiedKeys++
	}
	if err := boundary.Validate(); err != nil {
		boundaryOK = false
	}
	rep.AddGate(GateResult{
		Name:  "达到上限即分裂：Keys==Limit 边界触发且等号不退化",
		Pass:  boundaryOK && rep.BoundaryVerifiedKeys == AcceptanceLimit,
		Value: float64(rep.BoundaryShardsAtLimit),
		Limit: 2,
		Detail: fmt.Sprintf("写到 %d 键（=Limit-1）时片数=%d；第 %d 键触发 split=%v，分裂后片数=%d；纯判定 ShouldSplit(%d/%d)=%v（应 false）、ShouldSplit(%d/%d)=%v（应 true）；读回 %d/%d",
			rep.BoundaryKeysBeforeLimit, rep.BoundaryShardsAtLimit-1, AcceptanceLimit, res.Split, rep.BoundaryShardsAtLimit,
			AcceptanceLimit-1, AcceptanceLimit, rep.BoundaryDecisionBelow,
			AcceptanceLimit, AcceptanceLimit, rep.BoundaryDecisionAtEquality,
			rep.BoundaryVerifiedKeys, AcceptanceLimit),
	})

	// ---------- 场景 2：4000 键并发风暴 + 并发观测采样 ----------
	storm, err := NewManager(Config{Limit: AcceptanceLimit})
	if err != nil {
		return nil, err
	}
	rep.StormWriters = stormWriters
	rep.StormKeysPerWriter = stormKeysPerWriter
	rep.StormTotalKeys = stormWriters * stormKeysPerWriter

	stormStop := make(chan struct{})
	stormSampleDone := make(chan samplerResult, 1)
	go func() {
		s, v, first := runSampler(storm, 100*time.Microsecond, stormStop)
		stormSampleDone <- samplerResult{samples: s, violations: v, first: first}
	}()

	var stormErrs writeErrorBox
	var wg sync.WaitGroup
	stormStart := time.Now()
	for w := 0; w < stormWriters; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < stormKeysPerWriter; i++ {
				idx := w*stormKeysPerWriter + i
				_, werr := storm.Write(fmt.Sprintf("s-%06d", idx))
				stormErrs.record(werr)
			}
		}(w)
	}
	wg.Wait()
	rep.StormWallNs = time.Since(stormStart).Nanoseconds()
	close(stormStop)
	sr := <-stormSampleDone
	rep.StormSamples = sr.samples
	rep.StormConsistencyViolations = sr.violations
	rep.StormWriteFailures = stormErrs.count.Load()
	rep.StormFirstWriteError = stormErrs.first

	for idx := 0; idx < rep.StormTotalKeys; idx++ {
		ok, herr := storm.Has(fmt.Sprintf("s-%06d", idx))
		if herr == nil && ok {
			rep.StormVerifiedKeys++
		}
	}
	stormValidateErr := storm.Validate()
	stormConsistent := stormValidateErr == nil && sr.violations == 0 && storm.TotalKeys() == rep.StormTotalKeys
	rep.AddGate(GateResult{
		Name:  "并发写入写失败为 0（16 写者 × 250 = 4000 键）",
		Pass:  rep.StormWriteFailures == 0 && rep.StormVerifiedKeys == rep.StormTotalKeys,
		Value: float64(rep.StormWriteFailures),
		Detail: fmt.Sprintf("写失败=%d（首错=%q），逐键读回=%d/%d，风暴耗时=%.2fms",
			rep.StormWriteFailures, rep.StormFirstWriteError, rep.StormVerifiedKeys, rep.StormTotalKeys,
			float64(rep.StormWallNs)/1e6),
	})
	rep.AddGate(GateResult{
		Name:  "并发观测分片大小一致：采样分区完整且无片越限",
		Pass:  stormConsistent,
		Value: float64(sr.violations),
		Detail: fmt.Sprintf("采样 %d 次，一致性违规=%d，收尾 Validate=%v，TotalKeys=%d",
			sr.samples, sr.violations, stormValidateErr == nil, storm.TotalKeys()),
	})

	// ---------- 场景 3：题面锚点 —— 分裂窗口内 300 个键并发路由 ----------
	window, err := NewManager(Config{Limit: windowLimit})
	if err != nil {
		return nil, err
	}
	rep.WindowLimit = windowLimit
	rep.WindowKeys = AcceptanceWindowKeys

	winStop := make(chan struct{})
	winSampleDone := make(chan samplerResult, 1)
	go func() {
		s, v, first := runSampler(window, 50*time.Microsecond, winStop)
		winSampleDone <- samplerResult{samples: s, violations: v, first: first}
	}()

	barrier := make(chan struct{})
	var winErrs writeErrorBox
	var wg300 sync.WaitGroup
	for i := 0; i < AcceptanceWindowKeys; i++ {
		wg300.Add(1)
		go func(i int) {
			defer wg300.Done()
			<-barrier // 所有 goroutine 齐发，最大化与分裂的重叠
			_, werr := window.Write(fmt.Sprintf("w-%06d", i))
			winErrs.record(werr)
		}(i)
	}
	close(barrier)
	wg300.Wait()
	close(winStop)
	wr := <-winSampleDone
	rep.WindowSamples = wr.samples
	rep.WindowViolations = wr.violations
	rep.WindowWriteFailures = winErrs.count.Load()

	for i := 0; i < AcceptanceWindowKeys; i++ {
		ok, herr := window.Has(fmt.Sprintf("w-%06d", i))
		if herr == nil && ok {
			rep.WindowVerifiedKeys++
		}
	}
	winValidateErr := window.Validate()
	windowOK := rep.WindowWriteFailures == 0 &&
		rep.WindowVerifiedKeys == AcceptanceWindowKeys &&
		winValidateErr == nil && wr.violations == 0
	rep.AddGate(GateResult{
		Name:  "分裂窗口 300 键路由到分片：写失败为 0",
		Pass:  windowOK,
		Value: float64(rep.WindowWriteFailures),
		Detail: fmt.Sprintf("屏障并发 %d 键（Limit=%d，期间多次分裂）：写失败=%d，读回=%d/%d，采样=%d 违规=%d，Validate=%v",
			AcceptanceWindowKeys, windowLimit, rep.WindowWriteFailures, rep.WindowVerifiedKeys, AcceptanceWindowKeys,
			wr.samples, wr.violations, winValidateErr == nil),
	})

	// ---------- 场景 4：分裂耗时（全部自动分裂 + 5000 键手动探针，按每片最大值卡） ----------
	probe, err := NewManager(Config{Limit: 100000})
	if err != nil {
		return nil, err
	}
	rep.ProbeKeys = probeKeys
	for i := 0; i < probeKeys; i++ {
		if _, err := probe.Write(fmt.Sprintf("p-%06d", i)); err != nil {
			return nil, fmt.Errorf("probe write %d: %w", i, err)
		}
	}
	probeRec, err := probe.SplitShard(1)
	if err != nil {
		return nil, fmt.Errorf("probe split: %w", err)
	}
	rep.ProbeSplitNs = probeRec.Duration

	var durations []time.Duration
	allManagers := []*Manager{boundary, storm, window, probe}
	for _, m := range allManagers {
		met := m.Metrics()
		rep.SplitCount += met.Splits
		for _, rec := range met.Records {
			durations = append(durations, rec.Duration)
		}
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	if len(durations) > 0 {
		rep.MaxSplitNs = durations[len(durations)-1]
		var sum time.Duration
		for _, d := range durations {
			sum += d
		}
		rep.MeanSplitNs = sum / time.Duration(len(durations))
		idx := int(float64(len(durations)-1) * 0.99)
		rep.P99SplitNs = durations[idx]
	}
	rep.LatencyOK = rep.MaxSplitNs <= AcceptanceSplitBudget
	rep.AddGate(GateResult{
		Name:  "分裂耗时 ≤ 200ms（对每一次分裂取最大值，而非只看 p99）",
		Pass:  rep.LatencyOK,
		Value: float64(rep.MaxSplitNs) / float64(time.Millisecond),
		Limit: 200,
		Detail: fmt.Sprintf("分裂次数=%d，max=%.3fms，p99=%.3fms，mean=%.3fms；%d 键探针单次分裂=%.3fms；预算=200ms",
			rep.SplitCount,
			float64(rep.MaxSplitNs)/float64(time.Millisecond),
			float64(rep.P99SplitNs)/float64(time.Millisecond),
			float64(rep.MeanSplitNs)/float64(time.Millisecond),
			probeKeys, float64(rep.ProbeSplitNs)/float64(time.Millisecond)),
	})

	// ---------- 分区一致性总门 ----------
	var consistencyErrs []string
	for name, m := range map[string]*Manager{"boundary": boundary, "storm": storm, "window": window, "probe": probe} {
		if err := m.Validate(); err != nil {
			consistencyErrs = append(consistencyErrs, name+": "+err.Error())
		}
	}
	rep.ConsistencyOK = len(consistencyErrs) == 0 && stormConsistent && windowOK
	if len(consistencyErrs) > 0 {
		rep.ConsistencyErr = joinStrings(consistencyErrs, "; ")
	}
	rep.AddGate(GateResult{
		Name:   "路由分区不变量：区间首尾相接、表与分片一致、键总数守恒",
		Pass:   rep.ConsistencyOK,
		Detail: consistencyDetail(consistencyErrs, storm.TotalKeys(), window.TotalKeys(), boundary.TotalKeys(), probe.TotalKeys()),
	})

	// ---------- 场景 5：旧缺陷对照（题面事故参考模型，必须复现 300 失败） ----------
	leg := newLegacyIncidentStore(AcceptanceLimit)
	for i := 0; i < 2*AcceptanceLimit; i++ {
		leg.seed(fmt.Sprintf("l-%05d", i)) // 旧阈值下累积到 2*Limit 才分裂
	}
	rep.LegacyDecisionAtLimit = legacyShouldSplit(AcceptanceLimit, AcceptanceLimit)
	rep.LegacyDecisionAtDouble = legacyShouldSplit(2*AcceptanceLimit, AcceptanceLimit)
	if !leg.beginSplit() {
		return nil, errors.New("legacy canary: beginSplit at 2*Limit unexpectedly returned false")
	}
	var legErrs writeErrorBox
	var wgLegacy sync.WaitGroup
	for i := 0; i < AcceptanceWindowKeys; i++ {
		wgLegacy.Add(1)
		go func(i int) {
			defer wgLegacy.Done()
			legErrs.record(leg.Write(fmt.Sprintf("legacy-window-%06d", i)))
		}(i)
	}
	wgLegacy.Wait()
	leg.commitSplit()
	rep.LegacyWindowWrites = AcceptanceWindowKeys
	rep.LegacyFailures = int(legErrs.count.Load())
	rep.LegacyCanaryOK = !rep.LegacyDecisionAtLimit &&
		rep.LegacyDecisionAtDouble &&
		rep.LegacyFailures == AcceptanceWindowKeys
	rep.AddGate(GateResult{
		Name:  "旧缺陷对照可复现：2*Limit 滞后阈值 + 窗口内 300 键写旧片全失败",
		Pass:  rep.LegacyCanaryOK,
		Value: float64(rep.LegacyFailures),
		Limit: 300,
		Detail: fmt.Sprintf("旧判定 ShouldSplit(100,100)=%v（应为 false：等于上限不分），ShouldSplit(200,100)=%v（应为 true）；分裂窗口内 %d 次写入全部返回旧片冻结错误；该对照证明验收能检出题面缺陷，产品 Manager 同负载失败=0",
			rep.LegacyDecisionAtLimit, rep.LegacyDecisionAtDouble, rep.LegacyFailures),
	})

	rep.Pass = true
	for _, g := range rep.Gates {
		if !g.Pass {
			rep.Pass = false
		}
	}
	return rep, nil
}

// samplerResult 是采样 goroutine 的汇总。
type samplerResult struct {
	samples    int64
	violations int64
	first      string
}

// runSampler 在 stop 关闭前按 interval 反复观测管理器，返回采样数与一致性违规数。
func runSampler(m *Manager, interval time.Duration, stop <-chan struct{}) (int64, int64, string) {
	var samples, violations atomic.Int64
	var firstMu sync.Mutex
	firstViolation := ""
	check := func() {
		samples.Add(1)
		if err := checkObservation(m); err != nil {
			violations.Add(1)
			firstMu.Lock()
			if firstViolation == "" {
				firstViolation = err.Error()
			}
			firstMu.Unlock()
		}
	}
	check()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			check()
			return samples.Load(), violations.Load(), firstViolation
		case <-ticker.C:
			check()
		}
	}
}

// checkObservation 是单次并发观测的一致性检查：
// 分片按区间起点排序后必须首尾相接、覆盖全空间，且任何片大小不得越过其上限。
func checkObservation(m *Manager) error {
	infos := m.Snapshot()
	sort.Slice(infos, func(i, j int) bool { return infos[i].Start < infos[j].Start })
	if len(infos) == 0 {
		return errors.New("observation: no shards")
	}
	if infos[0].Start != "" {
		return fmt.Errorf("observation: leftmost range start=%q is not unbounded", infos[0].Start)
	}
	for i, info := range infos {
		if info.Keys > info.Limit {
			return fmt.Errorf("observation: shard %d size %d exceeds limit %d", info.ID, info.Keys, info.Limit)
		}
		if i > 0 && infos[i-1].End != info.Start {
			return fmt.Errorf("observation: partition broken at shard %d/%d", infos[i-1].ID, info.ID)
		}
	}
	if last := infos[len(infos)-1]; last.End != "" {
		return fmt.Errorf("observation: rightmost range end=%q is not unbounded", last.End)
	}
	return nil
}

// writeErrorBox 收集并发写入的错误计数与首个错误信息。
type writeErrorBox struct {
	count atomic.Int64
	mu    sync.Mutex
	first string
}

func (b *writeErrorBox) record(err error) {
	if err == nil {
		return
	}
	b.count.Add(1)
	b.mu.Lock()
	if b.first == "" {
		b.first = err.Error()
	}
	b.mu.Unlock()
}

func consistencyDetail(errs []string, stormKeys, windowKeys, boundaryKeys, probeKeys int) string {
	if len(errs) > 0 {
		return joinStrings(errs, "; ")
	}
	return fmt.Sprintf("四个管理器 Validate 全部通过；键总数守恒 boundary=%d storm=%d window=%d probe=%d",
		boundaryKeys, stormKeys, windowKeys, probeKeys)
}

func joinStrings(items []string, sep string) string {
	out := ""
	for i, s := range items {
		if i > 0 {
			out += sep
		}
		out += s
	}
	return out
}

// legacyShouldSplit 是题面所述旧阈值：键数达到上限的 2 倍（“超过上限 1 倍”）才分裂。
// 注意它在 Keys == Limit 时返回 false，正是“达到上限不分裂”的边界退化。
func legacyShouldSplit(keys, limit int) bool {
	if limit <= 0 {
		return false
	}
	return keys >= 2*limit
}

// legacyIncidentStore 是题面事故的参考对照模型，不是产品代码：
// 分裂被建模为一个有窗口的过程——beginSplit 后路由仍指向旧分片，
// 旧片处于冻结状态，窗口内的 Write 全部返回 ErrLegacyOldShardFrozen；
// commitSplit 后才完成切换。它用于在验收中确定性复现“300 个键写失败”锚点。
type legacyIncidentStore struct {
	limit     int
	keys      map[string]struct{}
	splitting bool
}

func newLegacyIncidentStore(limit int) *legacyIncidentStore {
	return &legacyIncidentStore{limit: limit, keys: make(map[string]struct{})}
}

func (l *legacyIncidentStore) seed(key string) { l.keys[key] = struct{}{} }

func (l *legacyIncidentStore) beginSplit() bool {
	if !legacyShouldSplit(len(l.keys), l.limit) {
		return false
	}
	l.splitting = true
	return true
}

func (l *legacyIncidentStore) Write(key string) error {
	if l.splitting {
		return fmt.Errorf("%w: key=%q routed to old shard", ErrLegacyOldShardFrozen, key)
	}
	l.keys[key] = struct{}{}
	return nil
}

func (l *legacyIncidentStore) commitSplit() { l.splitting = false }
