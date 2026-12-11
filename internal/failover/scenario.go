package failover

import (
	"fmt"
	"sort"
)

// Episode 是主节点的一段不可用区间，采用半开区间 [StartMs, EndMs)。
// StartMs == EndMs 表示“故障持续时间为 0”的边界故障：
// 任何离散探测/请求时刻都不会落在区间内，系统不应发生任何切换。
type Episode struct {
	Name    string `json:"name"`
	StartMs int64  `json:"startMs"`
	EndMs   int64  `json:"endMs"`
}

// Timeline 是一次事故的确定性时间线：探测周期、仿真结束时刻与
// 主节点故障区间。
type Timeline struct {
	Name            string    `json:"name"`
	ProbeIntervalMs int64     `json:"probeIntervalMs"`
	EndMs           int64     `json:"endMs"`
	Episodes        []Episode `json:"episodes"`
}

// PrimaryDownAt 判断逻辑时刻 atMs 主节点是否处于故障区间。
func (t Timeline) PrimaryDownAt(atMs int64) bool {
	for _, e := range t.Episodes {
		if e.StartMs <= atMs && atMs < e.EndMs {
			return true
		}
	}
	return false
}

// BuildIncidentTimeline 还原题面事故的完整时序（虚拟毫秒，确定性）：
//
//   - E0 主故障 [0,12000)：前 10000ms 正是旧实现 10 秒检测窗口，
//     1200 个请求以 120 QPS 均匀落在 [0,10000)；
//   - t=12000 主节点第一次恢复，旧逻辑立即切回（切回 #1）；
//   - 随后 4 个被真实故障打断的假恢复周期 D1..D4，每个故障段长
//     12000ms（超过旧阈值 10000，旧逻辑会再次慢切换），
//     其间的健康窗口只有 1500ms（短于新策略 2000ms 稳定窗口），
//     旧逻辑在每个恢复沿都立即切回，累计恰好 5 次切回；
//   - t=65500 起进入最终稳定恢复（持续到仿真结束 72000），
//     新策略在稳定满 2000ms 后执行唯一一次切回。
//
// 时间线用虚拟时钟驱动，整段仿真在 CPU 上毫秒级完成，
// 因此可以把“分钟级”的抖动序列完全确定地复现。
func BuildIncidentTimeline() Timeline {
	return Timeline{
		Name:            "node-failover-incident",
		ProbeIntervalMs: 100,
		EndMs:           72000,
		Episodes: []Episode{
			{Name: "main-outage", StartMs: 0, EndMs: 12000},
			{Name: "recovery-flap-1", StartMs: 13000, EndMs: 25000},
			{Name: "recovery-flap-2", StartMs: 26500, EndMs: 38500},
			{Name: "recovery-flap-3", StartMs: 40000, EndMs: 52000},
			{Name: "recovery-flap-4", StartMs: 53500, EndMs: 65500},
		},
	}
}

// BuildZeroDurationTimeline 构造故障持续时间为 0 的边界时间线：
// 唯一故障区间起点等于终点。
func BuildZeroDurationTimeline() Timeline {
	return Timeline{
		Name:            "zero-duration-fault-boundary",
		ProbeIntervalMs: 100,
		EndMs:           3000,
		Episodes: []Episode{
			{Name: "zero-length-blip", StartMs: 1000, EndMs: 1000},
		},
	}
}

// BuildIncidentRequests 生成题面的 1200 个请求（ID/Key 标识）。
// 请求的逻辑时刻由 RequestAt 按 120 QPS 的秒批口径给出，
// 所有时刻都严格落在 [0,10000) 检测窗口内。
func BuildIncidentRequests(n int, _ int64) []Request {
	if n <= 0 {
		return nil
	}
	reqs := make([]Request, n)
	for i := 0; i < n; i++ {
		reqs[i] = Request{ID: int64(i), Key: fmt.Sprintf("req-%d", i)}
	}
	return reqs
}

// RequestAt 返回第 i 个事故请求的逻辑时刻（与 BuildIncidentRequests
// 的秒批口径一致）：秒批内偏移 j*1000/120，最后一个请求在 9991ms。
func RequestAt(i int) int64 {
	const perSecond = IncidentRequestCount * 1000 / int(IncidentWindowMs) // 120
	sec := i / perSecond
	j := i % perSecond
	return int64(sec)*1000 + int64(j)*1000/int64(perSecond)
}

// TimelineTransport 是基于故障时间线的确定性节点执行器：
// 主节点在故障区间内返回包裹 ErrNodeUnavailable 的错误，
// 备份节点始终健康；区间外主节点也健康。
type TimelineTransport struct {
	Timeline Timeline
}

// NewTimelineTransport 构造时间线执行器。
func NewTimelineTransport(tl Timeline) *TimelineTransport { return &TimelineTransport{Timeline: tl} }

// Call 实现 NodeExecutor。
func (t *TimelineTransport) Call(node int, req Request, atMs int64) error {
	if node == PrimaryNodeID && t.Timeline.PrimaryDownAt(atMs) {
		return fmt.Errorf("%w: primary node %d down at virtual ms %d", ErrNodeUnavailable, node, atMs)
	}
	return nil
}

type simEventKind int

const (
	simProbe simEventKind = iota
	simRequest
)

type simEvent struct {
	at    int64
	kind  simEventKind
	ok    bool // probe 结果
	req   Request
	index int // request 序号
}

// probeEvents 生成时间线的周期探测事件（含 EndMs 时刻）。
func probeEvents(tl Timeline) []simEvent {
	interval := tl.ProbeIntervalMs
	if interval <= 0 {
		interval = 100
	}
	var evs []simEvent
	for at := int64(0); at <= tl.EndMs; at += interval {
		evs = append(evs, simEvent{at: at, kind: simProbe, ok: !tl.PrimaryDownAt(at)})
	}
	return evs
}

// mergeEvents 合并探测与请求事件并按逻辑时间稳定排序；
// 同一时刻探测排在请求之前（先更新健康视图再处理流量）。
func mergeEvents(probes []simEvent, reqs []Request, reqAt func(int) int64) []simEvent {
	evs := make([]simEvent, 0, len(probes)+len(reqs))
	evs = append(evs, probes...)
	for i, r := range reqs {
		at := int64(i)
		if reqAt != nil {
			at = reqAt(i)
		}
		evs = append(evs, simEvent{at: at, kind: simRequest, req: r, index: i})
	}
	sort.SliceStable(evs, func(a, b int) bool { return evs[a].at < evs[b].at })
	return evs
}

// WaveResult 是一轮请求负载的计数结果。
type WaveResult struct {
	Requests         int   `json:"requests"`
	ClientFailures   int64 `json:"clientFailures"`
	AttemptFailures  int64 `json:"attemptFailures"`
	RetriedSuccesses int64 `json:"retriedSuccesses"`
	ServedOK         int64 `json:"servedOk"`
}

func waveFromCounts(c Counts, requests int) WaveResult {
	return WaveResult{
		Requests:         requests,
		ClientFailures:   c.ClientFailures,
		AttemptFailures:  c.AttemptFailures,
		RetriedSuccesses: c.RetriedSuccesses,
		ServedOK:         c.RequestsServed,
	}
}

// IncidentResult 是一次完整事故回放的全部可判定证据。
type IncidentResult struct {
	Timeline Timeline `json:"timeline"`

	// Legacy 对照模型在同一时间线/负载上的表现（应复现事故坏指标）。
	LegacySwitchAtMs  int64        `json:"legacySwitchAtMs"`
	LegacyFailovers   int64        `json:"legacyFailovers"`
	LegacyFailbacks   int64        `json:"legacyFailbacks"`
	LegacyWave        WaveResult   `json:"legacyWave"`
	LegacyTransitions []Transition `json:"legacyTransitions,omitempty"`

	// FixedHealth 是新控制器只吃探测流的结果（隔离健康检测时序）。
	FixedHealth        Counts `json:"fixedHealth"`
	FixedSwitchDelayMs int64  `json:"fixedSwitchDelayMs"`

	// FixedWave 是新控制器在“探测 + 1200 请求”合并事件流上的结果。
	FixedWave        Counts     `json:"fixedWave"`
	FixedWaveSummary WaveResult `json:"fixedWaveSummary"`
}

// RunIncident 在同一份事故时间线上回放旧模型与修复后的控制器，
// 返回所有验收口径的计数与时间证据。它是测试、验收驱动与
// cmd/store failover 演示共用的唯一场景入口。
func RunIncident() IncidentResult {
	tl := BuildIncidentTimeline()
	transport := NewTimelineTransport(tl)
	probes := probeEvents(tl)
	reqs := BuildIncidentRequests(IncidentRequestCount, IncidentWindowMs)
	events := mergeEvents(probes, reqs, RequestAt)

	// 1) 旧模型：合并事件流（探测驱动切换/切回，请求走无重试旧路径）。
	legacy := NewLegacyRouter()
	var legacyFailures int64
	for _, ev := range events {
		switch ev.kind {
		case simProbe:
			legacy.ObserveProbe(ev.ok, ev.at)
		case simRequest:
			if err := legacy.Serve(ev.req, ev.at, transport.Call); err != nil {
				legacyFailures++
			}
		}
	}
	legacyWave := WaveResult{Requests: len(reqs), ClientFailures: legacyFailures}

	// 2) 新控制器：只跑探测流，单独度量健康检测到切换的确定性时延。
	health := NewController(DefaultPolicy(), transport.Call)
	for _, ev := range probes {
		health.ObserveProbe(ev.ok, ev.at)
	}
	hc := health.Counts()
	switchDelay := int64(-1)
	if hc.FailoverAtMs >= 0 {
		switchDelay = hc.FailoverAtMs - tl.Episodes[0].StartMs
	}

	// 3) 新控制器：完整合并事件流（探测 + 1200 请求，含透明重试）。
	fixed := NewController(DefaultPolicy(), transport.Call)
	for _, ev := range events {
		switch ev.kind {
		case simProbe:
			fixed.ObserveProbe(ev.ok, ev.at)
		case simRequest:
			_ = fixed.ServeAt(ev.req, ev.at) // 失败计数以控制器 Counts 为准
		}
	}
	fc := fixed.Counts()

	return IncidentResult{
		Timeline:           tl,
		LegacySwitchAtMs:   legacy.SwitchAtMs,
		LegacyFailovers:    legacy.Failovers,
		LegacyFailbacks:    legacy.Failbacks,
		LegacyWave:         legacyWave,
		FixedHealth:        hc,
		FixedSwitchDelayMs: switchDelay,
		FixedWave:          fc,
		FixedWaveSummary:   waveFromCounts(fc, len(reqs)),
	}
}

// BoundaryResult 是零时长故障边界的回放结果。
type BoundaryResult struct {
	Timeline              Timeline     `json:"timeline"`
	Requests              int          `json:"requests"`
	ClientFailures        int64        `json:"clientFailures"`
	Failovers             int64        `json:"failovers"`
	Failbacks             int64        `json:"failbacks"`
	Transitions           []Transition `json:"transitions"`
	SameTimestampNoSwitch bool         `json:"sameTimestampNoSwitch"`
}

// RunZeroDurationBoundary 覆盖题面点名的“故障持续时间为 0”边界：
// 零长度区间时间线 + 同一毫秒内失败/恢复的探测序列，
// 要求系统不切换、不失败、不残留异常状态。
func RunZeroDurationBoundary() BoundaryResult {
	tl := BuildZeroDurationTimeline()
	transport := NewTimelineTransport(tl)
	probes := probeEvents(tl)

	c := NewController(DefaultPolicy(), transport.Call)
	for _, ev := range probes {
		c.ObserveProbe(ev.ok, ev.at)
	}

	// 在零长度区间所在时刻附近打一批请求（含 t=1000），
	// 时间线执行器对零长度区间从不返回节点故障。
	const n = 60
	var failures int64
	for i := 0; i < n; i++ {
		at := int64(900 + i*20) // 900..2080，覆盖 1000 边界
		req := Request{ID: int64(i), Key: fmt.Sprintf("boundary-%d", i)}
		if err := c.ServeAt(req, at); err != nil {
			failures++
		}
	}

	// 同一逻辑时刻先报失败、立刻报恢复（持续时间 0 的观测边界）。
	edge := NewController(DefaultPolicy(), transport.Call)
	edge.ObserveProbe(false, 5000)
	edge.ObserveProbe(true, 5000)
	ec := edge.Counts()
	sameTSNoSwitch := ec.Failovers == 0 && ec.Failbacks == 0 &&
		ec.ActiveNode == PrimaryNodeID && ec.State == RoutePrimary

	cc := c.Counts()
	return BoundaryResult{
		Timeline:              tl,
		Requests:              n,
		ClientFailures:        failures,
		Failovers:             cc.Failovers,
		Failbacks:             cc.Failbacks,
		Transitions:           c.Transitions(),
		SameTimestampNoSwitch: sameTSNoSwitch,
	}
}
