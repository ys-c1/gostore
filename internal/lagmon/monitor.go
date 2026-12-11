package lagmon

import "sync"

// EventType 是告警状态迁移类型。
type EventType uint8

const (
	// EventAlert 表示连续超阈值次数恰好达到阈值，进入告警态。
	EventAlert EventType = iota + 1
	// EventRecover 表示告警态下出现未超阈值采样，恢复正常。
	EventRecover
)

// Event 是一次告警/恢复迁移。At 为采样自带时间戳，LagMs 为触发采样。
type Event struct {
	Type  EventType
	At    int
	LagMs int
}

// Config 是 Monitor 的配置，全部字段可零值，New 会补齐默认值。
type Config struct {
	// LagLimitMs 滞后阈值（毫秒），采样 LagMs 严格大于它才算超阈值。
	LagLimitMs int
	// Threshold 连续超阈值次数阈值，达到即告警；默认 3。
	Threshold int
	// IntervalMs 采样间隔（毫秒），仅用于文档化与检测时延换算，判定不依赖它。
	IntervalMs int
	// Window 环形历史窗口大小，默认 128；会被夹到不小于 Threshold。
	Window int
}

// Stats 是单调累计计数，只增不减（清零请新建 Monitor）。
type Stats struct {
	Samples    int64 // 累计采样数
	Breaches   int64 // 累计超阈值采样数
	Alerts     int64 // 告警迁移次数
	Recoveries int64 // 恢复迁移次数
	Suppressed int64 // 被抑制的超阈值采样数（抖动/告警态下未触发新告警）
}

// Monitor 是单个复制跟随者的滞后监控状态机。
//
// 设计要点：
//   - 流式判定，Observe 一次 O(1)，不保留全量历史，常驻内存只与 Window 成正比；
//   - 边沿触发：连续超阈值次数“恰好”达到 Threshold 才产生一次 EventAlert，
//     之后无论再超多少次都不会重复告警，直到出现正常采样再恢复；
//   - 单次 2 秒抖动只贡献 1 次超阈值，Threshold=3 时自然不告警，
//     而真实持续故障在 3 个采样间隔内（默认 30 秒）必被发现；
//   - 一把互斥锁保护全部状态，并发复制产生的采样经同一入口串行化，
//     Snapshot 取到的永远是某一次完整 Observe 之后的一致视图。
type Monitor struct {
	mu sync.Mutex

	limit     int
	threshold int
	window    int

	ring  []Sample // 定长环形缓冲，构造时一次性分配，之后不再扩容
	head  int      // 下一个写入位置
	count int      // 已写入且未被覆盖的采样数，上限 window

	streak int  // 当前连续超阈值次数，进入告警态后冻结在 threshold
	alert  bool // 是否处于告警态
	stats  Stats
}

// New 创建监控器。LagLimitMs<=0 表示不设滞后门限（所有采样均视为正常）。
func New(c Config) *Monitor {
	threshold := c.Threshold
	if threshold <= 0 {
		threshold = 3
	}
	window := c.Window
	if window <= 0 {
		window = 128
	}
	if window < threshold {
		window = threshold
	}
	return &Monitor{
		limit:     c.LagLimitMs,
		threshold: threshold,
		window:    window,
		ring:      make([]Sample, window),
	}
}

// Observe 录入一次采样并推进状态机，返回状态迁移事件；无迁移时返回零值 Event。
//
// 该函数零堆分配、O(1)，可在复制确认热路径上直接调用。
func (m *Monitor) Observe(s Sample) (Event, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stats.Samples++
	m.ring[m.head] = s
	m.head = (m.head + 1) % m.window
	if m.count < m.window {
		m.count++
	}

	breached := m.limit > 0 && s.LagMs > m.limit
	if !breached {
		// 正常采样：连胜清零；若在告警态则产生一次恢复事件。
		m.streak = 0
		if m.alert {
			m.alert = false
			m.stats.Recoveries++
			return Event{Type: EventRecover, At: s.At, LagMs: s.LagMs}, true
		}
		return Event{}, false
	}

	m.stats.Breaches++
	if m.alert {
		// 告警态中的持续超阈值：抑制，绝不重复告警。
		m.stats.Suppressed++
		return Event{}, false
	}

	m.streak++
	if m.streak < m.threshold {
		// 未达阈值的超阈值：抖动样本，被抑制。
		m.stats.Suppressed++
		return Event{}, false
	}

	// 边界：连续次数恰好等于阈值，触发且只触发一次。
	m.alert = true
	m.stats.Alerts++
	return Event{Type: EventAlert, At: s.At, LagMs: s.LagMs}, true
}

// SnapshotInto 把最近至多 len(dst) 条采样按时间从旧到新拷入 dst，
// 返回实际拷贝条数。整个拷贝在锁内完成，并发 Observe 不会产生撕裂视图。
// 该函数零堆分配。
func (m *Monitor) SnapshotInto(dst []Sample) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	n := len(dst)
	if n > m.count {
		n = m.count
	}
	// 最旧的一条位于 head-count，环形回绕读取。
	start := (m.head - m.count + m.window) % m.window
	for i := 0; i < n; i++ {
		dst[i] = m.ring[(start+i)%m.window]
	}
	return n
}

// Snapshot 返回当前状态的一致视图。仅用于低频诊断；热路径请用 SnapshotInto。
func (m *Monitor) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return Snapshot{
		Alerting:  m.alert,
		Streak:    m.streak,
		Threshold: m.threshold,
		LimitMs:   m.limit,
		Count:     m.count,
		Window:    m.window,
		Stats:     m.stats,
	}
}

// Snapshot 是监控器某一时刻的一致状态。
type Snapshot struct {
	Alerting  bool
	Streak    int // 当前连续超阈值次数；告警态下冻结为 Threshold
	Threshold int
	LimitMs   int
	Count     int // 环形窗口内有效采样数
	Window    int
	Stats     Stats
}

// Alerting 返回是否处于告警态。
func (m *Monitor) Alerting() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.alert
}

// RetainedBytes 估算监控器常驻字节数：定长环形缓冲 + 固定状态字段。
// 与累计采样数无关，跑再多 Observe 也不增长。
func (m *Monitor) RetainedBytes() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cap(m.ring)*sampleSize + monitorFixed
}

const (
	sampleSize   = 16 // Sample{LagMs int, At int}，amd64/arm64 均为 16 字节
	monitorFixed = 56 // 固定标量字段的保守上界（不含互斥锁内部按平台差异的余量）
)
