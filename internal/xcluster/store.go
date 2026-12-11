package xcluster

import "sync"

// Action 是一次同步决策对本地副本施加的动作。
type Action int

const (
	// ActionInserted 表示该键此前没有记录，直接写入。
	ActionInserted Action = iota
	// ActionAppliedNewer 表示 incoming 严格高于当前记录，覆盖旧值。
	ActionAppliedNewer
	// ActionRejectedStale 表示当前记录严格高于 incoming，迟到的旧记录被拒绝。
	ActionRejectedStale
	// ActionIdentical 表示两条记录同序（同 Clock 同 Origin），保留已提交记录。
	ActionIdentical
)

// String 返回动作的可读名称，用于报告与日志。
func (a Action) String() string {
	switch a {
	case ActionInserted:
		return "inserted"
	case ActionAppliedNewer:
		return "applied-newer"
	case ActionRejectedStale:
		return "rejected-stale"
	case ActionIdentical:
		return "identical"
	default:
		return "unknown"
	}
}

// Decision 是一次同步决策的完整结果，供验收与审计使用。
type Decision struct {
	Key             string
	Action          Action
	Incoming        Record
	Previous        *Record
	Winner          Record
	CommittedClock  int
	ClockRegression bool
}

// TraceEntry 是决策轨迹中的一条，按锁内线性化顺序追加。
type TraceEntry struct {
	Seq             int64
	Key             string
	IncomingClock   int
	IncomingOrigin  string
	Action          Action
	CommittedClock  int
	CommittedOrigin string
}

// Stats 是一个集群副本上的同步计数。
type Stats struct {
	Inserts       int64
	AppliedNewer  int64
	RejectedStale int64
	Identical     int64
	// WrongOverwrites 记录“低时钟覆盖高时钟”的缺陷事件。正确实现恒为 0；
	// 该字段只在防御性检测到提交时钟倒退时递增。
	WrongOverwrites int64
	// Rollbacks 记录提交时钟倒退的次数。正确实现恒为 0。
	Rollbacks int64
	Applies   int64
}

// Cluster 是一个集群本地的键值副本。所有读写与同步决策都在同一把
// RWMutex 下完成；Apply 保证每个键的已提交 Clock 单调不减，因此
// 并发同步不会出现后到的旧记录覆盖高时钟记录。
type Cluster struct {
	origin string

	mu      sync.RWMutex
	records map[string]Record
	trace   []TraceEntry
	seq     int64

	stats Stats
}

// NewCluster 创建一个属于 origin 集群的空副本。origin 必须是集群的
// 稳定唯一标识，等时钟决胜依赖它。
func NewCluster(origin string) *Cluster {
	return &Cluster{origin: origin, records: make(map[string]Record)}
}

// Origin 返回该副本所属集群标识。
func (c *Cluster) Origin() string { return c.origin }

// LocalWrite 提交一条本集群产生的写入记录。
func (c *Cluster) LocalWrite(key string, clock, value int) Decision {
	return c.Apply(Record{Key: key, Origin: c.origin, Clock: clock, Value: value})
}

// Get 读取一个键的当前记录。
func (c *Cluster) Get(key string) (Record, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	r, ok := c.records[key]
	return r, ok
}

// Snapshot 返回当前全部记录的副本，调用方可安全持有。
func (c *Cluster) Snapshot() map[string]Record {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]Record, len(c.records))
	for k, r := range c.records {
		out[k] = r
	}
	return out
}

// Len 返回当前键数量。
func (c *Cluster) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.records)
}

// Stats 返回计数快照。
func (c *Cluster) Stats() Stats {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.stats
}

// Trace 返回决策轨迹的副本。
func (c *Cluster) Trace() []TraceEntry {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]TraceEntry, len(c.trace))
	copy(out, c.trace)
	return out
}

// Apply 是跨集群同步的入口：对 incoming 与当前记录做时钟全序裁决，
// 只在 incoming 严格更新时提交覆盖；迟到的低时钟记录被拒绝。
// 整个比较与写回在同一把锁内完成，并发调用不会产生丢更新或时钟倒退。
func (c *Cluster) Apply(in Record) Decision {
	c.mu.Lock()
	defer c.mu.Unlock()

	prev, exists := c.records[in.Key]
	d := Decision{Key: in.Key, Incoming: in}
	beforeClock := 0
	if exists {
		p := prev
		d.Previous = &p
		beforeClock = prev.Clock
	}

	switch {
	case !exists:
		c.records[in.Key] = in
		c.stats.Inserts++
		d.Action = ActionInserted
		d.Winner = in
	case Compare(prev, in) < 0:
		// incoming 的秩严格高于当前记录（时钟更大，或等时钟但 Origin 更小）。
		c.records[in.Key] = in
		c.stats.AppliedNewer++
		d.Action = ActionAppliedNewer
		d.Winner = in
	case Compare(prev, in) > 0:
		// 当前记录秩更高：后到的旧记录不得覆盖。
		c.stats.RejectedStale++
		d.Action = ActionRejectedStale
		d.Winner = prev
	default:
		// 同 Clock 同 Origin：重复或同序重放，保留已提交值以避免抖动。
		c.stats.Identical++
		d.Action = ActionIdentical
		d.Winner = prev
	}

	committed := c.records[in.Key]
	d.CommittedClock = committed.Clock
	d.ClockRegression = exists && committed.Clock < beforeClock
	if d.ClockRegression {
		// 理论上不可达：裁决规则本身保证不会提交更低时钟。
		c.stats.Rollbacks++
		c.stats.WrongOverwrites++
	}

	c.stats.Applies++
	c.seq++
	c.trace = append(c.trace, TraceEntry{
		Seq:             c.seq,
		Key:             in.Key,
		IncomingClock:   in.Clock,
		IncomingOrigin:  in.Origin,
		Action:          d.Action,
		CommittedClock:  committed.Clock,
		CommittedOrigin: committed.Origin,
	})
	return d
}
