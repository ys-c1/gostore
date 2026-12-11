package split

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// 产品路径上的哨兵错误。
var (
	// ErrInvalidLimit 表示分片上限配置非法（必须 >= 2，才能在达到上限时切成两个非空片）。
	ErrInvalidLimit = errors.New("split: shard limit must be >= 2")
	// ErrEmptyKey 表示写入了空键。
	ErrEmptyKey = errors.New("split: key must not be empty")
	// ErrShardNotFound 表示引用的分片不存在。
	ErrShardNotFound = errors.New("split: shard not found")
	// ErrSplitTooSmall 表示手动分裂的分片不足两个键，无法切出两个非空片。
	ErrSplitTooSmall = errors.New("split: shard must contain at least 2 keys to split")
)

// Config 是 Manager 的配置。
type Config struct {
	// Limit 是每个分片的键数上限。
	// 写入使某分片键数恰好达到 Limit 时，在同一次写入的临界区内立即分裂。
	// 自动分裂要求 Limit >= 2。
	Limit int
}

// WriteResult 描述一次写入最终落在哪个分片。
type WriteResult struct {
	// ShardID 是写入完成后键实际所在的分片 ID；
	// 若本次写入触发分裂，且键被划到新右片，这里返回新右片 ID。
	ShardID int
	// Added 为 false 表示键已存在（键集合语义下的重复写，幂等）。
	Added bool
	// Split 表示本次写入是否触发了一次分裂。
	Split bool
}

// ShardInfo 是单个分片在某一时刻的快照。
type ShardInfo struct {
	ID    int    `json:"id"`
	Start string `json:"rangeStart"`
	End   string `json:"rangeEnd"`
	Keys  int    `json:"keys"`
	Limit int    `json:"limit"`
}

// SplitRecord 记录一次分裂的形状、触发大小与耗时，是 200ms 分裂门的原始证据。
type SplitRecord struct {
	Seq          int           `json:"seq"`
	OldShardID   int           `json:"oldShardId"`
	LeftShardID  int           `json:"leftShardId"`
	RightShardID int           `json:"rightShardId"`
	SplitKey     string        `json:"splitKey"`
	KeysBefore   int           `json:"keysBefore"`
	LeftKeys     int           `json:"leftKeys"`
	RightKeys    int           `json:"rightKeys"`
	TriggerSize  int           `json:"triggerSize"`
	Duration     time.Duration `json:"durationNs"`
	StartedAt    time.Time     `json:"startedAt"`
}

// MetricsSnapshot 是 Manager 的指标快照。
type MetricsSnapshot struct {
	Writes      int64         `json:"writes"`
	WriteErrors int64         `json:"writeErrors"`
	Splits      int           `json:"splits"`
	MaxSplit    time.Duration `json:"maxSplitNs"`
	MeanSplit   time.Duration `json:"meanSplitNs"`
	Records     []SplitRecord `json:"records"`
}

// shard 是一个分片的可变状态；mu 保护 rng 收窄与 keys 替换。
type shard struct {
	mu    sync.RWMutex
	id    int
	rng   Range
	limit int
	keys  map[string]struct{}
}

// Manager 是带在线自动分裂能力的分片键集合 + 区间路由器。
//
// 针对题面事故（阈值拖到 2*Limit、分裂窗口内 300 个键仍路由到旧片而写失败），
// 本实现给出三条保证：
//
//  1. 达到上限即分裂：写入使片内键数 == Limit 时，在持有该片写锁的同一临界区
//     完成“插入 → 中位切分 → 发布不可变新路由表”，没有“先标记分裂、稍后切换”
//     的等待窗口，也不存在 2*Limit 的滞后阈值。
//  2. 分裂期间写失败为 0：路由表是不可变快照、整体原子替换；写入解析到旧片后
//     若在等锁期间该片已被分裂，会按最新路由重试到子片。任何时刻都没有
//     “路由指向已冻结/已移除旧片并拒绝写入”的状态。
//  3. 观测一致：每次 Snapshot 的分片大小都在分片锁内读取；分裂对外部是原子的，
//     并发采样看到的区间划分始终首尾相接、互不重叠，且片大小不会越过 Limit
//     （插入与分裂在同一临界区内完成，观察者看不到“已超限但未分裂”的中间态）。
type Manager struct {
	limit int

	// mu 保护 table 指针、shards 映射与 nextID。
	mu     sync.RWMutex
	table  *routeTable
	shards map[int]*shard
	nextID int

	metricsMu  sync.Mutex
	records    []SplitRecord
	maxSplit   time.Duration
	totalSplit time.Duration
	splitSeq   int

	writes      atomic.Int64
	writeErrors atomic.Int64
}

// NewManager 创建一个只有根分片（覆盖整个键空间）的管理器。
func NewManager(cfg Config) (*Manager, error) {
	if cfg.Limit < 2 {
		return nil, fmt.Errorf("%w: got %d", ErrInvalidLimit, cfg.Limit)
	}
	root := &shard{
		id:    1,
		rng:   Range{}, // 空区间 = (-inf, +inf)
		limit: cfg.Limit,
		keys:  make(map[string]struct{}),
	}
	return &Manager{
		limit:  cfg.Limit,
		table:  &routeTable{entries: []routeEntry{{shardID: root.id, rng: root.rng}}},
		shards: map[int]*shard{root.id: root},
		nextID: root.id,
	}, nil
}

// Limit 返回配置的分片上限。
func (m *Manager) Limit() int { return m.limit }

// Write 写入一个键（键集合语义；重复键幂等，Added=false 且不改变大小）。
// 键数达到上限时立即分裂；只要 key 非空且路由最终可达，就不会返回写失败。
func (m *Manager) Write(key string) (WriteResult, error) {
	if key == "" {
		m.writeErrors.Add(1)
		return WriteResult{}, ErrEmptyKey
	}
	m.writes.Add(1)

	// 每次重试都从当前不可变路由表重新解析，因此路由收敛很快；
	// 上限次数只是防御性兜底，耗尽时显式报错而不是静默丢写。
	const maxRouteRetries = 64
	for attempt := 0; attempt < maxRouteRetries; attempt++ {
		m.mu.RLock()
		rt := m.table
		id := rt.Lookup(key)
		sh := m.shards[id]
		m.mu.RUnlock()
		if sh == nil || id < 0 {
			m.writeErrors.Add(1)
			return WriteResult{}, fmt.Errorf("%w: key=%q", ErrShardNotFound, key)
		}

		sh.mu.Lock()
		// 拿到分片锁后重新核对当前路由：等待锁期间，本片可能已被另一个写入分裂，
		// 旧 ID 保留为左片、键可能已划归新右片。
		m.mu.RLock()
		currentID := m.table.Lookup(key)
		m.mu.RUnlock()
		if currentID != sh.id || !sh.rng.Contains(key) {
			sh.mu.Unlock()
			continue
		}

		_, existed := sh.keys[key]
		if !existed {
			sh.keys[key] = struct{}{}
		}
		res := WriteResult{ShardID: sh.id, Added: !existed}

		var rec *SplitRecord
		if len(sh.keys) >= sh.limit {
			// limit >= 2 由构造保证，而触发时 len==limit>=2，splitLocked 必成功。
			rec = m.splitLocked(sh)
			res.Split = rec != nil
			if rec != nil && !sh.rng.Contains(key) {
				// 分裂后 sh 是收窄的左片；键落在右片时返回新右片 ID。
				res.ShardID = rec.RightShardID
			}
		}
		sh.mu.Unlock()

		if rec != nil {
			m.observeSplit(rec)
		}
		return res, nil
	}

	m.writeErrors.Add(1)
	return WriteResult{}, fmt.Errorf("split: route retry exhausted for key %q", key)
}

// Has 报告键是否存在。
func (m *Manager) Has(key string) (bool, error) {
	if key == "" {
		return false, ErrEmptyKey
	}
	m.mu.RLock()
	id := m.table.Lookup(key)
	sh := m.shards[id]
	m.mu.RUnlock()
	if sh == nil || id < 0 {
		return false, fmt.Errorf("%w: key=%q", ErrShardNotFound, key)
	}
	sh.mu.RLock()
	_, ok := sh.keys[key]
	sh.mu.RUnlock()
	return ok, nil
}

// TotalKeys 返回所有分片的键总数。
func (m *Manager) TotalKeys() int {
	refs := m.shardRefs()
	total := 0
	for _, sh := range refs {
		sh.mu.RLock()
		total += len(sh.keys)
		sh.mu.RUnlock()
	}
	return total
}

// AllKeys 返回当前全部键（不保证顺序），主要用于验收逐键核对。
func (m *Manager) AllKeys() []string {
	refs := m.shardRefs()
	out := make([]string, 0, m.TotalKeys())
	for _, sh := range refs {
		sh.mu.RLock()
		for k := range sh.keys {
			out = append(out, k)
		}
		sh.mu.RUnlock()
	}
	return out
}

// Snapshot 返回各分片的一致性快照，按分片 ID 排序。
// 区间全部取自同一份不可变路由表快照（分裂提交时整体替换），
// 键数在各分片锁内读取，因此并发观测不会拼出“旧分片集合 + 新收窄区间”的中间态。
func (m *Manager) Snapshot() []ShardInfo {
	infos := m.Observation()
	sort.Slice(infos, func(i, j int) bool { return infos[i].ID < infos[j].ID })
	return infos
}

// Observation 返回按路由表顺序排列的一致性观测视图：
// 区间来自同一个 routeTable 指针，键数逐个在分片读写锁内读取。
func (m *Manager) Observation() []ShardInfo {
	m.mu.RLock()
	entries := append([]routeEntry(nil), m.table.entries...)
	refs := make(map[int]*shard, len(m.shards))
	for id, sh := range m.shards {
		refs[id] = sh
	}
	limit := m.limit
	m.mu.RUnlock()

	out := make([]ShardInfo, 0, len(entries))
	for _, e := range entries {
		info := ShardInfo{ID: e.shardID, Start: e.rng.Start, End: e.rng.End, Limit: limit}
		if sh := refs[e.shardID]; sh != nil {
			sh.mu.RLock()
			info.Keys = len(sh.keys)
			info.Limit = sh.limit
			sh.mu.RUnlock()
		}
		out = append(out, info)
	}
	return out
}

// Validate 校验路由分区不变量：区间首尾相接、覆盖全空间、路由表与分片状态一致。
// 验收采样与收尾核对都调用它。
func (m *Manager) Validate() error {
	infos := m.Snapshot()
	if len(infos) == 0 {
		return errors.New("split: no shards")
	}
	byStart := make([]ShardInfo, len(infos))
	copy(byStart, infos)
	sort.Slice(byStart, func(i, j int) bool { return byStart[i].Start < byStart[j].Start })
	if byStart[0].Start != "" {
		return fmt.Errorf("split: leftmost range must be unbounded, got start=%q", byStart[0].Start)
	}
	for i, info := range byStart {
		if info.Start != "" && info.End != "" && info.Start >= info.End {
			return fmt.Errorf("split: invalid range [%q,%q) on shard %d", info.Start, info.End, info.ID)
		}
		if info.Keys > info.Limit {
			return fmt.Errorf("split: shard %d has %d keys exceeding limit %d", info.ID, info.Keys, info.Limit)
		}
		if i > 0 && byStart[i-1].End != info.Start {
			return fmt.Errorf("split: range partition broken between shard %d (end=%q) and shard %d (start=%q)",
				byStart[i-1].ID, byStart[i-1].End, info.ID, info.Start)
		}
	}
	if last := byStart[len(byStart)-1]; last.End != "" {
		return fmt.Errorf("split: rightmost range must be unbounded, got end=%q", last.End)
	}

	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.table.entries) != len(infos) {
		return fmt.Errorf("split: route table has %d entries but %d shards", len(m.table.entries), len(infos))
	}
	for _, e := range m.table.entries {
		sh := m.shards[e.shardID]
		if sh == nil {
			return fmt.Errorf("split: route entry points at missing shard %d", e.shardID)
		}
		if sh.rng != e.rng {
			return fmt.Errorf("split: route entry range for shard %d is stale", e.shardID)
		}
	}
	return nil
}

// SplitShard 手动分裂指定分片（运维入口 / 时延探针）。
// 不要求片已达上限，但片内至少要有两个键；返回本次分裂记录。
func (m *Manager) SplitShard(id int) (SplitRecord, error) {
	m.mu.RLock()
	sh := m.shards[id]
	m.mu.RUnlock()
	if sh == nil {
		return SplitRecord{}, fmt.Errorf("%w: id=%d", ErrShardNotFound, id)
	}
	sh.mu.Lock()
	if len(sh.keys) < 2 {
		sh.mu.Unlock()
		return SplitRecord{}, fmt.Errorf("%w: id=%d keys=%d", ErrSplitTooSmall, id, len(sh.keys))
	}
	rec := m.splitLocked(sh)
	sh.mu.Unlock()
	m.observeSplit(rec)
	return *rec, nil
}

// Metrics 返回写入/分裂计数与每次分裂的耗时记录副本。
func (m *Manager) Metrics() MetricsSnapshot {
	m.metricsMu.Lock()
	records := append([]SplitRecord(nil), m.records...)
	maxSplit := m.maxSplit
	total := m.totalSplit
	m.metricsMu.Unlock()

	snap := MetricsSnapshot{
		Writes:      m.writes.Load(),
		WriteErrors: m.writeErrors.Load(),
		Splits:      len(records),
		MaxSplit:    maxSplit,
		Records:     records,
	}
	if len(records) > 0 {
		snap.MeanSplit = total / time.Duration(len(records))
	}
	return snap
}

func (m *Manager) shardRefs() []*shard {
	m.mu.RLock()
	refs := make([]*shard, 0, len(m.shards))
	for _, sh := range m.shards {
		refs = append(refs, sh)
	}
	m.mu.RUnlock()
	return refs
}

// splitLocked 执行一次中位分裂并原子发布新路由。
// 调用方必须持有 sh.mu 写锁；本函数内部按 sh.mu -> m.mu 的固定顺序加锁。
func (m *Manager) splitLocked(sh *shard) *SplitRecord {
	n := len(sh.keys)
	if n < 2 {
		return nil
	}
	started := time.Now()

	keys := make([]string, 0, n)
	for k := range sh.keys {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	// 上中位切分：n=2 时取 keys[1] 为界，左右各 1；n=100 时左右各 50。
	boundary := keys[n/2]

	leftKeys := make(map[string]struct{}, n/2+1)
	rightKeys := make(map[string]struct{}, n-n/2)
	for _, k := range keys {
		if k < boundary {
			leftKeys[k] = struct{}{}
		} else {
			rightKeys[k] = struct{}{}
		}
	}

	leftCount := len(leftKeys)
	rightCount := len(rightKeys)

	oldID := sh.id
	oldRange := sh.rng
	leftRange := Range{Start: oldRange.Start, End: boundary}
	rightRange := Range{Start: boundary, End: oldRange.End}

	m.mu.Lock()
	m.nextID++
	rightID := m.nextID

	// 旧片保留 ID 与左区间，键集替换为左半；新右片注册进映射。
	sh.keys = leftKeys
	sh.rng = leftRange
	right := &shard{id: rightID, rng: rightRange, limit: sh.limit, keys: rightKeys}
	m.shards[rightID] = right

	// 用新的不可变路由表替换旧表：把旧条目展开成左、右两条。
	entries := make([]routeEntry, 0, len(m.table.entries)+1)
	for _, e := range m.table.entries {
		if e.shardID == oldID {
			entries = append(entries,
				routeEntry{shardID: oldID, rng: leftRange},
				routeEntry{shardID: rightID, rng: rightRange},
			)
			continue
		}
		entries = append(entries, e)
	}
	m.table = &routeTable{entries: entries}
	m.mu.Unlock()

	return &SplitRecord{
		OldShardID:   oldID,
		LeftShardID:  oldID,
		RightShardID: rightID,
		SplitKey:     boundary,
		KeysBefore:   n,
		LeftKeys:     leftCount,
		RightKeys:    rightCount,
		TriggerSize:  n,
		Duration:     time.Since(started),
		StartedAt:    started,
	}
}

func (m *Manager) observeSplit(rec *SplitRecord) {
	if rec == nil {
		return
	}
	m.metricsMu.Lock()
	m.splitSeq++
	rec.Seq = m.splitSeq
	m.records = append(m.records, *rec)
	m.totalSplit += rec.Duration
	if rec.Duration > m.maxSplit {
		m.maxSplit = rec.Duration
	}
	m.metricsMu.Unlock()
}
