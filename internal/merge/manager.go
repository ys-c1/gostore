package merge

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

// 验收口径常量（题面数字）。
const (
	// DefaultLimit 是单个分片的键数上限。
	DefaultLimit = 1000
	// IncidentCombinedKeys 是事故中两个小分片合并后的键总数（1200 > 1000）。
	IncidentCombinedKeys = 1200
	// IncidentWriteBurst 是事故中因超限合并而失败的后续写入次数。
	IncidentWriteBurst = 300
	// DecisionBudgetNs 是合并判定的时延预算：0.05 毫秒 = 50000 纳秒。
	DecisionBudgetNs int64 = 50_000
	// MemoryLimitBytes 是常驻内存硬门限：16 MiB。
	MemoryLimitBytes = int64(16 << 20)
)

var (
	// ErrInvalidLimit 表示分片上限非正数。
	ErrInvalidLimit = errors.New("merge: shard limit must be positive")
	// ErrEmptyKey 表示写入了空键。
	ErrEmptyKey = errors.New("merge: empty key")
	// ErrShardNotFound 表示引用的分片不存在（或已被合并移除）。
	ErrShardNotFound = errors.New("merge: shard not found")
	// ErrDuplicateShard 表示用已存在的 ID 重复播种分片。
	ErrDuplicateShard = errors.New("merge: duplicate shard id")
	// ErrShardOverCapacity 表示试图让单个分片超过上限（生产入口的硬约束）。
	ErrShardOverCapacity = errors.New("merge: shard would exceed key limit")
)

// WriteResult 描述一次写入落在哪个分片、是否为新键。
type WriteResult struct {
	ShardID int  `json:"shardId"`
	Added   bool `json:"added"`
}

// MergeRecord 是一次合并判定与执行的审计记录。
type MergeRecord struct {
	Seq       int       `json:"seq"`
	A         int       `json:"a"`
	B         int       `json:"b"`
	Merged    bool      `json:"merged"`
	Decision  string    `json:"decision"`
	Combined  int       `json:"combined"`
	Limit     int       `json:"limit"`
	Survivor  int       `json:"survivor,omitempty"`
	Removed   int       `json:"removed,omitempty"`
	MovedKeys int       `json:"movedKeys,omitempty"`
	At        time.Time `json:"at"`
}

// Stats 是协调器的累计计数。
type Stats struct {
	Writes           int64 `json:"writes"`
	Inserts          int64 `json:"inserts"`
	Overwrites       int64 `json:"overwrites"`
	ShardAllocations int64 `json:"shardAllocations"`
	MergeAttempts    int64 `json:"mergeAttempts"`
	Merges           int64 `json:"merges"`
	MergeRejected    int64 `json:"mergeRejected"`
	KeysMoved        int64 `json:"keysMoved"`
}

type shardState struct {
	id   int
	keys map[string]struct{}
}

// Manager 是分片注册表与合并编排器。
//
// 所有状态都由同一把 RWMutex 保护：写入路由、上限计数、合并判定与
// 键搬迁在临界区内一起完成，因此「判定时合计未超限」与「真正合并后
// 不超限」之间不存在 TOCTOU 窗口；并发写入下键数与归属始终一致。
//
// 容量策略：每个分片至多持有 limit 个不同键。新键优先落到编号最小的
// 仍有余量的分片；所有分片都满时分配新分片承接——写入路径永远不会
// 因为某个合并制造出的超限分片而失败。
type Manager struct {
	limit int

	mu     sync.RWMutex
	shards map[int]*shardState
	owner  map[string]int // key -> 所属分片 ID
	order  []int          // 活动分片 ID，升序

	nextID int
	seq    int

	records  []MergeRecord // 成功合并
	attempts []MergeRecord // 全部判定尝试（含拒绝）
	stats    Stats
}

// NewManager 创建一个上限为 limit 的分片协调器。
func NewManager(limit int) (*Manager, error) {
	if limit <= 0 {
		return nil, ErrInvalidLimit
	}
	return &Manager{
		limit:  limit,
		shards: make(map[int]*shardState),
		owner:  make(map[string]int),
		nextID: 1,
	}, nil
}

// Limit 返回单片键数上限。
func (m *Manager) Limit() int { return m.limit }

// AddShard 用给定键集合播种一个显式 ID 的分片（事故/边界场景构造用）。
// 每个分片自身不得超过 limit——这是生产入口的硬约束；两片合计是否
// 可合并由 MergePair/RunMergeCycle 另行判定。
func (m *Manager) AddShard(id int, keys []string) error {
	if id <= 0 {
		return fmt.Errorf("%w: id=%d", ErrShardNotFound, id)
	}
	if len(keys) > m.limit {
		return fmt.Errorf("%w: shard %d has %d keys > limit %d", ErrShardOverCapacity, id, len(keys), m.limit)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.shards[id]; exists {
		return fmt.Errorf("%w: id=%d", ErrDuplicateShard, id)
	}
	// 先在本地集合完成全部校验与去重，任何非法输入都不得污染注册表。
	st := &shardState{id: id, keys: make(map[string]struct{}, len(keys))}
	for _, k := range keys {
		if k == "" {
			return ErrEmptyKey
		}
		if _, dup := st.keys[k]; dup {
			return fmt.Errorf("merge: duplicate key %q in shard %d", k, id)
		}
		if _, owned := m.owner[k]; owned {
			return fmt.Errorf("merge: key %q already seeded in another shard", k)
		}
		st.keys[k] = struct{}{}
	}
	for k := range st.keys {
		m.owner[k] = id
	}
	m.shards[id] = st
	m.insertOrderLocked(id)
	if id >= m.nextID {
		m.nextID = id + 1
	}
	return nil
}

// SeedShardKeys 播种 id 分片并生成 n 个互不相同的键 prefix-0..n-1，
// 返回实际生成的键列表。
func (m *Manager) SeedShardKeys(id, n int, prefix string) ([]string, error) {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	if err := m.AddShard(id, keys); err != nil {
		return nil, err
	}
	return keys, nil
}

// Write 写入一个键（同键重复写视为覆盖，不增加键数）。
// 它保证成功返回：容量不足时会分配新分片，而不是拒绝写入。
func (m *Manager) Write(key string) (WriteResult, error) {
	if key == "" {
		return WriteResult{}, ErrEmptyKey
	}
	m.mu.Lock()
	defer m.mu.Unlock()

	m.stats.Writes++
	if sid, ok := m.owner[key]; ok {
		if st, alive := m.shards[sid]; alive {
			st.keys[key] = struct{}{}
			m.stats.Overwrites++
			return WriteResult{ShardID: sid, Added: false}, nil
		}
		// 理论上不会发生：合并时会同步迁移 owner。防御性地清除悬挂归属。
		delete(m.owner, key)
	}

	// 新键：优先放入编号最小且仍有余量的分片。
	for _, id := range m.order {
		st := m.shards[id]
		if len(st.keys) < m.limit {
			st.keys[key] = struct{}{}
			m.owner[key] = id
			m.stats.Inserts++
			return WriteResult{ShardID: id, Added: true}, nil
		}
	}

	// 所有分片已满：分配新分片承接，写入永不因上限失败。
	id := m.nextID
	m.nextID++
	st := &shardState{id: id, keys: make(map[string]struct{}, 1)}
	st.keys[key] = struct{}{}
	m.shards[id] = st
	m.insertOrderLocked(id)
	m.owner[key] = id
	m.stats.ShardAllocations++
	m.stats.Inserts++
	return WriteResult{ShardID: id, Added: true}, nil
}

// DecidePair 基于两片当前实时键数做纯判定（加读锁取计数）。
func (m *Manager) DecidePair(a, b int) (Decision, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sa, oka := m.shards[a]
	sb, okb := m.shards[b]
	if !oka {
		return Decision{}, fmt.Errorf("%w: id=%d", ErrShardNotFound, a)
	}
	if !okb {
		return Decision{}, fmt.Errorf("%w: id=%d", ErrShardNotFound, b)
	}
	return Evaluate(Shard{ID: a, Keys: len(sa.keys)}, Shard{ID: b, Keys: len(sb.keys)}, m.limit), nil
}

// MergePair 判定并（仅当判定放行时）原子执行两片合并。
// 判定使用临界区内的实时计数，合并搬迁也在同一把锁内完成。
func (m *Manager) MergePair(a, b int) MergeRecord {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()

	m.seq++
	rec := MergeRecord{Seq: m.seq, A: a, B: b, Limit: m.limit, At: now}
	m.stats.MergeAttempts++

	sa, oka := m.shards[a]
	sb, okb := m.shards[b]
	if !oka || !okb {
		rec.Decision = ReasonShardMissing
		m.stats.MergeRejected++
		m.attempts = append(m.attempts, rec)
		return rec
	}
	if a == b {
		rec.Combined = len(sa.keys)
		rec.Decision = ReasonSameShard
		m.stats.MergeRejected++
		m.attempts = append(m.attempts, rec)
		return rec
	}

	ca, cb := len(sa.keys), len(sb.keys)
	rec.Combined = ca + cb
	d := Evaluate(Shard{ID: a, Keys: ca}, Shard{ID: b, Keys: cb}, m.limit)
	rec.Decision = d.Reason
	if !d.Merge {
		m.stats.MergeRejected++
		m.attempts = append(m.attempts, rec)
		return rec
	}

	survivor, removed := a, b
	src, dst := sb, sa
	if b < a {
		survivor, removed = b, a
		src, dst = sa, sb
	}
	// 不变量由 Evaluate 的 <= limit 判定保证；这里再做一次防御性断言。
	if len(dst.keys)+len(src.keys) > m.limit {
		rec.Decision = ReasonOverLimit
		m.stats.MergeRejected++
		m.attempts = append(m.attempts, rec)
		return rec
	}

	moved := len(src.keys)
	for k := range src.keys {
		dst.keys[k] = struct{}{}
		m.owner[k] = survivor
	}
	delete(m.shards, removed)
	m.removeOrderLocked(removed)

	rec.Merged = true
	rec.Survivor = survivor
	rec.Removed = removed
	rec.MovedKeys = moved
	m.stats.Merges++
	m.stats.KeysMoved += int64(moved)
	m.records = append(m.records, rec)
	m.attempts = append(m.attempts, rec)
	return rec
}

// RunMergeCycle 用贪心策略反复寻找「合计最小且满足上限」的分片对并合并，
// 直到不存在可合并对为止。返回本轮成功的合并记录。
func (m *Manager) RunMergeCycle() []MergeRecord {
	var done []MergeRecord
	for {
		pair, ok := m.pickMergeablePair()
		if !ok {
			return done
		}
		rec := m.MergePair(pair[0], pair[1])
		if !rec.Merged {
			// 理论上 pick 与 Merge 之间无并发（同一把锁的两次调用之间
			// 会释放锁），若被并发写改变计数导致拒绝，直接结束本轮。
			return done
		}
		done = append(done, rec)
	}
}

// pickMergeablePair 在锁内枚举所有分片对，选择合计键数最小的可合并对
// （并列时取 ID 字典序最小），保证结果确定。
func (m *Manager) pickMergeablePair() ([2]int, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := append([]int(nil), m.order...)
	best := [2]int{}
	bestCombined := -1
	found := false
	for i := 0; i < len(ids); i++ {
		for j := i + 1; j < len(ids); j++ {
			a, b := ids[i], ids[j]
			ca := len(m.shards[a].keys)
			cb := len(m.shards[b].keys)
			if !ShouldMerge(Shard{ID: a, Keys: ca}, Shard{ID: b, Keys: cb}, m.limit) {
				continue
			}
			sum := ca + cb
			if !found || sum < bestCombined || (sum == bestCombined && pairLess(a, b, best[0], best[1])) {
				found = true
				bestCombined = sum
				best = [2]int{a, b}
			}
		}
	}
	return best, found
}

// Counts 返回各活动分片当前键数的快照。
func (m *Manager) Counts() map[int]int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[int]int, len(m.shards))
	for id, st := range m.shards {
		out[id] = len(st.keys)
	}
	return out
}

// Snapshot 在一次读锁内返回各分片计数与总键数，供并发观测者拿到
// 一致的瞬时视图（满足「并发写入观测到的键数一致」）。
func (m *Manager) Snapshot() (counts map[int]int, total int) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	counts = make(map[int]int, len(m.shards))
	for id, st := range m.shards {
		counts[id] = len(st.keys)
		total += len(st.keys)
	}
	return counts, total
}

// TotalKeys 返回所有活动分片的不同键总数。
func (m *Manager) TotalKeys() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	total := 0
	for _, st := range m.shards {
		total += len(st.keys)
	}
	return total
}

// Count 返回指定分片的键数；分片不存在返回 0。
func (m *Manager) Count(id int) int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.countLocked(id)
}

func (m *Manager) countLocked(id int) int {
	st, ok := m.shards[id]
	if !ok {
		return 0
	}
	return len(st.keys)
}

// ShardIDs 返回活动分片 ID 的升序快照。
func (m *Manager) ShardIDs() []int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]int(nil), m.order...)
}

// ShardCount 返回活动分片数。
func (m *Manager) ShardCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.shards)
}

// Has 报告键是否存在。
func (m *Manager) Has(key string) bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	_, ok := m.owner[key]
	return ok
}

// Owner 返回键所属分片 ID。
func (m *Manager) Owner(key string) (int, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	id, ok := m.owner[key]
	return id, ok
}

// KeysIn 返回某分片全部键的排序快照。
func (m *Manager) KeysIn(id int) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	st, ok := m.shards[id]
	if !ok {
		return nil, fmt.Errorf("%w: id=%d", ErrShardNotFound, id)
	}
	out := make([]string, 0, len(st.keys))
	for k := range st.keys {
		out = append(out, k)
	}
	sort.Strings(out)
	return out, nil
}

// Merges 返回成功合并记录的副本。
func (m *Manager) Merges() []MergeRecord {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]MergeRecord(nil), m.records...)
}

// MergeAttempts 返回全部合并判定记录（含被拒绝的超限组合）的副本。
func (m *Manager) MergeAttempts() []MergeRecord {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return append([]MergeRecord(nil), m.attempts...)
}

// Stats 返回累计计数副本。
func (m *Manager) Stats() Stats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.stats
}

// CheckInvariants 校验系统不变量，任何一条破坏都返回错误：
//   - 每个活动分片键数不超过 limit（超上限不合并/不写入）；
//   - owner 表与各分片键集合双向一致；
//   - 各分片键数之和等于 owner 表大小。
func (m *Manager) CheckInvariants() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if len(m.owner) != m.totalKeysLocked() {
		return fmt.Errorf("merge: owner 表大小 %d 与分片键总数 %d 不一致", len(m.owner), m.totalKeysLocked())
	}
	for id, st := range m.shards {
		if len(st.keys) > m.limit {
			return fmt.Errorf("merge: 分片 %d 持有 %d 键，超过上限 %d", id, len(st.keys), m.limit)
		}
		for k := range st.keys {
			oid, ok := m.owner[k]
			if !ok {
				return fmt.Errorf("merge: 键 %q 位于分片 %d 但 owner 表缺失", k, id)
			}
			if oid != id {
				return fmt.Errorf("merge: 键 %q 位于分片 %d 但 owner 指向 %d", k, id, oid)
			}
		}
	}
	for k, id := range m.owner {
		st, ok := m.shards[id]
		if !ok {
			return fmt.Errorf("merge: 键 %q 的 owner=%d 分片已不存在", k, id)
		}
		if _, ok := st.keys[k]; !ok {
			return fmt.Errorf("merge: owner 表称键 %q 属于分片 %d，但该分片无此键", k, id)
		}
	}
	return nil
}

func (m *Manager) totalKeysLocked() int {
	total := 0
	for _, st := range m.shards {
		total += len(st.keys)
	}
	return total
}

func (m *Manager) insertOrderLocked(id int) {
	idx := sort.SearchInts(m.order, id)
	m.order = append(m.order, 0)
	copy(m.order[idx+1:], m.order[idx:])
	m.order[idx] = id
}

func (m *Manager) removeOrderLocked(id int) {
	idx := sort.SearchInts(m.order, id)
	if idx >= len(m.order) || m.order[idx] != id {
		return
	}
	m.order = append(m.order[:idx], m.order[idx+1:]...)
}

func pairLess(a, b, c, d int) bool {
	if a != c {
		return a < c
	}
	return b < d
}
