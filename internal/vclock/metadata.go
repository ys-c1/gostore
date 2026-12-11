package vclock

import "sync"

// Version 是一条带向量时钟戳的元数据版本。
//
// Clock 是该版本写入时刻的因果向量：第 node 个分量是写入节点在该元数据上
// 的本地序号，其余分量记录它当时已经观测到的各节点历史。Clock 一旦生成即视为
// 不可变；所有构造路径都返回独立 map。
type Version struct {
	Key     string `json:"key"`
	Node    int    `json:"node"`
	Value   string `json:"value"`
	Clock   Clock  `json:"clock"`
	EventID int    `json:"eventId,omitempty"` // 验收回放里关联显式因果 DAG 的可选标识
}

// Verdict 是合并/仲裁点对一条到达的元数据版本给出的因果判定。
type Verdict int

const (
	// VerdictCausalNewer：当前版本因果先于到达版本，到达版本是后继，直接采纳。
	VerdictCausalNewer Verdict = iota
	// VerdictStale：到达版本因果先于当前版本，是旧更新，丢弃。
	VerdictStale
	// VerdictDuplicate：向量时钟相同，是同版本的重复投递，幂等忽略。
	VerdictDuplicate
	// VerdictConcurrent：双方互无因果，是真正的并发写，必须进入冲突/人工合并流程。
	VerdictConcurrent
)

// String 返回判定的中文标识。
func (v Verdict) String() string {
	switch v {
	case VerdictCausalNewer:
		return "causal-newer"
	case VerdictStale:
		return "stale"
	case VerdictDuplicate:
		return "duplicate"
	default:
		return "concurrent"
	}
}

// Node 是一个元数据副本节点上的向量时钟状态机。
//
// 事故根因正是写入路径没有执行向量时钟的标准写规则：两个节点各写一次时，
// 若只盖 {本节点:1} 而不先折叠已经观测到的对端更新，两戳为 {1:1} 与 {2:1}，
// Compare 必然判成并发——尽管第二次写入在真实执行中发生在第一次更新传播并被
// 观测之后。正确规则是：
//
//	写入前：local = Merge(local, 本次写入所基于的全部已观测时钟)
//	写入时：local[node]++，并用 local 的快照作为新版本戳
//
// 这样“先 A 写、A 的更新传播到 B、B 再写”产出 {1:1} -> {1:1,2:1}，
// 因果关系由 Compare 直接判定为 Before，不会再误触发人工合并。
//
// Node 代表单个副本 actor，其方法自身加锁，可被不同 goroutine 调用；
// 但典型用法是一个 Node 固定归一个写入 goroutine 所有。
type Node struct {
	id   int
	mu   sync.Mutex
	view map[string]Clock // 每个元数据 key 上本节点已观测到的最新向量
}

// NewNode 创建编号为 id 的副本节点。
func NewNode(id int) *Node {
	return &Node{id: id, view: make(map[string]Clock)}
}

// ID 返回节点编号。
func (n *Node) ID() int { return n.id }

// View 返回某 key 上本节点因果视图的深拷贝；不存在时返回 nil。
func (n *Node) View(key string) Clock {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Clone(n.view[key])
}

// Observe 接收一条复制过来的元数据版本，把它的时钟折叠进本节点对该 key 的视图。
// 这是“节点在写入前已经看到对端更新”的显式建模：折叠之后再 Write，
// 新版本就会携带对端的历史分量。返回折叠后的视图快照。
func (n *Node) Observe(v Version) Clock {
	n.mu.Lock()
	defer n.mu.Unlock()
	merged := Merge(n.view[v.Key], v.Clock)
	n.view[v.Key] = merged
	return Clone(merged)
}

// Write 在本节点上产生一次新的元数据写入。
// 它先折叠节点当前视图（包含此前所有 Observe 到的历史）以及调用方额外给出的
// observed 时钟（例如本次写所基于的某个读结果），再递增本节点分量。
func (n *Node) Write(key, value string, observed ...Clock) Version {
	n.mu.Lock()
	defer n.mu.Unlock()

	c := Merge(n.view[key], nil) // 以当前视图为底（Merge 总是返回新 map）
	for _, extra := range observed {
		c = Merge(c, extra)
	}
	c[n.id]++

	stamp := Clone(c)
	n.view[key] = Clone(c)
	return Version{Key: key, Node: n.id, Value: value, Clock: stamp}
}

// Conflict 记录一次被判定为真并发的元数据版本对，供人工合并/审计使用。
type Conflict struct {
	Key      string  `json:"key"`
	Current  Version `json:"current"`
	Incoming Version `json:"incoming"`
}

// StoreStats 是仲裁点的计数快照。
type StoreStats struct {
	Ingested  int64 `json:"ingested"`
	Accepted  int64 `json:"accepted"`  // 因果后继，已采纳
	Stale     int64 `json:"stale"`     // 因果旧版本，已丢弃
	Duplicate int64 `json:"duplicate"` // 重复投递
	Conflicts int64 `json:"conflicts"` // 真并发，进入人工合并
}

// maxRetainedConflicts 限制内存中保留的冲突明细条数；计数始终精确。
const maxRetainedConflicts = 4096

// MetadataStore 是元数据合并/仲裁点：按 key 保存当前权威版本，
// 对每个到达版本用 Compare 做唯一的因果判定，并把真并发写入冲突队列。
//
// 它是并发安全的；Clock map 在进入存储前均已克隆，读出时也返回深拷贝，
// 调用方无法通过共享 map 造成数据竞争或意外改写内部状态。
type MetadataStore struct {
	mu        sync.RWMutex
	keys      map[string]*keyState
	conflicts []Conflict
	stats     StoreStats
}

type keyState struct {
	current Version
	count   int // 该 key 上经历的 Ingest 次数
}

// NewMetadataStore 创建空的元数据仲裁存储。
func NewMetadataStore() *MetadataStore {
	return &MetadataStore{keys: make(map[string]*keyState)}
}

// Ingest 提交一条到达的元数据版本并返回因果判定。
// 仅当判定为 VerdictCausalNewer 时才替换当前版本；并发/旧版本不静默覆盖，
// 并发对被记录到冲突队列（模拟触发人工合并）。
func (s *MetadataStore) Ingest(v Version) Verdict {
	s.mu.Lock()
	defer s.mu.Unlock()

	st := s.keys[v.Key]
	if st == nil {
		st = &keyState{}
		s.keys[v.Key] = st
	}
	st.count++
	s.stats.Ingested++

	if st.current.Clock == nil {
		st.current = cloneVersion(v)
		s.stats.Accepted++
		return VerdictCausalNewer
	}

	switch Compare(st.current.Clock, v.Clock) {
	case RelationEqual:
		s.stats.Duplicate++
		return VerdictDuplicate
	case RelationBefore: // current 先于 incoming
		st.current = cloneVersion(v)
		s.stats.Accepted++
		return VerdictCausalNewer
	case RelationAfter: // incoming 先于 current
		s.stats.Stale++
		return VerdictStale
	default:
		s.stats.Conflicts++
		s.appendConflictLocked(Conflict{Key: v.Key, Current: cloneVersion(st.current), Incoming: cloneVersion(v)})
		return VerdictConcurrent
	}
}

func (s *MetadataStore) appendConflictLocked(c Conflict) {
	if len(s.conflicts) < maxRetainedConflicts {
		s.conflicts = append(s.conflicts, c)
	}
}

// Current 返回某 key 的当前权威版本深拷贝；不存在时返回零值与 false。
func (s *MetadataStore) Current(key string) (Version, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.keys[key]
	if st == nil || st.current.Clock == nil {
		return Version{}, false
	}
	return cloneVersion(st.current), true
}

// ClockOf 返回某 key 当前时钟的深拷贝。
func (s *MetadataStore) ClockOf(key string) (Clock, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.keys[key]
	if st == nil || st.current.Clock == nil {
		return nil, false
	}
	return Clone(st.current.Clock), true
}

// Stats 返回计数快照。
func (s *MetadataStore) Stats() StoreStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats
}

// ConflictTotal 返回精确的冲突总数（含明细因上限未保留的部分）。
func (s *MetadataStore) ConflictTotal() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.stats.Conflicts
}

// ConflictRecords 返回已保留冲突明细的深拷贝。
func (s *MetadataStore) ConflictRecords() []Conflict {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Conflict, len(s.conflicts))
	for i, c := range s.conflicts {
		c.Current = cloneVersion(c.Current)
		c.Incoming = cloneVersion(c.Incoming)
		out[i] = c
	}
	return out
}

// KeyCount 返回当前持有的元数据 key 数。
func (s *MetadataStore) KeyCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.keys)
}

func cloneVersion(v Version) Version {
	v.Clock = Clone(v.Clock)
	return v
}
