// Package placement 实现并发安全的分片归属表：
// 均衡放置（节点间分片数极差不超过 1）、不可变快照 + 原子换表
// （重算期间任何请求读到的都是完整世代，不会出现半成品归属），
// 以及迁移宽限（旧属主在宽限期内仍可服务，避免换表瞬间请求落空）。
package placement

import (
	"errors"
	"sort"
	"sync"
	"sync/atomic"
)

var (
	// ErrNoNode 表示存活节点为空；此时保留上一份有效归属表，拒绝换表。
	ErrNoNode = errors.New("placement: 存活节点为空，拒绝重算")
	// ErrBadShard 表示分片数或分片下标非法。
	ErrBadShard = errors.New("placement: 非法分片")
)

// Snapshot 是归属表的一个不可变世代，可被无锁并发读取。
type Snapshot struct {
	Version int64
	shards  int
	nodes   []int // 已去重并升序
	owner   []int // 分片下标 -> 节点 ID
}

// Nodes 返回本世代存活节点的副本。
func (s *Snapshot) Nodes() []int {
	out := make([]int, len(s.nodes))
	copy(out, s.nodes)
	return out
}

// Shards 返回分片总数。
func (s *Snapshot) Shards() int { return s.shards }

// Owner 返回分片的归属节点；下标非法时 ok 为 false。
func (s *Snapshot) Owner(shard int) (node int, ok bool) {
	if shard < 0 || shard >= s.shards {
		return 0, false
	}
	return s.owner[shard], true
}

// Count 返回某节点在本世代持有的分片数。
func (s *Snapshot) Count(node int) int {
	i := sort.SearchInts(s.nodes, node)
	if i >= len(s.nodes) || s.nodes[i] != node {
		return 0
	}
	n := 0
	for _, o := range s.owner {
		if o == node {
			n++
		}
	}
	return n
}

// Distribution 按 Nodes() 的顺序返回各节点持有的分片数。
func (s *Snapshot) Distribution() []int {
	idx := make(map[int]int, len(s.nodes))
	for i, n := range s.nodes {
		idx[n] = i
	}
	out := make([]int, len(s.nodes))
	for _, o := range s.owner {
		out[idx[o]]++
	}
	return out
}

// Skew 返回节点间分片数的极差（最多减最少）。
func (s *Snapshot) Skew() int {
	d := s.Distribution()
	lo, hi := d[0], d[0]
	for _, x := range d[1:] {
		if x < lo {
			lo = x
		}
		if x > hi {
			hi = x
		}
	}
	return hi - lo
}

// tableState 是一次原子发布的全部内容：当前世代 + 迁移宽限世代。
type tableState struct {
	cur  *Snapshot
	prev *Snapshot // 迁移宽限世代，可能为 nil
}

// Table 是并发安全的分片归属表。读路径完全无锁，重算串行化。
type Table struct {
	mu    sync.Mutex
	state atomic.Pointer[tableState]
}

// New 创建归属表，把 shards 个分片均衡放置到 nodes 上。
func New(shards int, nodes ...int) (*Table, error) {
	if shards <= 0 {
		return nil, ErrBadShard
	}
	ns := cleanNodes(nodes)
	if len(ns) == 0 {
		return nil, ErrNoNode
	}
	t := &Table{}
	t.state.Store(&tableState{cur: build(1, shards, ns, nil)})
	return t, nil
}

// Current 返回当前世代的不可变快照。
func (t *Table) Current() *Snapshot { return t.state.Load().cur }

// Version 返回当前世代版本号，每次成功重算严格递增。
func (t *Table) Version() int64 { return t.state.Load().cur.Version }

// Owner 返回分片当前归属节点。
func (t *Table) Owner(shard int) (int, bool) {
	return t.state.Load().cur.Owner(shard)
}

// Serves 判断节点此刻能否服务该分片：
// 节点是当前属主，或处于迁移宽限期内的上一世代旧属主。
// 换表瞬间按旧路由打来的请求因此不会落空。
func (t *Table) Serves(node, shard int) bool {
	st := t.state.Load()
	if n, ok := st.cur.Owner(shard); ok && n == node {
		return true
	}
	if st.prev != nil {
		if n, ok := st.prev.Owner(shard); ok && n == node {
			return true
		}
	}
	return false
}

// Recompute 用最新存活节点集合离线重算归属表，再一次性原子换表。
// 节点集合为空时返回 ErrNoNode 并保留上一份有效表；
// 并发重算由互斥锁串行化，版本号严格递增，结果确定。
func (t *Table) Recompute(nodes []int) (*Snapshot, error) {
	ns := cleanNodes(nodes)
	if len(ns) == 0 {
		return nil, ErrNoNode
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.state.Load()
	next := build(st.cur.Version+1, st.cur.shards, ns, st.cur)
	t.state.Store(&tableState{cur: next, prev: st.cur})
	return next, nil
}

// Advance 结束迁移宽限：释放旧世代，之后仅当前属主可服务。
func (t *Table) Advance() {
	t.mu.Lock()
	defer t.mu.Unlock()
	st := t.state.Load()
	if st.prev == nil {
		return
	}
	t.state.Store(&tableState{cur: st.cur})
}

// build 构造新版本的不可变快照。
// 配额为 q 或 q+1（q=shards/n，前 r 个节点多一个），保证极差不超过 1；
// 第一遍尽量保留仍存活且未超配额的旧属主（粘性，减少搬迁），
// 第二遍按分片顺序把剩余分片补到尚有配额的节点。
// 相同输入必然产生相同归属，重算本身不触碰在线表，可安全离线进行。
func build(version int64, shards int, nodes []int, prev *Snapshot) *Snapshot {
	n := len(nodes)
	target := make([]int, n)
	q, r := shards/n, shards%n
	for i := range target {
		target[i] = q
		if i < r {
			target[i]++
		}
	}

	pos := make(map[int]int, n)
	for i, node := range nodes {
		pos[node] = i
	}

	owner := make([]int, shards)
	for i := range owner {
		owner[i] = -1
	}
	load := make([]int, n)

	// 粘性 pass：保留旧属主。
	if prev != nil && prev.shards == shards {
		for sh := 0; sh < shards; sh++ {
			old := prev.owner[sh]
			if j, ok := pos[old]; ok && load[j] < target[j] {
				owner[sh] = old
				load[j]++
			}
		}
	}

	// 填充 pass：配额总和恰好等于分片数，必有空位。
	j := 0
	for sh := 0; sh < shards; sh++ {
		if owner[sh] != -1 {
			continue
		}
		for load[j] >= target[j] {
			j++
		}
		owner[sh] = nodes[j]
		load[j]++
	}

	return &Snapshot{Version: version, shards: shards, nodes: nodes, owner: owner}
}

// cleanNodes 复制输入、升序排序并去重，保证外部切片不被表内部引用。
func cleanNodes(in []int) []int {
	if len(in) == 0 {
		return nil
	}
	out := append(make([]int, 0, len(in)), in...)
	sort.Ints(out)
	w := 0
	for _, x := range out {
		if w == 0 || out[w-1] != x {
			out[w] = x
			w++
		}
	}
	return out[:w]
}
