// Package placement 做机架感知的副本放置。
//
// 放置结果只由 (key, 副本数, 不可变拓扑) 决定：同一 key 并发放置得到
// 完全相同的副本集合，与调用时序、负载变化无关。副本数不超过机架数时，
// 每个副本落在不同机架，任一单机架断电不丢数据；副本数超过机架数时按
// 机架均摊，各机架副本数至多相差 1，不在边界上退化。
package placement

import (
	"errors"
	"fmt"
	"sort"
	"sync/atomic"
	"unsafe"
)

// 放置入参错误。
var (
	ErrReplicaCount = errors.New("placement: 副本数必须为正数")
	ErrNoCapacity   = errors.New("placement: 节点总数不足以容纳全部副本")
	ErrUnknownNode  = errors.New("placement: 节点不属于当前拓扑")
)

// Node 是一个存储节点及其机架归属。
type Node struct {
	ID   int
	Rack string
}

// Placer 是线程安全的机架感知放置器，拓扑构造后不可变。
// 放置路径不持锁，每节点负载用原子计数维护。
type Placer struct {
	racks     []string        // 有序去重，仅含拥有节点的机架
	rackNodes [][]int         // 与 racks 对齐，机架内节点按 ID 排序
	nodes     []int           // 全部节点按 ID 排序
	nodeRack  []int           // 与 nodes 对齐，节点所属机架下标
	nodeIndex map[int]int     // 节点 ID -> nodes 下标
	loads     []atomic.Uint64 // 与 nodes 对齐，每节点已放置副本数
}

// New 用节点拓扑构造放置器，拒绝空拓扑、空机架名与重复节点 ID。
func New(nodes []Node) (*Placer, error) {
	if len(nodes) == 0 {
		return nil, errors.New("placement: 拓扑为空")
	}
	byRack := map[string][]int{}
	seen := map[int]struct{}{}
	for _, n := range nodes {
		if n.Rack == "" {
			return nil, fmt.Errorf("placement: 节点 %d 缺少机架", n.ID)
		}
		if _, dup := seen[n.ID]; dup {
			return nil, fmt.Errorf("placement: 节点 %d 重复", n.ID)
		}
		seen[n.ID] = struct{}{}
		byRack[n.Rack] = append(byRack[n.Rack], n.ID)
	}

	racks := make([]string, 0, len(byRack))
	for r := range byRack {
		racks = append(racks, r)
	}
	sort.Strings(racks)

	p := &Placer{
		racks:     racks,
		rackNodes: make([][]int, len(racks)),
		nodes:     make([]int, 0, len(nodes)),
		nodeRack:  make([]int, 0, len(nodes)),
		nodeIndex: make(map[int]int, len(nodes)),
		loads:     make([]atomic.Uint64, len(nodes)),
	}
	for ri, r := range racks {
		ids := byRack[r]
		sort.Ints(ids)
		p.rackNodes[ri] = ids
		for _, id := range ids {
			p.nodeIndex[id] = len(p.nodes)
			p.nodes = append(p.nodes, id)
			p.nodeRack = append(p.nodeRack, ri)
		}
	}
	return p, nil
}

// Place 为 key 选择 n 个副本节点，返回的节点 ID 按升序排列。
// 结果确定且线程安全：相同入参在任何并发时序下结果一致。
func (p *Placer) Place(key uint64, n int) ([]int, error) {
	if n <= 0 {
		return nil, ErrReplicaCount
	}
	if n > len(p.nodes) {
		return nil, fmt.Errorf("%w: 需要 %d，仅有 %d", ErrNoCapacity, n, len(p.nodes))
	}

	// 确定性水位填充：逐轮扫描全部机架，第 round 轮中配额尚未达到
	// min(round+1, 机架容量) 的机架各获得一份；份数不够时，在合格机架中
	// 按该轮哈希序取前 remaining 个（纯线性选择，零分配）。于是前 R 份
	// 每个机架至多一份：n <= 机架数时天然机架互异；容量受限时小机架满载
	// 后自动跳过，配额溢出到大机架，结果始终是该拓扑下最均衡的可行配额，
	// 且只由 key 决定。
	quotas := make([]int, len(p.racks))
	remaining := n
	for round := 0; remaining > 0; round++ {
		if round > len(p.nodes) {
			// 不可达：入口已保证 n <= 节点总数，每轮至少消耗一份。
			return nil, ErrNoCapacity
		}
		level := round + 1
		// 先统计本轮合格机架并尽量各发一份。
		grant := 0
		for j := range p.racks {
			top := level
			if capJ := len(p.rackNodes[j]); capJ < top {
				top = capJ
			}
			if quotas[j] < top {
				grant++
			}
		}
		takeAll := grant <= remaining
		for j := range p.racks {
			if remaining == 0 {
				break
			}
			top := level
			if capJ := len(p.rackNodes[j]); capJ < top {
				top = capJ
			}
			if quotas[j] >= top {
				continue
			}
			if !takeAll {
				// 合格者多于剩余份数：只发哈希分最高的 remaining 个。
				higher := 0
				sj := rackRoundScore(key, j, round)
				for k := range p.racks {
					if k == j {
						continue
					}
					topK := level
					if capK := len(p.rackNodes[k]); capK < topK {
						topK = capK
					}
					if quotas[k] >= topK {
						continue
					}
					sk := rackRoundScore(key, k, round)
					if sk > sj || (sk == sj && k < j) {
						higher++
					}
				}
				if higher >= remaining {
					continue
				}
			}
			quotas[j]++
			remaining--
		}
	}

	out := make([]int, 0, n)
	for ri, k := range quotas {
		for _, gi := range p.topNodes(key, ri, k) {
			out = append(out, p.nodes[gi])
		}
	}
	sort.Ints(out)

	for _, id := range out {
		p.loads[p.nodeIndex[id]].Add(1)
	}
	return out, nil
}

// topNodes 返回某机架内得分最高的 k 个节点的全局下标，纯选择零分配。
func (p *Placer) topNodes(key uint64, rackIdx, k int) []int {
	ids := p.rackNodes[rackIdx]
	out := make([]int, 0, k)
	for chosen := 0; chosen < k; chosen++ {
		best := -1
		var bestScore uint64
		for local, id := range ids {
			gi := p.nodeIndex[id]
			// 已被选中的节点跳过。
			used := false
			for _, x := range out {
				if x == gi {
					used = true
					break
				}
			}
			if used {
				continue
			}
			s := nodeScore(key, gi)
			if best == -1 || s > bestScore || (s == bestScore && id < ids[best]) {
				best, bestScore = local, s
			}
		}
		out = append(out, p.nodeIndex[ids[best]])
	}
	return out
}

// Check 校验一份外部放置结果：节点必须已知且不重复；副本数不超过机架数
// 时必须机架互异；超过时各机架不超容量，且不存在可改善均衡的转移
// （高机架比低机架多至少 2 且低机架仍有空位，即为非最优放置）。
func (p *Placer) Check(replicas []int) error {
	counts := make(map[int]int, len(replicas))
	dup := map[int]struct{}{}
	for _, id := range replicas {
		gi, ok := p.nodeIndex[id]
		if !ok {
			return fmt.Errorf("%w: %d", ErrUnknownNode, id)
		}
		ri := p.nodeRack[gi]
		if _, seen := dup[gi]; seen {
			return fmt.Errorf("placement: 节点 %d 承载了重复副本", id)
		}
		dup[gi] = struct{}{}
		counts[ri]++
	}
	if len(replicas) <= len(p.racks) {
		for _, c := range counts {
			if c > 1 {
				return errors.New("placement: 存在同机架副本，未通过分散性校验")
			}
		}
		return nil
	}
	for ri := range p.racks {
		if counts[ri] > len(p.rackNodes[ri]) {
			return errors.New("placement: 机架副本数超过节点容量")
		}
	}
	for hi := range p.racks {
		for lo := range p.racks {
			if counts[hi]-counts[lo] >= 2 && counts[lo] < len(p.rackNodes[lo]) {
				return errors.New("placement: 存在可改善的机架不均衡，未按容量均摊")
			}
		}
	}
	return nil
}

// Spread 判断副本是否分散在不同机架。
func (p *Placer) Spread(replicas []int) bool {
	seen := make(map[int]struct{}, len(replicas))
	for _, id := range replicas {
		gi, ok := p.nodeIndex[id]
		if !ok {
			return false
		}
		ri := p.nodeRack[gi]
		if _, dup := seen[ri]; dup {
			return false
		}
		seen[ri] = struct{}{}
	}
	return true
}

// Balanced 判断各机架副本数是否至多相差 1（含零配额机架）。
func (p *Placer) Balanced(replicas []int) bool {
	counts := map[int]int{}
	for _, id := range replicas {
		gi, ok := p.nodeIndex[id]
		if !ok {
			return false
		}
		counts[p.nodeRack[gi]]++
	}
	min, max := len(replicas), 0
	for ri := range p.racks {
		c := counts[ri]
		if c < min {
			min = c
		}
		if c > max {
			max = c
		}
	}
	return max-min <= 1
}

// LostOnRackFailure 统计指定机架断电后完全丢失的 key 数：
// 仅当某 key 的全部副本都落在该机时才计为丢失。
func (p *Placer) LostOnRackFailure(placed map[uint64][]int, rack string) int {
	ri := sort.SearchStrings(p.racks, rack)
	if ri >= len(p.racks) || p.racks[ri] != rack {
		return len(placed)
	}
	lost := 0
	for _, reps := range placed {
		allHere := true
		for _, id := range reps {
			if p.nodeRack[p.nodeIndex[id]] != ri {
				allHere = false
				break
			}
		}
		if allHere {
			lost++
		}
	}
	return lost
}

// Load 返回某节点已承载的副本数。
func (p *Placer) Load(nodeID int) (uint64, bool) {
	gi, ok := p.nodeIndex[nodeID]
	if !ok {
		return 0, false
	}
	return p.loads[gi].Load(), true
}

// RackCount 返回机架数。
func (p *Placer) RackCount() int { return len(p.racks) }

// NodeCount 返回节点数。
func (p *Placer) NodeCount() int { return len(p.nodes) }

// SizeBytes 估算放置器常驻内存的字节数（含拓扑、索引与负载计数）。
func (p *Placer) SizeBytes() int {
	n := len(p.nodes)
	s := int(unsafe.Sizeof(Placer{}))
	s += cap(p.racks) * int(unsafe.Sizeof(""))
	for _, r := range p.racks {
		s += len(r)
	}
	s += cap(p.rackNodes) * int(unsafe.Sizeof([]int{}))
	for _, ids := range p.rackNodes {
		s += cap(ids) * int(unsafe.Sizeof(0))
	}
	s += cap(p.nodes)*int(unsafe.Sizeof(0)) + cap(p.nodeRack)*int(unsafe.Sizeof(0))
	s += cap(p.loads) * int(unsafe.Sizeof(atomic.Uint64{}))
	s += n * 48 // nodeIndex 哈希表的保守摊销估计
	return s
}

// splitmix64 风格的整数混合，零分配、纯函数。
func mix64(z uint64) uint64 {
	z += 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

const (
	nodeSalt = 1 << 32
	rackSalt = 1 << 33
)

// rackRoundScore 让分配轮次参与哈希：同一轮内按机架得分排序，
// 不同轮序不同，保证首轮每个机架至多被选一次。
func rackRoundScore(key uint64, i, round int) uint64 {
	return mix64(mix64(key) ^ mix64(rackSalt+uint64(round)*97+uint64(i)+1))
}

func nodeScore(key uint64, globalIdx int) uint64 {
	return mix64(mix64(key) ^ mix64(nodeSalt+uint64(globalIdx)+1))
}
