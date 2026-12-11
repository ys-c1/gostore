// Package route 做一致性哈希路由与迁移判定。
//
// 路由采用 rendezvous（最高随机权重）哈希：键的归属只由键和节点标识
// 共同决定，与节点总数无关。增加或删除一个节点时，只有恰好在该节点上
// 得分最高的键会迁移，期望迁移比例为 1/(N+1)，而不是取模哈希的
// N/(N+1)。同一份键集合在任何进程、任何时刻都会得到相同的归属。
package route

// 哈希常量：FNV-1a 64 位与 splitmix64 的混合常数。
const (
	offset64 = 14695981039346656037
	prime64  = 1099511628211
	nodeSalt = 0x9e3779b97f4a7c15
)

// Hash 返回键的稳定哈希。
func Hash(key string) uint32 {
	return uint32(hash64(key) >> 32)
}

// hash64 计算键的 FNV-1a 64 位哈希。
func hash64(key string) uint64 {
	h := uint64(offset64)
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}
	return h
}

// mix 是 splitmix64 的收尾混合，保证相邻节点标识的得分充分打散。
func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// score 计算键在节点 node 上的伪随机权重。
func score(h uint64, node int) uint64 {
	return mix(h ^ (uint64(node)+1)*nodeSalt)
}

// Owner 返回键归属的节点下标；节点数非法时返回 -1。
//
// 每个节点独立计算权重，取权重最大者；权重相同时取下标较小者，
// 因此结果完全确定。计算过程不分配内存，可并发调用。
func Owner(key string, nodes int) int {
	if nodes <= 0 {
		return -1
	}
	h := mix(hash64(key))
	best := 0
	bestScore := score(h, 0)
	for n := 1; n < nodes; n++ {
		if s := score(h, n); s > bestScore {
			best, bestScore = n, s
		}
	}
	return best
}

// Moved 判断键在节点数变化后是否迁移。
func Moved(key string, before, after int) bool {
	if before <= 0 || after <= 0 {
		return false
	}
	return Owner(key, before) != Owner(key, after)
}

// Router 持有固定的节点数，用于高频路由。
//
// Router 创建后不再修改，可被多个 goroutine 并发读取。
type Router struct {
	nodes int
}

// New 创建一个面向 nodes 个节点的路由器。
func New(nodes int) *Router {
	if nodes < 0 {
		nodes = 0
	}
	return &Router{nodes: nodes}
}

// Nodes 返回路由器当前的节点数。
func (r *Router) Nodes() int {
	if r == nil {
		return 0
	}
	return r.nodes
}

// Owner 返回键归属的节点下标。
func (r *Router) Owner(key string) int {
	if r == nil {
		return -1
	}
	return Owner(key, r.nodes)
}

// Moved 判断键在路由器节点数变化后是否迁移。
func (r *Router) Moved(key string, after int) bool {
	if r == nil {
		return false
	}
	return Moved(key, r.nodes, after)
}
