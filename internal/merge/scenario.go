package merge

import "fmt"

// Scenario 是一次验收场景的确定性输入构造。
type Scenario struct {
	Limit      int
	ShardAKeys int
	ShardBKeys int
	Burst      int
}

// DefaultIncidentScenario 还原题面事故口径：
// 两片各 600 键，合并后合计 1200，严格超过单片上限 1000；
// 事故路径在合并后承接 300 个后续新键写入，全部被上限拒绝。
func DefaultIncidentScenario() Scenario {
	return Scenario{Limit: DefaultLimit, ShardAKeys: 600, ShardBKeys: 600, Burst: IncidentWriteBurst}
}

// BoundaryScenario 是合计恰好等于上限的边界口径：500+500=1000。
func BoundaryScenario() Scenario {
	return Scenario{Limit: DefaultLimit, ShardAKeys: 500, ShardBKeys: 500, Burst: 120}
}

// KeysFor 生成 n 个带前缀的互不相同键。
func KeysFor(prefix string, n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return keys
}

// NewIncidentManager 在生产 Manager 上播种事故两片（各 600 键）。
// 播种只约束单片自身不超上限；「合计 1200 是否可合并」交给判定层。
func NewIncidentManager(s Scenario) (*Manager, error) {
	m, err := NewManager(s.Limit)
	if err != nil {
		return nil, err
	}
	if _, err := m.SeedShardKeys(1, s.ShardAKeys, "inc-a"); err != nil {
		return nil, err
	}
	if _, err := m.SeedShardKeys(2, s.ShardBKeys, "inc-b"); err != nil {
		return nil, err
	}
	return m, nil
}

// NewBoundaryManager 播种合计恰好等于上限的两片（500+500=1000）。
func NewBoundaryManager(s Scenario) (*Manager, error) {
	return NewIncidentManager(s)
}

// NaiveMergeStore 忠实复刻修复前的缺陷路径，仅用于事故复现对照，
// 不是生产实现，也不参与任何正确路径的计数：
//
//   - MergeUnchecked 不做上限判定，把 B 片的键直接并进 A 片，
//     于是得到一个持有 1200 键、上限却是 1000 的超限分片；
//   - Write 仍按「单片键数达到 limit 就拒绝新键」的旧守卫执行，
//     因此合并后的 300 个后续新键写入会全部失败。
//
// 该模型单 goroutine 使用（验收驱动/测试在串行事故复现段调用）。
type NaiveMergeStore struct {
	limit int
	a     map[string]struct{}
	b     map[string]struct{}

	merged        bool
	combinedAfter int

	Writes        int64
	WriteFailures int64
	WriteSuccess  int64
}

// NewNaiveMergeStore 构造一个与事故相同初始形状的朴素存储。
func NewNaiveMergeStore(limit, aKeys, bKeys int) *NaiveMergeStore {
	return &NaiveMergeStore{
		limit: limit,
		a:     setFromKeys(KeysFor("naive-a", aKeys)),
		b:     setFromKeys(KeysFor("naive-b", bKeys)),
	}
}

func setFromKeys(keys []string) map[string]struct{} {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return m
}

// MergeUnchecked 执行缺陷合并：无视合计上限，返回合并后键总数。
func (n *NaiveMergeStore) MergeUnchecked() int {
	for k := range n.b {
		n.a[k] = struct{}{}
	}
	n.merged = true
	n.combinedAfter = len(n.a)
	return n.combinedAfter
}

// MergedCount 返回缺陷合并后 A 片的键数。
func (n *NaiveMergeStore) MergedCount() int { return n.combinedAfter }

// Write 模拟旧写入守卫：新键在分片已达上限时被拒绝并计数；
// 已存在键的重复写总是成功（覆盖语义）。
func (n *NaiveMergeStore) Write(key string) bool {
	n.Writes++
	if _, exists := n.a[key]; exists {
		n.a[key] = struct{}{}
		n.WriteSuccess++
		return true
	}
	if len(n.a) >= n.limit {
		n.WriteFailures++
		return false
	}
	n.a[key] = struct{}{}
	n.WriteSuccess++
	return true
}
