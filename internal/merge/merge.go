// Package merge 做分片合并判定与合并编排。
//
// 核心不变量：两片键数之和只有在「不超过单片上限 limit」时才允许合并，
// 边界上恰好等于 limit（a.Keys+b.Keys == limit）属于合法合并，必须放行；
// 任何超过上限的组合（如 600+600=1200 > 1000）一律拒绝。
package merge

// Shard 是一个分片的判定视图：ID 与当前键总数。
type Shard struct {
	ID   int
	Keys int
}

// 合并判定结论原因码，供验收驱动与审计日志区分拒绝路径。
const (
	ReasonOK           = "eligible"            // 合计未超上限，允许合并
	ReasonLimitInvalid = "limit_invalid"       // 上限非正数，判定不可用
	ReasonSameShard    = "same_shard"          // 两个视图指向同一分片
	ReasonNegativeKeys = "negative_keys"       // 键数为负，输入非法
	ReasonOverLimit    = "combined_over_limit" // 合计严格大于上限，禁止合并
	ReasonShardMissing = "shard_missing"       // 待合并分片不存在
)

// Decision 是一次合并判定的完整结果。
type Decision struct {
	// Merge 为 true 表示可以合并。
	Merge bool `json:"merge"`
	// Combined 是两片键数之和。
	Combined int `json:"combined"`
	// Limit 是单片键数上限。
	Limit int `json:"limit"`
	// Reason 是判定原因码。
	Reason string `json:"reason"`
}

// Evaluate 给出两片是否应合并的完整判定。
//
// 判定是纯整数运算，不触碰锁与地图，单次耗时在纳秒量级，
// 是题面「合并判定 0.05 毫秒以内」门限的被测入口。
func Evaluate(a, b Shard, limit int) Decision {
	d := Decision{Limit: limit, Combined: a.Keys + b.Keys}
	switch {
	case limit <= 0:
		d.Reason = ReasonLimitInvalid
	case a.ID == b.ID:
		d.Reason = ReasonSameShard
	case a.Keys < 0 || b.Keys < 0:
		d.Reason = ReasonNegativeKeys
	case d.Combined > limit:
		// 注意是严格大于：合计恰好等于上限时仍可合并（边界不退化）。
		d.Reason = ReasonOverLimit
	default:
		d.Merge = true
		d.Reason = ReasonOK
	}
	return d
}

// ShouldMerge 判断两片是否应合并：合计不超过单片上限。
// 这是保留给既有调用方与测试的精简入口，语义与 Evaluate 完全一致。
func ShouldMerge(a, b Shard, limit int) bool {
	return Evaluate(a, b, limit).Merge
}

// Result 返回合并后的键数。
func Result(a, b Shard) int { return a.Keys + b.Keys }
