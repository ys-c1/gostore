// Package lagmon 做复制滞后监控与告警判定。
package lagmon

// Sample 是一次滞后采样。
type Sample struct {
	LagMs int
	At    int
}

// Breach 返回连续超过阈值的采样数。
//
// 注意：这是无状态的历史统计，只能回答“一批采样里超了几次”，
// 无法区分“一次 2 秒抖动反复出现”和“持续性故障”。
// 流式判定请使用 Monitor。
func Breach(ss []Sample, limit int) int {
	n := 0
	for _, s := range ss {
		if s.LagMs > limit {
			n++
		}
	}
	return n
}

// ShouldAlert 连续 n 次超阈值才告警。
func ShouldAlert(ss []Sample, limit, n int) bool {
	if n <= 0 {
		return false
	}
	cur := 0
	for _, s := range ss {
		if s.LagMs > limit {
			cur++
			if cur >= n {
				return true
			}
			continue
		}
		cur = 0
	}
	return false
}

// TrailingBreach 返回采样序列末尾连续超阈值的次数（当前连胜）。
// 末尾一旦出现未超阈值的采样即归零。
func TrailingBreach(ss []Sample, limit int) int {
	cur := 0
	for i := len(ss) - 1; i >= 0; i-- {
		if ss[i].LagMs > limit {
			cur++
			continue
		}
		break
	}
	return cur
}

// DetectMs 返回“连续 threshold 次超阈值才告警”对应的最坏发现时延：
// threshold 乘以采样间隔。例如 3 次 × 10 秒 = 30 秒。
func DetectMs(threshold, intervalMs int) int {
	if threshold <= 0 || intervalMs <= 0 {
		return 0
	}
	return threshold * intervalMs
}

// ChooseThreshold 在给定采样间隔与故障发现时限预算内，选择最大的连续次数阈值。
// 阈值越大越能抑制抖动，同时保证最坏发现时延不超预算。
// 例如间隔 10 秒、预算 120 秒时可取到 12；默认取 3（30 秒发现，单次抖动不告警）。
func ChooseThreshold(intervalMs, budgetMs int) int {
	if intervalMs <= 0 || budgetMs <= 0 {
		return 1
	}
	n := budgetMs / intervalMs
	if n < 1 {
		return 1
	}
	return n
}
