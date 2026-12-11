package merge

import (
	"sort"
	"time"
)

// LatencyStats 是一组逐次决策耗时的分位统计，单位纳秒。
type LatencyStats struct {
	Samples int     `json:"samples"`
	MinNs   int64   `json:"minNs"`
	P50Ns   int64   `json:"p50Ns"`
	P95Ns   int64   `json:"p95Ns"`
	P99Ns   int64   `json:"p99Ns"`
	MaxNs   int64   `json:"maxNs"`
	MeanNs  float64 `json:"meanNs"`
}

// Percentile 返回有序样本的 q 分位数（q∈[0,1]），采用最近秩法。
func Percentile(sorted []int64, q float64) int64 {
	if len(sorted) == 0 {
		return 0
	}
	if q <= 0 {
		return sorted[0]
	}
	if q >= 1 {
		return sorted[len(sorted)-1]
	}
	idx := int(float64(len(sorted)-1)*q + 0.5)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// MeasureLatency 对 op 做 n 次逐次计时并返回分位统计。
// 计时区间只包住 op 本身（外加两次 time.Now 读取的固定开销）；
// 调用方应让 op 真正执行合并判定并消费结果，避免被编译器优化掉。
func MeasureLatency(n int, op func()) LatencyStats {
	samples := make([]int64, n)
	var sum int64
	for i := 0; i < n; i++ {
		start := time.Now()
		op()
		d := time.Since(start).Nanoseconds()
		samples[i] = d
		sum += d
	}
	sorted := append([]int64(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return LatencyStats{
		Samples: n,
		MinNs:   sorted[0],
		P50Ns:   Percentile(sorted, 0.50),
		P95Ns:   Percentile(sorted, 0.95),
		P99Ns:   Percentile(sorted, 0.99),
		MaxNs:   sorted[n-1],
		MeanNs:  float64(sum) / float64(n),
	}
}

// MeasureBatchLatency 把 n 次 op 放在同一个计时区间里，返回单次平均纳秒。
// 它对应验收口径里「一次合并判定的摊销耗时」，避免逐次 time.Now 的
// 采样开销抬高读数。
func MeasureBatchLatency(n int, op func()) float64 {
	start := time.Now()
	for i := 0; i < n; i++ {
		op()
	}
	return float64(time.Since(start).Nanoseconds()) / float64(n)
}
