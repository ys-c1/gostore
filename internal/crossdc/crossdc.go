// Package crossdc 做跨地域复制延迟与滞后判定。
package crossdc

import "fmt"

// 验收口径阈值（题目给定）：滞后 1 秒以内、积压 1000 条以内。
const (
	LagLimitMs     = 1000 // 复制滞后上限（毫秒）
	PendingLimit   = 1000 // 复制积压上限（条数）
	MaxSampleAgeMs = 1500 // 滞后采样的最大允许年龄；超时视为监控/链路停滞
)

// Stat 是一次跨域复制统计。
type Stat struct {
	LagMs   int
	Pending int
}

// Healthy 判断是否健康：滞后与积压都在阈值内。
// 阈值非法时 fail-closed 返回 false，避免把未配置的监控当成健康。
func Healthy(s Stat, lagLimit, pendingLimit int) bool {
	if lagLimit <= 0 || pendingLimit <= 0 {
		return false
	}
	return s.LagMs <= lagLimit && s.Pending <= pendingLimit
}

// Catchup 估算追平秒数。
func Catchup(s Stat, perSec int) int {
	if perSec <= 0 || s.Pending <= 0 {
		return 0
	}
	return (s.Pending + perSec - 1) / perSec
}

// Status 是跨域复制的健康状态。
type Status int

const (
	// StatusHealthy 滞后、积压、采样新鲜度全部在限内。
	StatusHealthy Status = iota
	// StatusUnhealthy 任一硬指标越线、采样陈旧或阈值非法。
	StatusUnhealthy
)

// String 返回状态的中文表示，用于日志与验收报告。
func (s Status) String() string {
	switch s {
	case StatusHealthy:
		return "healthy"
	case StatusUnhealthy:
		return "unhealthy"
	default:
		return "unknown"
	}
}

// Verdict 是一次健康裁决的完整结果。
type Verdict struct {
	Status      Status
	LagMs       int
	Pending     int
	SampleAgeMs int64
	Stale       bool
	Reasons     []string
}

// OK 等价于 Status == StatusHealthy。
func (v Verdict) OK() bool { return v.Status == StatusHealthy }

// Evaluate 是跨域健康判定的唯一口径，供复制引擎与切换协调器共同调用，
// 避免“监控里有一套阈值、切换时另一套阈值”。
//
// 判定顺序（全部 fail-closed）：
//  1. 阈值非正 -> 不健康；
//  2. 采样年龄超过 maxStaleMs -> 不健康。网络中断或监控停摆时，
//     旧实现会继续沿用最后一份“健康”快照，事故中 8s/12000 仍判健康
//     的一部分根因就在这里；
//  3. LagMs > lagLimit 或 Pending > pendingLimit -> 不健康；
//  4. 其余才是健康。边界值（恰好等于阈值）按验收“以内”的口径放行。
func Evaluate(s Stat, nowMs, sampleAtMs int64, lagLimit, pendingLimit int, maxStaleMs int64) Verdict {
	v := Verdict{
		LagMs:       s.LagMs,
		Pending:     s.Pending,
		SampleAgeMs: nowMs - sampleAtMs,
	}
	if lagLimit <= 0 || pendingLimit <= 0 {
		v.Status = StatusUnhealthy
		v.Reasons = append(v.Reasons, fmt.Sprintf("阈值非法 lagLimit=%d pendingLimit=%d，按不健康处理", lagLimit, pendingLimit))
		return v
	}
	if maxStaleMs > 0 && nowMs-sampleAtMs > maxStaleMs {
		v.Status = StatusUnhealthy
		v.Stale = true
		v.Reasons = append(v.Reasons, fmt.Sprintf("滞后采样已陈旧 %dms（上限 %dms），不能沿用旧结论", nowMs-sampleAtMs, maxStaleMs))
	}
	if s.LagMs > lagLimit {
		v.Status = StatusUnhealthy
		v.Reasons = append(v.Reasons, fmt.Sprintf("复制滞后 %dms 超过上限 %dms", s.LagMs, lagLimit))
	}
	if s.Pending > pendingLimit {
		v.Status = StatusUnhealthy
		v.Reasons = append(v.Reasons, fmt.Sprintf("复制积压 %d 条超过上限 %d 条", s.Pending, pendingLimit))
	}
	if v.Status != StatusUnhealthy {
		v.Status = StatusHealthy
	}
	return v
}

// EvaluateAcceptance 用题目验收阈值（1s / 1000 条 / 1.5s 新鲜度）裁决。
func EvaluateAcceptance(s Stat, nowMs, sampleAtMs int64) Verdict {
	return Evaluate(s, nowMs, sampleAtMs, LagLimitMs, PendingLimit, MaxSampleAgeMs)
}
