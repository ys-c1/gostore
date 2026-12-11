// Package hint 做提示移交与补送时限。
//
// 目标节点离线期间，写入不直接丢弃，而是记成一条 Hint；等目标恢复后再
// 由补送引擎投递给它。本包分两层能力：
//
//   - Expired / Pending：无状态的时限判定纯函数（既有调用方继续使用）；
//   - Queue / Replay（见 queue.go、replay.go）：真正运行的提示缓冲与补送
//     引擎，有界、并发安全。
//
// 时限口径（两层完全一致）：TTL 从每条写自己的写入时刻 AtMs 起算，
// nowMs-AtMs >= ttlMs 即过期；nowMs == AtMs+ttlMs 的精确边界已经过期，
// 不保留任何“最后一毫秒”的宽限。ttlMs 非正时一律判过期。
//
// 关键不变量：AtMs 一旦记录就不再改变——入队、容量满重试、补送失败回滚
// 都不会重新给它打时间戳。事故正是“节点回来时统一重打时间戳/统一按恢复
// 时刻判定”，使离线期间写入的 1200 条提示在恢复瞬间集体过期。
package hint

// Hint 是一条待补送的写。AtMs 是该写实际发生的毫秒时刻，也是 TTL 的起算点。
type Hint struct {
	Key    string
	Target int
	AtMs   int
}

// Expired 判断是否超过补送时限。
//
// 边界严格：nowMs-AtMs == ttlMs（剩余正好 0 毫秒）即过期。ttlMs<=0 时
// 时限不存在，一律判过期。
func Expired(h Hint, nowMs, ttlMs int) bool {
	if ttlMs <= 0 {
		return true
	}
	return nowMs-h.AtMs >= ttlMs
}

// Pending 返回未过期的提示数。
func Pending(hs []Hint, nowMs, ttlMs int) int {
	n := 0
	for _, h := range hs {
		if !Expired(h, nowMs, ttlMs) {
			n++
		}
	}
	return n
}

// Remaining 返回该提示距离过期还剩的毫秒数；已过期返回 0。
func Remaining(h Hint, nowMs, ttlMs int) int {
	if Expired(h, nowMs, ttlMs) {
		return 0
	}
	return ttlMs - (nowMs - h.AtMs)
}

// ExpiresAt 返回该提示的过期时刻（AtMs+ttlMs）；ttlMs 非正返回 AtMs。
func ExpiresAt(h Hint, ttlMs int) int {
	if ttlMs <= 0 {
		return h.AtMs
	}
	return h.AtMs + ttlMs
}

// Live 是 Expired 的取反，便于在条件表达式里读。
func Live(h Hint, nowMs, ttlMs int) bool { return !Expired(h, nowMs, ttlMs) }
