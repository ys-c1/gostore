// Package leaseread 做租约读与有效期校验。
//
// 本地读能否命中缓存，只取决于一条严格的截止时刻比较：
//
//	now < until  => 仍在有效期内，允许走本地读；
//	now == until => 有效期正好剩 0 毫秒，立即过期，必须回源；
//	now > until  => 已过期，必须回源。
//
// 边界上不允许任何“最后 1 毫秒宽限”（例如 now <= until+1ms、
// nowMS+1 < UntilMS 之类的余量写法）。那样会在截止边界窗口内继续
// 返回缓存旧值，使权威侧已经删除的键被业务读到、表现为数据复活。
package leaseread

import "time"

// Lease 是读租约。UntilMS 是有效期截止的 Unix 毫秒时刻，
// 有效区间为 [0, UntilMS)：UntilMS 这一毫秒刻度本身已经到期。
type Lease struct {
	UntilMS int
	Leader  int
}

// Readable 判断能否本地读。边界严格：nowMS == l.UntilMS（剩余 0 毫秒）
// 即返回 false，不存在最后 1 毫秒的宽限。
func Readable(l Lease, nowMS int) bool {
	if l.UntilMS <= 0 {
		return false
	}
	return nowMS < l.UntilMS
}

// ValidAtMS 是 Readable 的方法形式，语义完全一致。
func (l Lease) ValidAtMS(nowMS int) bool { return Readable(l, nowMS) }

// Extend 延长租约。ttlMS 非正时返回零值租约。
func Extend(l Lease, nowMS, ttlMS int) Lease {
	if ttlMS <= 0 {
		return Lease{}
	}
	return Lease{UntilMS: nowMS + ttlMS, Leader: l.Leader}
}

// ValidAtNS 是纳秒精度的有效期判断，也是本地缓存热路径使用的判据。
// 单次调用只有一次整数比较、不分配内存，耗时在纳秒量级。
// 同样是严格上界：nowNS == untilNS（剩余正好 0）返回 false。
func ValidAtNS(untilNS, nowNS int64) bool { return nowNS < untilNS }

// RemainingNS 返回剩余有效纳秒数；截止时刻非法或已经到期时返回 0，
// 不返回负值，便于调用方直接做“还剩多少”的观测。
func RemainingNS(untilNS, nowNS int64) int64 {
	if untilNS <= 0 || nowNS >= untilNS {
		return 0
	}
	return untilNS - nowNS
}

// Millisecond 是一毫秒对应的纳秒数，供毫秒/纳秒刻度换算使用。
const Millisecond int64 = int64(time.Millisecond)

// MSToNS 把 Unix 毫秒刻度换算成纳秒时刻（整数乘法，无浮点误差）。
func MSToNS(ms int) int64 { return int64(ms) * Millisecond }
