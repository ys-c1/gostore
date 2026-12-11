// Package leaderlease 做领导租约与降级判定。
package leaderlease

// Lease 是租约状态。
type Lease struct {
	UntilMS int
	Renewed int
}

// Valid 判断租约是否有效。
func (l Lease) Valid(nowMS int) bool { return nowMS < l.UntilMS }

// Renew 续约，返回新的到期时间。
func Renew(nowMS, ttlMS int) Lease {
	if ttlMS <= 0 {
		return Lease{}
	}
	return Lease{UntilMS: nowMS + ttlMS, Renewed: 1}
}

// Fencing 判断旧领导是否仍可能写：租约未过期。
func Fencing(l Lease, nowMS int) bool { return !l.Valid(nowMS) }
