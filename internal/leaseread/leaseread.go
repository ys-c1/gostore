// Package leaseread 做租约读与有效期校验。
package leaseread

// Lease 是读租约。
type Lease struct {
	UntilMS int
	Leader  int
}

// Readable 判断能否本地读。
func Readable(l Lease, nowMS int) bool {
	if l.UntilMS <= 0 {
		return false
	}
	return nowMS < l.UntilMS
}

// Extend 延长租约。
func Extend(l Lease, nowMS, ttlMS int) Lease {
	if ttlMS <= 0 {
		return Lease{}
	}
	return Lease{UntilMS: nowMS + ttlMS, Leader: l.Leader}
}
