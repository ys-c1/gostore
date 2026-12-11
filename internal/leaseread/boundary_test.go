package leaseread

import (
	"testing"
	"time"
)

// 验收项：有效期正好剩 0 毫秒（now == Until）这一边界上不退化。
// 严格语义是“左闭右开”的有效区间 [0, Until)：截止前 1 纳秒仍可读，
// 恰好到点立即过期，任何 +1ms 宽限都属于缺陷。
func TestBoundaryExactlyZeroRemaining(t *testing.T) {
	const until int64 = 1_000_000_000 // 任意绝对纳秒刻度

	nsCases := []struct {
		name       string
		until, now int64
		want       bool
	}{
		{"截止前1纳秒_还剩1ns", until, until - 1, true},
		{"正好截止_剩0ns", until, until, false},
		{"截止后1纳秒", until, until + 1, false},
		{"截止后1毫秒", until, until + int64(time.Millisecond), false},
		{"截止时刻非法为0_当前也为0", 0, 0, false},
		{"截止时刻为负", -1, 0, false},
	}
	for _, tc := range nsCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ValidAtNS(tc.until, tc.now); got != tc.want {
				t.Fatalf("ValidAtNS(until=%d, now=%d)=%v，want %v", tc.until, tc.now, got, tc.want)
			}
			if left := RemainingNS(tc.until, tc.now); (tc.want && left != 1) || (!tc.want && left != 0) {
				t.Fatalf("RemainingNS(until=%d, now=%d)=%d，与判定 %v 不一致", tc.until, tc.now, left, tc.want)
			}
		})
	}

	// 毫秒口径：UntilMS=1000 时，nowMS=1000 就是“正好剩 0 毫秒”。
	l := Lease{UntilMS: 1000, Leader: 1}
	msCases := []struct {
		now  int
		want bool
	}{
		{999, true},
		{1000, false}, // 边界点：历史上的事故正是在这里还放行
		{1001, false},
	}
	for _, tc := range msCases {
		if got := Readable(l, tc.now); got != tc.want {
			t.Fatalf("Readable(Lease{UntilMS:1000}, nowMS=%d)=%v，want %v", tc.now, got, tc.want)
		}
	}
	if left := RemainingNS(MSToNS(1000), MSToNS(1000)); left != 0 {
		t.Fatalf("毫秒边界剩余应为 0，实际 %d ns", left)
	}
	if left := RemainingNS(MSToNS(1000), MSToNS(999)); left != int64(time.Millisecond) {
		t.Fatalf("999ms 时剩余应为 1ms，实际 %d ns", left)
	}
}

// 缓存闸门在精确边界上必须关闭；ReadAt 在边界必须回源并得到删除态。
func TestCacheGateClosesAtExactBoundary(t *testing.T) {
	src := newMemSource()
	fc := NewFixedClock(0)
	c := NewLocalCache(src, WithClock(fc))
	const D int64 = 1_000_000_000

	if !c.PutAt("key", "old-value", 1, D) {
		t.Fatal("PutAt 写入被意外拒绝")
	}

	if v, _, ok := c.LocalReadAt("key", D-1); !ok || v != "old-value" {
		t.Fatalf("截止前 1ns 应命中本地缓存，got value=%q ok=%v", v, ok)
	}
	if _, _, ok := c.LocalReadAt("key", D); ok {
		t.Fatal("now==Until（剩 0）时本地闸门仍放行，边界退化")
	}
	if _, _, ok := c.LocalReadAt("key", D+1); ok {
		t.Fatal("过期后本地闸门仍放行")
	}

	// 权威侧在边界前已删除；边界读必须回源，不能返回缓存旧值。
	src.Delete("key", 2)
	r, err := c.ReadAt("key", D)
	if err != nil {
		t.Fatalf("ReadAt 返回错误: %v", err)
	}
	if r.Local {
		t.Fatal("边界读不应走本地路径")
	}
	if !r.Deleted || r.Value != "" {
		t.Fatalf("边界读应得到删除态且无旧值，got %+v", r)
	}
}

// 真实时钟端到端冒烟：2ms 有效期过后读一个源侧已删除的键，
// 必须走回源并返回删除态（确定性边界由上面的固定时钟用例保证）。
func TestRealClockExpiryFallsBackToSource(t *testing.T) {
	src := newMemSource()
	src.Put("k", "v1", 1)
	src.Delete("k", 2)

	c := NewLocalCache(src, WithTTL(2*time.Millisecond))
	deadline := time.Now().UnixNano() + 3_000_000
	c.PutAt("k", "cached-old", 1, deadline)

	time.Sleep(8 * time.Millisecond)
	now := time.Now().UnixNano()
	if now < deadline {
		t.Skip("调度异常：等待 8ms 后仍未过 3ms 截止")
	}
	if _, _, ok := c.LocalReadAt("k", now); ok {
		t.Fatal("真实时钟下过期后仍命中本地闸门")
	}
	r, err := c.Read("k")
	if err != nil {
		t.Fatalf("Read 错误: %v", err)
	}
	if r.Value != "" || !r.Deleted || r.Local {
		t.Fatalf("过期回源后应返回删除态，got %+v", r)
	}
}
