package compat

import (
	"errors"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCompat(t *testing.T) {
	a := Version{Major: 2, Minor: 5}
	b := Version{Major: 2, Minor: 1}
	if !Compatible(a, b) {
		t.Fatal("同主版本应兼容")
	}
	v, ok := Negotiate(a, b)
	if !ok || v.Minor != 1 {
		t.Fatalf("应取低版本：%+v %v", v, ok)
	}
	if Compatible(a, Version{Major: 3, Minor: 1}) {
		t.Fatal("异主版本不应兼容")
	}
	if Compatible(Version{}, b) {
		t.Fatal("非法版本不应兼容")
	}
}

// TestMajorMismatchRejected 验收点：主版本不同即拒绝。
// 覆盖滚动升级的典型组合：2.x 与 3.x 任意次版本搭配都必须拒绝，
// 协商结果不得产生任何混合协议（例如 2.5）。
func TestMajorMismatchRejected(t *testing.T) {
	cases := []struct {
		a, b Version
	}{
		{Version{2, 5}, Version{3, 0}},
		{Version{3, 0}, Version{2, 5}},
		{Version{2, 0}, Version{3, 9}},
		{Version{1, 9}, Version{2, 0}},
		{Version{10, 0}, Version{2, 5}},
		{Version{2, 5}, Version{0, 5}},
		{Version{2, 5}, Version{-1, 5}},
	}
	for _, c := range cases {
		if Compatible(c.a, c.b) {
			t.Errorf("%s 与 %s 主版本不同却判定兼容", c.a, c.b)
		}
		got, ok := Negotiate(c.a, c.b)
		if ok {
			t.Errorf("%s 与 %s 协商不应成功，得到 %s", c.a, c.b, got)
		}
		if got != (Version{}) {
			t.Errorf("协商失败必须返回零值版本，得到 %+v", got)
		}
		hs := Handshake(c.a, c.b)
		if hs.OK || hs.Agreed != (Version{}) {
			t.Errorf("握手必须失败且 Agreed 为零值，得到 %+v", hs)
		}
	}
}

// TestSameMajorBoundary 验收点：主版本恰好相同这一边界上不退化。
func TestSameMajorBoundary(t *testing.T) {
	// 同主版本、同等次版本：协商结果就是自身。
	v25 := Version{2, 5}
	got, ok := Negotiate(v25, v25)
	if !ok || got != v25 {
		t.Fatalf("相同版本协商应返回自身，得到 %+v ok=%v", got, ok)
	}
	// 同主版本、次版本一高一低：取低次版本，主版本保持不变。
	low := Version{2, 1}
	got, ok = Negotiate(v25, low)
	if !ok || got != low {
		t.Fatalf("同主版本应取低次版本，得到 %+v ok=%v", got, ok)
	}
	// 次版本为 0 的边界。
	v20 := Version{2, 0}
	got, ok = Negotiate(v25, v20)
	if !ok || got != v20 {
		t.Fatalf("次版本 0 边界协商错误，得到 %+v ok=%v", got, ok)
	}
	// 较大的主版本号在相等时同样必须互通（不能写成 <=2 之类的上限判断）。
	v99 := Version{99, 3}
	v99low := Version{99, 2}
	if !Compatible(v99, v99low) {
		t.Fatal("大同主版本号也应兼容")
	}
	got, ok = Negotiate(v99, v99low)
	if !ok || got != v99low {
		t.Fatalf("大同主版本号协商错误，得到 %+v ok=%v", got, ok)
	}
}

// TestInvalidVersions 守住非法输入：零值、负值、负次版本都不能参与协商。
func TestInvalidVersions(t *testing.T) {
	invalid := []Version{
		{},
		{Major: 0, Minor: 1},
		{Major: -1, Minor: 0},
		{Major: 2, Minor: -1},
	}
	good := Version{2, 5}
	for _, bad := range invalid {
		if Compatible(bad, good) || Compatible(good, bad) || Compatible(bad, bad) {
			t.Errorf("非法版本 %+v 不应判定兼容", bad)
		}
		if _, ok := Negotiate(bad, good); ok {
			t.Errorf("非法版本 %+v 不应协商成功", bad)
		}
	}
}

// TestParseVersion 覆盖握手报文里 "主.次" 字符串的解析。
func TestParseVersion(t *testing.T) {
	ok := map[string]Version{
		"2.5":  {2, 5},
		"1.0":  {1, 0},
		"10.2": {10, 2},
	}
	for s, want := range ok {
		got, err := ParseVersion(s)
		if err != nil || got != want {
			t.Errorf("ParseVersion(%q) = %+v, %v，期望 %+v", s, got, err, want)
		}
		if got.String() != s {
			t.Errorf("往返不一致：ParseVersion(%q).String() = %q", s, got.String())
		}
	}
	bad := []string{"", "2", ".5", "2.", "2.5.1", "x.5", "2.x", "-1.0", "0.0", "2.-1", " 2.5", "2.5 "}
	for _, s := range bad {
		if v, err := ParseVersion(s); err == nil {
			t.Errorf("ParseVersion(%q) 应失败，却得到 %+v", s, v)
		}
	}
}

// TestHandshakeResult 校验握手结果结构与无状态语义。
func TestHandshakeResult(t *testing.T) {
	local := Version{2, 5}
	remote := Version{2, 1}
	hs := Handshake(local, remote)
	if !hs.OK || hs.Local != local || hs.Remote != remote || hs.Agreed != (Version{2, 1}) {
		t.Fatalf("握手结果错误：%+v", hs)
	}
	h, err := NewHandshaker(local)
	if err != nil || h.Local() != local {
		t.Fatalf("NewHandshaker 失败：%+v err=%v", h, err)
	}
	hs2 := h.Handshake(remote)
	if hs2 != hs {
		t.Fatalf("Handshaker 与包级握手结果应一致：%+v vs %+v", hs2, hs)
	}
	// 跨主版本握手必须失败。
	if h.Handshake(Version{3, 0}).OK {
		t.Fatal("跨主版本握手不应成功")
	}
	if _, err := NewHandshaker(Version{}); err == nil {
		t.Fatal("非法本地版本应构造失败")
	} else {
		var ve *versionError
		if !errors.As(err, &ve) {
			t.Fatalf("应返回 versionError，得到 %T", err)
		}
	}
}

// TestConcurrentHandshake 验收点：并发握手观测到的版本一致。
// 在 -race 下运行；同主版本对必须 0 次失败，跨主版本对必须 0 次成功。
func TestConcurrentHandshake(t *testing.T) {
	const goroutines = 64
	const iterations = 2000

	h, err := NewHandshaker(Version{2, 5})
	if err != nil {
		t.Fatal(err)
	}
	sameRemote := Version{2, 1}
	diffRemote := Version{3, 0}
	wantAgreed := Version{2, 1}

	var sameReject, diffAccept int64
	var mismatch int64
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				// 交替打两类握手，制造同主/跨主版本的并发竞争面。
				if (seed+i)%2 == 0 {
					hs := h.Handshake(sameRemote)
					if !hs.OK {
						atomic.AddInt64(&sameReject, 1)
						continue
					}
					if hs.Agreed != wantAgreed {
						atomic.AddInt64(&mismatch, 1)
					}
				} else {
					hs := h.Handshake(diffRemote)
					if hs.OK {
						atomic.AddInt64(&diffAccept, 1)
					}
				}
			}
		}(g)
	}
	wg.Wait()

	// 协商失败为 0：同主版本对不允许出现任何一次拒绝。
	if got := atomic.LoadInt64(&sameReject); got != 0 {
		t.Errorf("同主版本握手出现 %d 次失败，期望 0", got)
	}
	// 跨主版本对不允许出现任何一次成功（杜绝 2.x/3.x 协商出 2.5 的事故）。
	if got := atomic.LoadInt64(&diffAccept); got != 0 {
		t.Errorf("跨主版本握手出现 %d 次成功，期望 0", got)
	}
	if got := atomic.LoadInt64(&mismatch); got != 0 {
		t.Errorf("并发下协商版本出现 %d 次不一致", got)
	}
}

// TestNegotiationZeroAlloc 验收点：常驻内存 8MB 以内。
// 协商路径零堆分配是该预算的硬保证：不分配即无 GC 压力、无常驻增长。
func TestNegotiationZeroAlloc(t *testing.T) {
	a := Version{2, 5}
	b := Version{2, 1}
	if allocs := testing.AllocsPerRun(1000, func() {
		_, _ = Negotiate(a, b)
		_ = Compatible(a, b)
		_ = Handshake(a, b)
	}); allocs != 0 {
		t.Fatalf("协商路径每次运行分配 %v 次，期望 0", allocs)
	}
	h, _ := NewHandshaker(a)
	if allocs := testing.AllocsPerRun(1000, func() {
		_ = h.Handshake(b)
	}); allocs != 0 {
		t.Fatalf("Handshaker 每次握手分配 %v 次，期望 0", allocs)
	}

	// 再从运行时堆侧验证包本身的常驻足迹远低于 8MB。
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	const budget = 8 << 20
	if ms.HeapAlloc > budget {
		t.Fatalf("堆占用 %d 字节超过 8MB 预算", ms.HeapAlloc)
	}
	// 协商本身不得让堆增长。
	before := ms.HeapAlloc
	for i := 0; i < 100000; i++ {
		_ = h.Handshake(b)
	}
	runtime.GC()
	runtime.ReadMemStats(&ms)
	if ms.HeapAlloc > before+(budget/16) {
		t.Fatalf("10 万次握手后堆增长超限：%d -> %d", before, ms.HeapAlloc)
	}
}

// BenchmarkHandshake 验收点：单次协商开销 0.05ms（50µs）以内。
func BenchmarkHandshake(b *testing.B) {
	h, _ := NewHandshaker(Version{2, 5})
	remote := Version{2, 1}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = h.Handshake(remote)
	}
}

// BenchmarkNegotiate 同时度量包级函数的纯计算开销。
func BenchmarkNegotiate(b *testing.B) {
	a := Version{2, 5}
	remote := Version{2, 1}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = Negotiate(a, remote)
	}
}

// TestBenchmarkBudget 把 0.05ms 预算做成可在普通测试中失败的断言，
// 预算放宽 4 倍留 CI 抖动余量，真实耗时通常在数十纳秒量级。
func TestBenchmarkBudget(t *testing.T) {
	h, _ := NewHandshaker(Version{2, 5})
	remote := Version{2, 1}
	const budget = 50_000 * 4 // 纳秒，0.05ms 的 4 倍余量
	const n = 20000
	start := make(chan struct{})
	var wg sync.WaitGroup
	// 并发施压下再量一次，避免单 goroutine 测得过于乐观。
	for g := 0; g < runtime.GOMAXPROCS(0); g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < n; i++ {
				_ = h.Handshake(remote)
			}
		}()
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	elapsed := time.Since(begin).Nanoseconds()
	total := n * runtime.GOMAXPROCS(0)
	per := elapsed / int64(total)
	t.Logf("并发握手单次耗时 %d ns（预算 %d ns），共 %d 次", per, budget, total)
	if per > budget {
		t.Fatalf("单次协商 %d ns 超过预算 %d ns", per, budget)
	}
}

// TestStringCoverage 顺带锁定渲染行为，方便日志与报文输出。
func TestStringCoverage(t *testing.T) {
	if got := (Version{2, 5}).String(); got != "2.5" {
		t.Fatalf("String = %q", got)
	}
	if got := (Version{}).String(); got != "0.0" {
		t.Fatalf("非法版本 String = %q，期望 0.0", got)
	}
	// 与 strconv 的渲染保持一致，避免手写 itoa 出现进制错误。
	if got := (Version{Major: 123, Minor: 456}).String(); got != "123."+strconv.Itoa(456) {
		t.Fatalf("大数值渲染错误：%q", got)
	}
}
