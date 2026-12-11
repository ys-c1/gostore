package replicate

import (
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

func leaderLog(n int) []Entry {
	es := make([]Entry, n)
	for i := range es {
		es[i] = Entry{Index: i, Data: []byte{byte(i)}}
	}
	return es
}

// 窗口是硬上限：配 5 就绝不允许出现第 6 个在途。
func TestWindowHardLimit(t *testing.T) {
	p := New(5)
	for i := 0; i < 5; i++ {
		if !p.TryAcquire() {
			t.Fatalf("第 %d 次获取应成功", i+1)
		}
	}
	if p.TryAcquire() {
		t.Fatal("窗口满后不应再获取到槽位")
	}
	if got := p.InFlight(); got != 5 {
		t.Fatalf("在途应为 5：%d", got)
	}
	p.Release()
	p.Release()
	if got := p.InFlight(); got != 3 {
		t.Fatalf("释放 2 个后在途应为 3：%d", got)
	}
	if !p.TryAcquire() || !p.TryAcquire() {
		t.Fatal("释放后应能再获取 2 个")
	}
	if p.TryAcquire() {
		t.Fatal("再次满窗口应背压")
	}
	if hw := p.HighWater(); hw != 5 {
		t.Fatalf("在途峰值应为 5：%d", hw)
	}
}

// 窗口最小为 1：New 把非法值收敛为 1，且为 1 时严格单在途。
func TestWindowOneBoundary(t *testing.T) {
	for _, max := range []int{1, 0, -3} {
		p := New(max)
		if p.Max() != 1 {
			t.Fatalf("New(%d) 窗口应收敛为 1：%d", max, p.Max())
		}
		if !p.TryAcquire() {
			t.Fatalf("New(%d) 首个槽位应可获取", max)
		}
		if p.TryAcquire() {
			t.Fatalf("New(%d) 窗口为 1 时不应有第二个在途", max)
		}
		p.Release()
		if got := p.InFlight(); got != 0 {
			t.Fatalf("释放后在途应为 0：%d", got)
		}
	}
}

// 40 个并发发送方抢窗口 5：任何观察者看到的在途数都一致且恒在
// [0,5]，全部确认后归零。
func TestConcurrentInFlightConsistency(t *testing.T) {
	p := New(5)

	// 先在主 goroutine 顶满窗口，确定性地锚定峰值。
	for i := 0; i < 5; i++ {
		if !p.TryAcquire() {
			t.Fatalf("第 %d 次获取应成功", i+1)
		}
	}
	if got := p.InFlight(); got != 5 {
		t.Fatalf("在途应为 5：%d", got)
	}
	for i := 0; i < 5; i++ {
		p.Release()
	}

	stop := make(chan struct{})
	var obsWG sync.WaitGroup
	obsWG.Add(1)
	go func() {
		defer obsWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if got := p.InFlight(); got < 0 || got > p.Max() {
					t.Errorf("观测到在途越界：%d（窗口 %d）", got, p.Max())
					return
				}
			}
		}
	}()

	var wg sync.WaitGroup
	for w := 0; w < 40; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				if p.TryAcquire() {
					p.Release()
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	obsWG.Wait()

	if got := p.InFlight(); got != 0 {
		t.Fatalf("全部确认后在途应归零：%d", got)
	}
	if hw := p.HighWater(); hw != 5 {
		t.Fatalf("在途峰值应顶满窗口 5 且不越界：%d", hw)
	}
}

// 落后 12000 条，窗口 5 并发追平，应远在 30 秒以内。
func TestCatchUpWithinDeadline(t *testing.T) {
	leader := leaderLog(12000)
	p := New(5)
	r := NewReplicator(p, 500)

	var mu sync.Mutex
	follower := make([]Entry, 0, len(leader))
	transport := func(batch []Entry) error {
		time.Sleep(time.Millisecond) // 模拟 1ms 往返
		mu.Lock()
		follower = append(follower, batch...)
		mu.Unlock()
		return nil
	}

	start := time.Now()
	pos, err := r.CatchUp(leader, 0, transport)
	el := time.Since(start)
	if err != nil {
		t.Fatalf("追平失败：%v", err)
	}
	if pos != len(leader) {
		t.Fatalf("应追平到 %d：%d", len(leader), pos)
	}
	if el > 30*time.Second {
		t.Fatalf("追平 12000 条耗时 %v，超过 30 秒", el)
	}
	if got := len(follower); got != len(leader) {
		t.Fatalf("跟随者应有 %d 条：%d", len(leader), got)
	}
	if hw := p.HighWater(); hw > p.Max() {
		t.Fatalf("在途峰值 %d 超过窗口 %d", hw, p.Max())
	}
	if got := p.InFlight(); got != 0 {
		t.Fatalf("追平结束后在途应归零：%d", got)
	}
	if s := r.Stats(); s.Entries != len(leader) {
		t.Fatalf("应确认 %d 条：%d", len(leader), s.Entries)
	}
}

// 复制延迟：单批往返必须远低于 100 毫秒，且观测值被记录。
func TestReplicationLatency(t *testing.T) {
	leader := leaderLog(200)
	r := NewReplicator(New(5), 10)
	transport := func(batch []Entry) error {
		time.Sleep(2 * time.Millisecond) // 模拟正常网络往返
		return nil
	}
	if _, err := r.CatchUp(leader, 0, transport); err != nil {
		t.Fatalf("复制失败：%v", err)
	}
	s := r.Stats()
	if s.Batches != 20 {
		t.Fatalf("应发 20 批：%d", s.Batches)
	}
	if s.MaxLatency <= 0 {
		t.Fatal("应记录到正的往返延迟")
	}
	if s.MaxLatency > 100*time.Millisecond {
		t.Fatalf("单批最大延迟 %v 超过 100 毫秒", s.MaxLatency)
	}
	if s.AvgLatency > 100*time.Millisecond {
		t.Fatalf("平均延迟 %v 超过 100 毫秒", s.AvgLatency)
	}
}

// 常驻内存：追平 12000 条（每条 1KB）期间堆增量必须在 32MB 以内，
// 在途数据被窗口×批大小约束，不缓冲整个积压。
func TestCatchUpMemoryBound(t *testing.T) {
	leader := make([]Entry, 12000)
	for i := range leader {
		leader[i] = Entry{Index: i, Data: make([]byte, 1024)}
	}
	r := NewReplicator(New(5), 500)
	transport := func(batch []Entry) error { return nil } // 跟随者确认后不留存

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	if _, err := r.CatchUp(leader, 0, transport); err != nil {
		t.Fatalf("追平失败：%v", err)
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if after.HeapAlloc > before.HeapAlloc {
		if growth := after.HeapAlloc - before.HeapAlloc; growth > 32<<20 {
			t.Fatalf("追平期间堆增长 %d 字节，超过 32MB", growth)
		}
	}
}

// 窗口为 1 不退化：严格串行复制，跟随者日志与领导者逐条一致，
// 峰值在途为 1，批大小不整除时尾批也正确。
func TestWindowOneSerialOrder(t *testing.T) {
	leader := leaderLog(1000)
	p := New(1)
	r := NewReplicator(p, 7)

	var mu sync.Mutex
	var follower []Entry
	transport := func(batch []Entry) error {
		mu.Lock()
		follower = append(follower, batch...)
		mu.Unlock()
		return nil
	}
	pos, err := r.CatchUp(leader, 0, transport)
	if err != nil {
		t.Fatalf("窗口为 1 复制失败：%v", err)
	}
	if pos != len(leader) {
		t.Fatalf("应追平：%d/%d", pos, len(leader))
	}
	if p.HighWater() != 1 {
		t.Fatalf("窗口为 1 时在途峰值应为 1：%d", p.HighWater())
	}
	if len(follower) != len(leader) {
		t.Fatalf("跟随者应有 %d 条：%d", len(leader), len(follower))
	}
	for i := range leader {
		if follower[i].Index != leader[i].Index {
			t.Fatalf("第 %d 条乱序：跟随者=%d 领导者=%d", i, follower[i].Index, leader[i].Index)
		}
	}
}

// 传输出错：停止派发新批，错误透出，在途归零。
func TestCatchUpTransportError(t *testing.T) {
	leader := leaderLog(100)
	p := New(3)
	r := NewReplicator(p, 10)
	want := errors.New("链路断开")
	transport := func(batch []Entry) error { return want }
	if _, err := r.CatchUp(leader, 0, transport); !errors.Is(err, want) {
		t.Fatalf("应透出传输错误：%v", err)
	}
	if got := p.InFlight(); got != 0 {
		t.Fatalf("出错后在途应归零：%d", got)
	}
}

func TestLag(t *testing.T) {
	if Lag(10, 4) != 6 {
		t.Fatalf("落后应为 6：%d", Lag(10, 4))
	}
	if Lag(4, 10) != 0 {
		t.Fatal("跟随者超前应为 0")
	}
}
