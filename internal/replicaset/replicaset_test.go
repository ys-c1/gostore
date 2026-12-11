package replicaset

import (
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"gostore/internal/quorum"
)

// 原缺陷复现：五副本 2+2，读写集合完全不相交，1200 次读全部读到旧版本。
// 预检通过后这种配置在建集群时就被拒绝。
func TestDisjointConfigRejected(t *testing.T) {
	if _, err := New(quorum.Config{Nodes: 5, W: 2, R: 2}); err == nil {
		t.Fatal("2+2 在五副本上应被预检拒绝")
	}
	c, err := New(quorum.Config{Nodes: 5, W: 3, R: 3})
	if err != nil {
		t.Fatalf("3+3 在五副本上应通过预检：%v", err)
	}
	// 会暴露问题的配置若被绕过预检，读写集合下标完全不相交；
	// 直连模型验证这一点，说明拒绝是必要的而不是保守。
	raw := &Cluster{cfg: quorum.Config{Nodes: 5, W: 2, R: 2}, nodes: make([]node, 5)}
	raw.Write(7)
	if got := raw.Read(); got != 0 {
		t.Fatalf("绕过预检时读应看不到写入，得到 %d", got)
	}
	_ = c
}

// 验收项：版本号倒退为 0。写入单调递增版本，并发读全程观测：
// 读到的版本不得低于此前任何一次已确认写入返回的版本。
func TestNoVersionRegression(t *testing.T) {
	cfgs := []quorum.Config{
		{Nodes: 5, W: 3, R: 3},
		{Nodes: 5, W: 2, R: 4},
		{Nodes: 5, W: 4, R: 2},
		{Nodes: 4, W: 3, R: 2},
		{Nodes: 4, W: 2, R: 3},
		{Nodes: 1, W: 1, R: 1},
	}
	for _, cfg := range cfgs {
		cfg := cfg
		c, err := New(cfg)
		if err != nil {
			t.Fatalf("%+v 应通过预检：%v", cfg, err)
		}

		var acked atomic.Uint64 // 已确认的最大写版本
		var reads atomic.Int64
		var regressions atomic.Int64
		var wg sync.WaitGroup

		stop := make(chan struct{})
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for v := uint64(1); ; v++ {
					select {
					case <-stop:
						return
					default:
					}
					c.Write(v)
					// 写入返回即已确认；读不得低于此刻的确认版本。
					for {
						cur := acked.Load()
						if v <= cur || acked.CompareAndSwap(cur, v) {
							break
						}
					}
				}
			}()
		}

		const readers = 4
		for r := 0; r < readers; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					floor := acked.Load()
					got := c.Read()
					reads.Add(1)
					if got < floor {
						regressions.Add(1)
					}
				}
			}()
		}

		// 至少凑够 1200 次读，再留一点让并发充分交错。
		for reads.Load() < 1200 {
			// 忙等由读协程推进，这里只让出调度。
			syncGosched()
		}
		close(stop)
		wg.Wait()

		if n := regressions.Load(); n != 0 {
			t.Fatalf("%+v：版本号倒退 %d 次（共 %d 次读）", cfg, n, reads.Load())
		}
	}
}

// 顺序路径：每次写完立刻读，读必须等于刚写的版本；1200 轮。
func TestReadAfterWriteMonotonic(t *testing.T) {
	c, err := New(quorum.Config{Nodes: 5, W: 2, R: 4})
	if err != nil {
		t.Fatal(err)
	}
	var last uint64
	for v := uint64(1); v <= 1200; v++ {
		c.Write(v)
		if got := c.Read(); got != v {
			t.Fatalf("第 %d 次写后读到 %d", v, got)
		}
		if got := c.Read(); got < last {
			t.Fatalf("版本倒退：%d -> %d", last, got)
		}
		last = v
	}
}

// 验收项：并发读写观测到的配置一致。预检通过的配置不可变，
// 所有读写协程看到的 Config 完全相同。
func TestConfigConsistentUnderConcurrency(t *testing.T) {
	cfg := quorum.Config{Nodes: 5, W: 3, R: 3}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mismatch atomic.Int64
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(i)))
			for j := 0; j < 2000; j++ {
				if got := c.Config(); got != cfg {
					mismatch.Add(1)
				}
				if r.Intn(2) == 0 {
					c.Write(uint64(j + 1))
				} else {
					c.Read()
				}
			}
		}(i)
	}
	wg.Wait()
	if mismatch.Load() != 0 {
		t.Fatalf("并发观测到 %d 次配置不一致", mismatch.Load())
	}
}

// 偶数副本边界：预检通过的最小交集不为 0，读写都能推进；
// 恰好相等（4 副本 2+2）被拒绝。
func TestEvenReplicaBoundary(t *testing.T) {
	if _, err := New(quorum.Config{Nodes: 4, W: 2, R: 2}); err == nil {
		t.Fatal("4 副本 2+2 应拒绝")
	}
	for _, cfg := range []quorum.Config{
		{Nodes: 4, W: 2, R: 3},
		{Nodes: 4, W: 3, R: 2},
		{Nodes: 6, W: 3, R: 4},
		{Nodes: 6, W: 4, R: 3},
	} {
		c, err := New(cfg)
		if err != nil {
			t.Fatalf("%+v 应通过：%v", cfg, err)
		}
		c.Write(42)
		if got := c.Read(); got != 42 {
			t.Fatalf("%+v 写后读到 %d", cfg, got)
		}
	}
}

// syncGosched 让出调度，避免测试里的忙等空转。
func syncGosched() { runtime.Gosched() }
