package leaseread

import (
	"sync"
	"sync/atomic"
	"testing"
)

// TestAcceptanceConcurrentBoundaryVerdictConsistent 验收：并发读观测到的
// 有效期状态一致。64 个 goroutine 在同一屏障后对同一个精确边界时刻做
// 判断，所有结论必须与纯函数期望完全相同（剩 1ns 为真；剩 0 / 已过为假）。
func TestAcceptanceConcurrentBoundaryVerdictConsistent(t *testing.T) {
	const goroutines = 64
	const until int64 = incidentDeadlineNS

	cases := []struct {
		name string
		now  int64
		want bool
	}{
		{"还剩1ns", until - 1, true},
		{"正好剩0", until, false},
		{"已过1ns", until + 1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wg sync.WaitGroup
			start := make(chan struct{})
			var mismatches atomic.Int64
			for i := 0; i < goroutines; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					if got := ValidAtNS(until, tc.now); got != tc.want {
						mismatches.Add(1)
					}
				}()
			}
			close(start)
			wg.Wait()
			if mismatches.Load() != 0 {
				t.Fatalf("now=%d：%d/%d 个并发判断与期望 %v 不一致",
					tc.now, mismatches.Load(), goroutines, tc.want)
			}
		})
	}

	// 毫秒口径在精确边界（nowMS == UntilMS）上同样要求全员一致为 false。
	l := Lease{UntilMS: 1000, Leader: 1}
	for _, tc := range []struct {
		nowMS int
		want  bool
	}{{999, true}, {1000, false}} {
		var wg sync.WaitGroup
		start := make(chan struct{})
		var mismatches atomic.Int64
		for i := 0; i < goroutines; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				if got := Readable(l, tc.nowMS); got != tc.want {
					mismatches.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()
		if mismatches.Load() != 0 {
			t.Fatalf("毫秒边界 nowMS=%d：%d 个并发判断不一致", tc.nowMS, mismatches.Load())
		}
	}
}

// TestAcceptanceConcurrentReadsAtBoundary 用 32 个并发读者在钉死的边界
// 时刻反复读 300 个已删键：不得有任何旧值返回，且全程无数据竞争
// （本测试在 -race 下同样运行）。
func TestAcceptanceConcurrentReadsAtBoundary(t *testing.T) {
	src := newMemSource()
	fc := NewFixedClock(incidentDeadlineNS)
	c := NewLocalCache(src, WithClock(fc))
	for i := 0; i < incidentN; i++ {
		key := lrKey(i)
		c.PutAt(key, "old-"+key, 1, incidentDeadlineNS)
		src.Delete(key, 10)
	}

	const readers = 32
	const rounds = 4
	var bad atomic.Int64
	var errors atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for round := 0; round < rounds; round++ {
				for i := 0; i < incidentN; i++ {
					key := lrKey(i)
					res, err := c.ReadAt(key, incidentDeadlineNS)
					if err != nil {
						errors.Add(1)
						continue
					}
					if res.Value != "" || !res.Deleted {
						bad.Add(1)
					}
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	if errors.Load() != 0 {
		t.Fatalf("并发读出现 %d 次错误", errors.Load())
	}
	if bad.Load() != 0 {
		t.Fatalf("并发边界读返回已删旧值 %d 次，要求为 0", bad.Load())
	}
	t.Logf("并发边界读：%d 读者 × %d 轮 × %d 键，已删旧值 0、错误 0", readers, rounds, incidentN)
}

// TestConcurrentReadDeleteStress 混合并发读、删除与写入，在 -race 下
// 验证锁与原子计数正确；所有键被 Delete 后，后续读必须稳定为删除态，
// 任何读者都不可能再拿到旧值。
func TestConcurrentReadDeleteStress(t *testing.T) {
	src := newMemSource()
	c := NewLocalCache(src, WithTTL(3600_000_000_000)) // 1 小时，读大多命中本地

	const keys = 64
	for i := 0; i < keys; i++ {
		c.Put(lrKey(i), "v", 1)
	}

	var violations atomic.Int64
	var readErrors atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})

	// 8 个读者：在读到删除态之前允许拿到本地值；一旦结果带值就必须
	// 是非空且属于当前缓存的合法值（这里只校验不返回空串冒充、不报错）。
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < 2000; i++ {
				key := lrKey((id*7 + i) % keys)
				res, err := c.Read(key)
				if err != nil {
					readErrors.Add(1)
					continue
				}
				if !res.Deleted && res.Value == "" {
					violations.Add(1) // 既非删除态又无值，状态矛盾
				}
			}
		}(r)
	}

	// 4 个删除者分片删除全部键，每个键会被重复删除（幂等）。
	for d := 0; d < 4; d++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for i := 0; i < keys; i++ {
				c.Delete(lrKey((id*16+i)%keys), 10)
			}
		}(d)
	}

	close(start)
	wg.Wait()

	if readErrors.Load() != 0 {
		t.Fatalf("压力读出现 %d 次错误", readErrors.Load())
	}
	if violations.Load() != 0 {
		t.Fatalf("出现 %d 次矛盾读结果", violations.Load())
	}

	// 所有删除完成后，每个键都必须稳定为删除态（墓碑保留期 60s）。
	for i := 0; i < keys; i++ {
		res, err := c.Read(lrKey(i))
		if err != nil {
			t.Fatalf("收尾读 %s: %v", lrKey(i), err)
		}
		if !res.Deleted || res.Value != "" {
			t.Fatalf("键 %s 删除后仍返回 %+v", lrKey(i), res)
		}
	}
	t.Logf("并发压力：8 读者 + 4 删除者，race 干净，收尾 %d 键全部删除态", keys)
}

// TestConcurrentStatsAndSweep 验证并发计数与 Sweep 不产生竞争、
// 清理数量与预期一致。
func TestConcurrentStatsAndSweep(t *testing.T) {
	c := NewLocalCache(newMemSource(), WithClock(NewFixedClock(0)))
	const keys = 128
	for i := 0; i < keys; i++ {
		c.PutAt(lrKey(i), "v", 1, 1000)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < keys; i++ {
				_, _, _ = c.LocalReadAt(lrKey((id+i)%keys), 500)
			}
		}(g)
	}
	wg.Wait()
	if n := c.Sweep(1000); n != keys {
		t.Fatalf("Sweep 在截止点应清理 %d 个过期槽位，实际 %d", keys, n)
	}
	if c.Len() != 0 {
		t.Fatalf("Sweep 后 Len=%d，want 0", c.Len())
	}
	if st := c.Stats(); st.Swept != keys {
		t.Fatalf("Swept 计数=%d want %d", st.Swept, keys)
	}
}
