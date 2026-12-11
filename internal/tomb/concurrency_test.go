package tomb

import (
	"sync"
	"sync/atomic"
	"testing"
)

// 并发清理期间观测到的版本必须一致：任意 Lookup/Snapshot 要么看到
// 清理前的完整墓碑，要么看到清理后的空，绝不会看到同版本被改写的
// 中间态；被观测到的版本单调不降。
func TestConcurrentSweepObservesConsistentVersion(t *testing.T) {
	const (
		keys     = 2000
		sweepers = 4
		readers  = 8
		retain   = 10
	)
	p := NewPurger(retain)
	for i := 0; i < keys; i++ {
		p.Put(Record{Key: keyOf(i), Deleted: true, Version: 1, AtMs: 0})
	}

	var violations int64
	var mu sync.Mutex
	report := func(msg string, args ...interface{}) {
		mu.Lock()
		violations++
		if violations <= 5 {
			t.Errorf(msg, args...)
		}
		mu.Unlock()
	}

	// 版本号由全局计数器单调分配，模拟共识日志的唯一递增序号。每个
	// 键一把分片锁，保证“取号 + 写入”按版本顺序发生；否则同一个键
	// 上高版本先写入、低版本后到达属于测试自身的乱序，不是被检对象。
	var version int64
	var keyLocks [64]sync.Mutex
	lockKey := func(i int) *sync.Mutex { return &keyLocks[i%64] }
	nextVersion := func() int { return int(atomic.AddInt64(&version, 1)) }

	stop := make(chan struct{})
	var readersWG sync.WaitGroup
	for r := 0; r < readers; r++ {
		readersWG.Add(1)
		go func() {
			defer readersWG.Done()
			seen := map[string]int{}
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := 0; i < keys; i += 13 {
					key := keyOf(i)
					rec, ok := p.Lookup(key)
					if !ok {
						continue
					}
					if rec.Version < seen[key] {
						report("键 %s 版本回退：%d -> %d", key, seen[key], rec.Version)
					}
					seen[key] = rec.Version
				}
				for _, rec := range p.Snapshot() {
					if !rec.Deleted {
						report("快照中出现非墓碑记录：%+v", rec)
					}
				}
			}
		}()
	}

	var sweepersWG sync.WaitGroup
	for s := 0; s < sweepers; s++ {
		sweepersWG.Add(1)
		go func(id int) {
			defer sweepersWG.Done()
			for round := 0; round < 50; round++ {
				for i := 0; i < keys; i++ {
					mu := lockKey(i)
					mu.Lock()
					p.Put(Record{Key: keyOf(i), Deleted: true, Version: nextVersion(), AtMs: round})
					mu.Unlock()
				}
				p.SweepBatch(round+retain+2, 7)
				p.SweepBatch(round+retain+2, 0)
			}
		}(s)
	}

	sweepersWG.Wait()
	close(stop)
	readersWG.Wait()

	if violations != 0 {
		t.Fatalf("并发观测违约 %d 次", violations)
	}
}

// 饱和并发：清理与写入在同一把锁下串行化，清理完成后 Len 必须
// 等于快照条数，终局清理必须清空全部墓碑，不漏不重。
func TestSweepAccountingUnderConcurrency(t *testing.T) {
	p := NewPurger(10)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				p.Put(Record{Key: keyOf(i % 500), Deleted: true, Version: i + 1, AtMs: i})
			}
		}()
	}
	for s := 0; s < 4; s++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				p.SweepBatch(i, 3)
			}
		}()
	}
	wg.Wait()
	remaining := p.Snapshot()
	if p.Len() != len(remaining) {
		t.Fatalf("Len=%d 与快照条数 %d 不一致", p.Len(), len(remaining))
	}
	if got := p.Sweep(1 << 30); len(got) != len(remaining) {
		t.Fatalf("终局清理 %d 条，应清理全部 %d 条", len(got), len(remaining))
	}
	if p.Len() != 0 {
		t.Fatalf("终局后应清空，实际 %d", p.Len())
	}
}
