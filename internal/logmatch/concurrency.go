package logmatch

import (
	"runtime"
	"sync"
	"sync/atomic"
)

// ConcurrentResult 是并发追加一致性场景的核对结果。
type ConcurrentResult struct {
	Producers          int
	PerProducer        int
	Total              int
	UniqueIndexes      int
	DuplicateOrGap     int
	FinalLen           int
	ObserverSamples    int64
	ObserverDecreases  int64
	SnapshotContiguous bool
}

// Pass 表示所有并发一致性口径成立：
// 返回索引恰为 1..Total 各一次、最终日志长度 Total、观察者水位无倒退、
// 周期快照索引始终连续。
func (r ConcurrentResult) Pass() bool {
	return r.UniqueIndexes == r.Total &&
		r.DuplicateOrGap == 0 &&
		r.FinalLen == r.Total &&
		r.ObserverDecreases == 0 &&
		r.SnapshotContiguous
}

// RunConcurrentAppendScene 运行 producers 个生产者各追加 per 条任期固定的
// 条目，并启动一个并发观察者采样 LastIndex 与周期快照布局。
//
// 索引分配由 Log 的写锁串行化；本函数是验收测试与 cmd/logmatchcheck
// 量化门禁共用的唯一并发场景实现。
func RunConcurrentAppendScene(producers, per int) ConcurrentResult {
	total := producers * per
	log := MustNewLog()

	var observerLast atomic.Int64
	var decreases, samples, snapshotViolations atomic.Int64
	stop := make(chan struct{})
	var obsWg sync.WaitGroup
	obsWg.Add(1)
	go func() {
		defer obsWg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			last := int64(log.LastIndex())
			prev := observerLast.Load()
			if last < prev {
				decreases.Add(1)
			}
			for {
				cur := observerLast.Load()
				if last <= cur || observerLast.CompareAndSwap(cur, last) {
					break
				}
			}
			n := samples.Add(1)
			if n%64 == 0 {
				snap := log.Snapshot()
				for i, e := range snap {
					if e.Index != i+1 {
						snapshotViolations.Add(1)
						break
					}
				}
			}
			runtime.Gosched()
		}
	}()

	idxCh := make(chan int, total)
	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < per; j++ {
				idxCh <- log.Append(SceneLeaderTerm).Index
			}
		}()
	}
	wg.Wait()
	close(idxCh)
	close(stop)
	obsWg.Wait()

	countByIndex := make(map[int]int, total)
	for idx := range idxCh {
		countByIndex[idx]++
	}
	dupOrGap := 0
	for i := 1; i <= total; i++ {
		if countByIndex[i] != 1 {
			dupOrGap++
		}
	}
	res := ConcurrentResult{
		Producers:          producers,
		PerProducer:        per,
		Total:              total,
		UniqueIndexes:      len(countByIndex),
		DuplicateOrGap:     dupOrGap,
		FinalLen:           log.Len(),
		ObserverSamples:    samples.Load(),
		ObserverDecreases:  decreases.Load(),
		SnapshotContiguous: snapshotViolations.Load() == 0,
	}
	return res
}
