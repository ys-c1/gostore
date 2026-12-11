package leaderlease

import (
	"errors"
	"sync"
	"sync/atomic"
)

// MemProbeResult 是内存探针 workload 的自检结果。
type MemProbeResult struct {
	BaselineForks  int
	OldAttempts    int64
	OldExpired     int64
	OldAccepted    int64
	NewAttempts    int64
	NewExpired     int64
	NewAccepted    int64
	LogLength      int
	ChainOK        bool
	KeyValueOK     bool
	InvariantsHold bool
}

// RunMemoryProbeWorkload 在干净探针进程里跑题面 300+300 事故的完整规模，
// 但用有界 worker 池驱动两个领导的写风暴（生产领导写路径本就是少量
// 流水线 worker 串行化准入），避免 600 个短时 goroutine 的栈/span 峰值
// 污染“模块常驻内存”读数。它与 ReplayFixedIncident 使用完全相同的
// 时间线常量、闸门/日志组件和验收不变量。
func RunMemoryProbeWorkload(workersPerSide int) MemProbeResult {
	if workersPerSide <= 0 {
		workersPerSide = 4
	}
	res := MemProbeResult{}

	// 旧基线：无防护两分支各 300，复现分叉 300。
	baseOld := NewLegacyLeader(IncidentOldLeaderID, IncidentOldTerm, IncidentNowMS)
	baseNew := NewLegacyLeader(IncidentNewLeaderID, IncidentNewTerm, IncidentNowMS)
	for i := 1; i <= IncidentWritesPerLeader; i++ {
		baseOld.Write(i)
		baseNew.Write(i)
	}
	res.BaselineForks = ForkCount(baseOld.Records(), baseNew.Records())

	// 修复后组件（与 ReplayFixedIncident 同一构造）。
	clk := NewFakeClock(IncidentNowMS)
	oldGate := NewGate(IncidentOldLeaderID, clk)
	oldGate.Grant(IncidentOldTerm, IncidentOldGrantAtMS, IncidentOldTTLMS)
	newGate := NewGate(IncidentNewLeaderID, clk)
	newGate.Grant(IncidentNewTerm, IncidentNowMS, IncidentNewTTLMS)
	log := NewLog()
	log.AdvanceTerm(IncidentNewTerm)
	oldGate.StepDown(IncidentNewTerm)
	oldStore := NewStore(oldGate, log)
	newStore := NewStore(newGate, log)

	runPool := func(workers int, store *Store, valueFn func(int) []byte,
		attempts, expired, accepted *atomic.Int64) {
		jobs := make(chan int)
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range jobs {
					attempts.Add(1)
					_, err := store.Write(IncidentKey(i), valueFn(i))
					switch {
					case err == nil:
						accepted.Add(1)
					case errors.Is(err, ErrLeaseExpired):
						expired.Add(1)
					}
				}
			}()
		}
		for i := 1; i <= IncidentWritesPerLeader; i++ {
			jobs <- i
		}
		close(jobs)
		wg.Wait()
	}

	var oldAtt, oldExp, oldAcc atomic.Int64
	var newAtt, newExp, newAcc atomic.Int64
	var poolWg sync.WaitGroup
	poolWg.Add(2)
	go func() {
		defer poolWg.Done()
		runPool(workersPerSide, oldStore, OldLeaderValue, &oldAtt, &oldExp, &oldAcc)
	}()
	go func() {
		defer poolWg.Done()
		runPool(workersPerSide, newStore, NewLeaderValue, &newAtt, &newExp, &newAcc)
	}()
	poolWg.Wait()

	res.OldAttempts = oldAtt.Load()
	res.OldExpired = oldExp.Load()
	res.OldAccepted = oldAcc.Load()
	res.NewAttempts = newAtt.Load()
	res.NewExpired = newExp.Load()
	res.NewAccepted = newAcc.Load()
	res.LogLength = log.Len()

	shared := log.Records()
	chain := InspectChain(shared, IncidentNewTerm)
	res.ChainOK = chain.SeqsContiguous && chain.UniqueKeys &&
		chain.StaleTermFrames == 0 && len(chain.Leaders) == 1 &&
		chain.Leaders[IncidentNewLeaderID] == IncidentWritesPerLeader

	byKey := make(map[string]Record, len(shared))
	for _, r := range shared {
		byKey[r.Key] = r
	}
	res.KeyValueOK = true
	for i := 1; i <= IncidentWritesPerLeader; i++ {
		r, ok := byKey[IncidentKey(i)]
		if !ok || string(r.Value) != string(NewLeaderValue(i)) ||
			r.Leader != IncidentNewLeaderID || r.Term != IncidentNewTerm {
			res.KeyValueOK = false
			break
		}
	}

	res.InvariantsHold = res.BaselineForks == IncidentWritesPerLeader &&
		res.OldAttempts == IncidentWritesPerLeader && res.OldExpired == IncidentWritesPerLeader &&
		res.OldAccepted == 0 &&
		res.NewAttempts == IncidentWritesPerLeader && res.NewExpired == 0 &&
		res.NewAccepted == IncidentWritesPerLeader &&
		res.LogLength == IncidentWritesPerLeader && res.ChainOK && res.KeyValueOK
	return res
}
