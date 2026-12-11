package leaderlease

import (
	"errors"
	"fmt"
	"sync"
)

// 题面事故的固定时间线常量（毫秒）。
const (
	// IncidentOldLeaderID 旧领导编号。
	IncidentOldLeaderID = 1
	// IncidentNewLeaderID 新领导编号。
	IncidentNewLeaderID = 2
	// IncidentOldTerm 旧领导任期。
	IncidentOldTerm int64 = 1
	// IncidentNewTerm 新领导任期（更高）。
	IncidentNewTerm int64 = 2
	// IncidentWritesPerLeader 两个领导各自写入的条数（题面 300）。
	IncidentWritesPerLeader = 300

	// IncidentOldGrantAtMS 旧租约授约时刻。
	IncidentOldGrantAtMS int64 = 0
	// IncidentOldTTLMS 旧租约租期 2000ms，到期点 Until=2000。
	IncidentOldTTLMS int64 = 2000
	// IncidentOldUntilMS 旧租约到期点。
	IncidentOldUntilMS int64 = IncidentOldGrantAtMS + IncidentOldTTLMS
	// IncidentOverdueMS 事故时刻相对到期点逾期 8000ms（题面“过期 8 秒”）。
	IncidentOverdueMS int64 = 8000
	// IncidentNowMS 事故发生时刻 = 到期点 + 8s = 10000。
	IncidentNowMS int64 = IncidentOldUntilMS + IncidentOverdueMS
	// IncidentNewTTLMS 新领导在事故时刻当选后获得的租期。
	IncidentNewTTLMS int64 = 5000
)

// IncidentKey 两个领导写入的同构键流（位置 i 对应同一业务键）。
func IncidentKey(i int) string { return fmt.Sprintf("write-%03d", i) }

// OldLeaderValue 旧领导分支在位置 i 的载荷。
func OldLeaderValue(i int) []byte { return []byte(fmt.Sprintf("old-leader-%03d", i)) }

// NewLeaderValue 新领导分支在位置 i 的载荷。
func NewLeaderValue(i int) []byte { return []byte(fmt.Sprintf("new-leader-%03d", i)) }

// LegacyLeader 是修复前旧写路径的对照模型：没有任何租约检查，
// Write 无条件把记录追加进自己的分支日志。它精确复现题面事故，
// 只用于验收对照，不属于生产写路径。
type LegacyLeader struct {
	id     int
	term   int64
	atMS   int64
	mu     sync.Mutex
	branch []Record
}

// NewLegacyLeader 构造一个无租约防护的旧领导模型。
func NewLegacyLeader(id int, term, atMS int64) *LegacyLeader {
	return &LegacyLeader{id: id, term: term, atMS: atMS}
}

// Write 不做租约判定，直接落入本分支（旧行为）。
func (l *LegacyLeader) Write(i int) Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	rec := Record{
		Seq:    int64(len(l.branch) + 1),
		Term:   l.term,
		Leader: l.id,
		Key:    IncidentKey(i),
		Value:  OldLeaderValue(i),
		AtMS:   l.atMS,
	}
	l.branch = append(l.branch, rec)
	return rec
}

// Records 返回分支快照。
func (l *LegacyLeader) Records() []Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Record, len(l.branch))
	for i, r := range l.branch {
		out[i] = r.Clone()
	}
	return out
}

// OutcomeCounts 统计一组写尝试的准入结果分类。
type OutcomeCounts struct {
	Attempts   int
	Accepted   int
	Expired    int
	Fenced     int
	NoLease    int
	StaleTerm  int
	OtherError int
}

// add 根据返回的记录/错误累加一次尝试。
func (c *OutcomeCounts) add(rec Record, err error) {
	c.Attempts++
	if err == nil {
		c.Accepted++
		return
	}
	switch {
	case errors.Is(err, ErrLeaseExpired):
		c.Expired++
	case errors.Is(err, ErrFenced):
		c.Fenced++
	case errors.Is(err, ErrNoLease):
		c.NoLease++
	case errors.Is(err, ErrStaleTerm):
		c.StaleTerm++
	default:
		c.OtherError++
	}
}

// attemptCollector 并发安全地收集写尝试结果与被接受的记录。
type attemptCollector struct {
	mu       sync.Mutex
	counts   OutcomeCounts
	accepted []Record
}

func (a *attemptCollector) record(rec Record, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.counts.add(rec, err)
	if err == nil {
		a.accepted = append(a.accepted, rec.Clone())
	}
}

func (a *attemptCollector) snapshot() (OutcomeCounts, []Record) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.counts, append([]Record(nil), a.accepted...)
}

// ReplayResult 是 300+300 事故在“旧基线 / 修复后”两种模型下的完整回放结果，
// 包内测试与 cmd/leasecheck 量化门禁共用同一份构造，杜绝两套口径。
type ReplayResult struct {
	AtMS int64

	// 旧基线（无租约检查）两个分支与分叉数。
	BaselineOld    []Record
	BaselineNew    []Record
	BaselineForks  int
	BaselineOldRun *LegacyLeader
	BaselineNewRun *LegacyLeader

	// 修复后系统的组件与结果。
	Clock    *FakeClock
	OldGate  *Gate
	NewGate  *Gate
	Log      *Log
	OldStore *Store
	NewStore *Store

	OldOutcome  OutcomeCounts
	NewOutcome  OutcomeCounts
	OldAccepted []Record
	NewAccepted []Record

	Shared      []Record
	Chain       ChainReport
	KeyValueOK  bool
	ReturnSeqOK bool
}

// ReplayFixedIncident 用确定性假时钟回放题面时间线，并让两个领导的
// 300 次写在屏障后真正并发发起：
//
//   - 旧领导租约在 IncidentOldUntilMS 到期，时钟钉在 IncidentNowMS
//     （逾期正好 8000ms），且其闸门已被新任期 StepDown 栅栏；
//   - 新领导在 IncidentNowMS 当选（term=2，租约有效），共享日志已推进到 term=2；
//   - 旧领导 300 次写必须全部在 Gate 临界区被 ErrLeaseExpired 拒绝，
//     一条都不进共享日志；新领导 300 次全部落入同一条连续日志。
//
// 同时构造无防护旧基线，证明同一时间线下旧行为恰为 300+300、分叉 300。
func ReplayFixedIncident() *ReplayResult {
	// ---- 旧基线：复现事故 ----
	baseOld := NewLegacyLeader(IncidentOldLeaderID, IncidentOldTerm, IncidentNowMS)
	baseNew := NewLegacyLeader(IncidentNewLeaderID, IncidentNewTerm, IncidentNowMS)
	for i := 1; i <= IncidentWritesPerLeader; i++ {
		baseOld.Write(i)
		baseNew.Write(i)
	}
	baselineOld := baseOld.Records()
	baselineNew := baseNew.Records()
	baselineForks := ForkCount(baselineOld, baselineNew)

	// ---- 修复后：权威闸门 + 单一共享日志 ----
	clk := NewFakeClock(IncidentNowMS)
	oldGate := NewGate(IncidentOldLeaderID, clk)
	oldGate.Grant(IncidentOldTerm, IncidentOldGrantAtMS, IncidentOldTTLMS)
	newGate := NewGate(IncidentNewLeaderID, clk)
	newGate.Grant(IncidentNewTerm, IncidentNowMS, IncidentNewTTLMS)

	log := NewLog()
	log.AdvanceTerm(IncidentNewTerm)
	// 新领导已选出：旧领导若收到更高任期通知即被栅栏（纵深防御第二层）。
	oldGate.StepDown(IncidentNewTerm)

	oldStore := NewStore(oldGate, log)
	newStore := NewStore(newGate, log)

	oldCol := &attemptCollector{}
	newCol := &attemptCollector{}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 1; i <= IncidentWritesPerLeader; i++ {
		wg.Add(2)
		go func(i int) {
			defer wg.Done()
			<-start
			rec, err := oldStore.Write(IncidentKey(i), OldLeaderValue(i))
			oldCol.record(rec, err)
		}(i)
		go func(i int) {
			defer wg.Done()
			<-start
			rec, err := newStore.Write(IncidentKey(i), NewLeaderValue(i))
			newCol.record(rec, err)
		}(i)
	}
	close(start)
	wg.Wait()

	oldOut, oldAccepted := oldCol.snapshot()
	newOut, newAccepted := newCol.snapshot()
	shared := log.Records()
	chain := InspectChain(shared, IncidentNewTerm)

	// 校验新领导链路的键→载荷一一对应。
	kvOK := true
	byKey := make(map[string]Record, len(shared))
	for _, r := range shared {
		byKey[r.Key] = r
	}
	for i := 1; i <= IncidentWritesPerLeader; i++ {
		r, ok := byKey[IncidentKey(i)]
		if !ok || string(r.Value) != string(NewLeaderValue(i)) ||
			r.Leader != IncidentNewLeaderID || r.Term != IncidentNewTerm {
			kvOK = false
			break
		}
	}

	// 校验每次成功 Write 返回的 Seq 恰为 1..300 各一次。
	seqSeen := make(map[int64]int, len(newAccepted))
	for _, r := range newAccepted {
		seqSeen[r.Seq]++
	}
	seqOK := len(seqSeen) == IncidentWritesPerLeader
	for s := int64(1); s <= IncidentWritesPerLeader; s++ {
		if seqSeen[s] != 1 {
			seqOK = false
		}
	}

	return &ReplayResult{
		AtMS:           IncidentNowMS,
		BaselineOld:    baselineOld,
		BaselineNew:    baselineNew,
		BaselineForks:  baselineForks,
		BaselineOldRun: baseOld,
		BaselineNewRun: baseNew,
		Clock:          clk,
		OldGate:        oldGate,
		NewGate:        newGate,
		Log:            log,
		OldStore:       oldStore,
		NewStore:       newStore,
		OldOutcome:     oldOut,
		NewOutcome:     newOut,
		OldAccepted:    oldAccepted,
		NewAccepted:    newAccepted,
		Shared:         shared,
		Chain:          chain,
		KeyValueOK:     kvOK,
		ReturnSeqOK:    seqOK,
	}
}
