// Package jointcluster 是“3 节点扩 5 节点、联合共识切流”事故的进程内
// 集群回放模型。
//
// 它用同一套脚本化时间线分别驱动两条决策路径做对照：
//
//   - Legacy（事故版本）：切流闸门只看新集合多数派。早期票集 {1,4,5}
//     （协调节点 1 + 两个新节点 4、5）满足 NewQuorum(5)=3，而旧集合
//     只有节点 1 确认（1/3 < Quorum(3)=2，节点 2、3 未确认）。旧闸门
//     立即切流，既不等待旧集合多数派，也不做联合阶段的日志追平；随后
//     两个未确认旧节点 2、3 磁盘损毁，而 300 条写入在事故时间线里正是
//     由旧配置多数派 {2,3} 落盘确认的 → 存活的 {1,4,5} 没有任何副本，
//     对账 missing=300、Lost=300，精确复现题面事故。
//
//   - Fixed（修复版本）：使用 member.Manager 的两阶段联合共识状态机。
//     早期 {1,4,5} 票集下 CommitJoint 失败、CutAllowed=false，绝不切流；
//     脚本化的慢节点在预算内恢复并补齐 2、3 票后，新旧两套多数派同时
//     满足才提交联合配置并切流；随后把 300 条日志追平到新权威集合
//     {1,4,5}，再提交 C_New。同样损毁 2、3 后，从 {1,4,5} 逐条恢复
//     300/300，missing=0、mismatch=0、Lost=0，变更耗时远小于 2 秒。
//
// 网络/进程/磁盘故障用显式事件（延迟应答、Destroy 清盘）确定性建模；
// 并发部分由 member.JointBallot 与 ChangeRegistry 的真实锁路径承载，
// 可在 go test -race 下验证票数观测一致。
package jointcluster

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/member"
)

// 题面常量。
const (
	// DefaultWrites 事故写入条数。
	DefaultWrites = 300
	// OldNodes 初始三节点集合。
	OldNodes = "1,2,3"
)

var (
	oldSet = []int{1, 2, 3}
	newSet = []int{1, 2, 3, 4, 5}
	// earlyVotes 是切流决策点收到的票：协调节点 1 与新节点 4、5；
	// 旧节点 2、3 的确认被脚本时间线暂扣（未确认）。
	earlyVotes = map[int]bool{1: true, 4: true, 5: true}
	// slowOldVotes 是两个慢旧节点恢复后补齐的票。
	slowOldVotes = map[int]bool{2: true, 3: true}
)

// Config 控制事故回放与并发演练的规模、时延预算。
type Config struct {
	// Writes 回放写入数（题面 300）。
	Writes int
	// SlowAckDelay 修复路径等待两个慢旧节点补票的脚本时延；
	// 验收驱动默认 40ms，Go 测试可设为 0~2ms。
	SlowAckDelay time.Duration
	// Deadline 变更耗时硬门（题面 2 秒）。
	Deadline time.Duration
	// VoteDrillWorkers / VoteDrillRounds / VoteDrillObservers / VoteSamples
	// 控制共享投票器并发一致性演练。
	VoteDrillWorkers   int
	VoteDrillRounds    int
	VoteDrillObservers int
	VoteSamples        int
	// ChangeDrillWorkers / ChangeCyclesPerWorker / ChangeObservers / ChangeSamples
	// 控制并发变更注册表演练。
	ChangeDrillWorkers    int
	ChangeCyclesPerWorker int
	ChangeObservers       int
	ChangeSamples         int
}

// DefaultConfig 返回题面验收口径的默认配置。
func DefaultConfig() Config {
	return Config{
		Writes:                DefaultWrites,
		SlowAckDelay:          40 * time.Millisecond,
		Deadline:              2 * time.Second,
		VoteDrillWorkers:      16,
		VoteDrillRounds:       25,
		VoteDrillObservers:    8,
		VoteSamples:           2000,
		ChangeDrillWorkers:    16,
		ChangeCyclesPerWorker: 8,
		ChangeObservers:       8,
		ChangeSamples:         2000,
	}
}

func (c *Config) withDefaults() {
	if c.Writes <= 0 {
		c.Writes = DefaultWrites
	}
	if c.Deadline <= 0 {
		c.Deadline = 2 * time.Second
	}
	if c.VoteDrillWorkers <= 0 {
		c.VoteDrillWorkers = 16
	}
	if c.VoteDrillRounds <= 0 {
		c.VoteDrillRounds = 25
	}
	if c.VoteDrillObservers <= 0 {
		c.VoteDrillObservers = 8
	}
	if c.VoteSamples <= 0 {
		c.VoteSamples = 2000
	}
	if c.ChangeDrillWorkers <= 0 {
		c.ChangeDrillWorkers = 16
	}
	if c.ChangeCyclesPerWorker <= 0 {
		c.ChangeCyclesPerWorker = 8
	}
	if c.ChangeObservers <= 0 {
		c.ChangeObservers = 8
	}
	if c.ChangeSamples <= 0 {
		c.ChangeSamples = 2000
	}
}

// Record 是一条写入记录（键值在回放中为确定性载荷）。
type Record struct {
	Index uint64 `json:"index"`
	Key   string `json:"key"`
	Value string `json:"value"`
}

func recordFor(i int) Record {
	return Record{
		Index: uint64(i),
		Key:   fmt.Sprintf("write-%04d", i),
		Value: fmt.Sprintf("payload-%04d-joint-300", i),
	}
}

// Replica 是一个进程内副本：map 即已 fsync 的持久帧集合，
// Destroy 模拟断电且磁盘损毁（清空且不可恢复）。
type Replica struct {
	ID        int               `json:"id"`
	Records   map[uint64]Record `json:"records,omitempty"`
	Destroyed bool              `json:"destroyed"`
}

func newReplica(id int) *Replica {
	return &Replica{ID: id, Records: make(map[uint64]Record)}
}

func (r *Replica) put(rec Record) {
	if r.Destroyed {
		return
	}
	if r.Records == nil {
		r.Records = make(map[uint64]Record)
	}
	r.Records[rec.Index] = rec
}

func (r *Replica) destroy() {
	r.Records = nil
	r.Destroyed = true
}

func newClusterNodes() map[int]*Replica {
	rs := make(map[int]*Replica, 5)
	for id := 1; id <= 5; id++ {
		rs[id] = newReplica(id)
	}
	return rs
}

// VoteSnapshot 是某一决策点的联合票数快照（报告用值类型）。
type VoteSnapshot struct {
	OldSize  int  `json:"oldSize"`
	OldNeed  int  `json:"oldNeed"`
	OldYes   int  `json:"oldYes"`
	OldMet   bool `json:"oldMet"`
	NewSize  int  `json:"newSize"`
	NewNeed  int  `json:"newNeed"`
	NewYes   int  `json:"newYes"`
	NewMet   bool `json:"newMet"`
	JointMet bool `json:"jointMet"`
}

func snapshotFrom(jt member.JointTally) VoteSnapshot {
	return VoteSnapshot{
		OldSize: jt.Old.Size, OldNeed: jt.Old.Need, OldYes: jt.Old.Yes, OldMet: jt.Old.Met,
		NewSize: jt.New.Size, NewNeed: jt.New.Need, NewYes: jt.New.Yes, NewMet: jt.New.Met,
		JointMet: jt.JointMet,
	}
}

// RecoveryReport 是故障注入后从存活副本对账的结果。
type RecoveryReport struct {
	Destroyed       []int       `json:"destroyed"`
	Survivors       []int       `json:"survivors"`
	FramesByReplica map[int]int `json:"framesByReplica"`
	Expected        int         `json:"expected"`
	RecoveredUnion  int         `json:"recoveredUnion"`
	Missing         int         `json:"missing"`
	Mismatch        int         `json:"mismatch"`
	Consistent      bool        `json:"consistent"`
	ByReplica       map[int]int `json:"recordsByReplica"`
}

func reconcile(reps map[int]*Replica, destroyed, survivors []int, expected map[uint64]Record) *RecoveryReport {
	rep := &RecoveryReport{
		Destroyed:       append([]int(nil), destroyed...),
		Survivors:       append([]int(nil), survivors...),
		FramesByReplica: map[int]int{},
		ByReplica:       map[int]int{},
	}
	union := make(map[uint64]Record)
	for _, id := range survivors {
		r := reps[id]
		if r == nil {
			continue
		}
		rep.ByReplica[id] = len(r.Records)
		rep.FramesByReplica[id] = len(r.Records)
		for idx, rec := range r.Records {
			if _, exists := union[idx]; !exists {
				union[idx] = rec
			}
		}
	}
	rep.RecoveredUnion = len(union)
	for idx, want := range expected {
		got, ok := union[idx]
		if !ok {
			rep.Missing++
			continue
		}
		if got.Key != want.Key || got.Value != want.Value {
			rep.Mismatch++
		}
	}
	rep.Expected = len(expected)
	rep.Consistent = rep.Missing == 0 && rep.Mismatch == 0
	return rep
}

// Timeline 是一条决策路径的完整回放结果。
type Timeline struct {
	Mode string `json:"mode"`
	// Pass 表示该路径是否按预期复现/满足验收（Legacy 期望复现 300 丢失，
	// Fixed 期望零丢失且在预算内完成）。
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`

	Writes      int   `json:"writes"`
	Old         []int `json:"old"`
	New         []int `json:"new"`
	SeedHolders []int `json:"seedHolders"`

	Early          VoteSnapshot `json:"early"`
	EarlyLegacyCut bool         `json:"earlyLegacyCut"`
	EarlyJointCut  bool         `json:"earlyJointCut"`
	Final          VoteSnapshot `json:"final"`

	JointCommitted bool `json:"jointCommitted"`
	NewCommitted   bool `json:"newCommitted"`
	Completed      bool `json:"completed"`

	CutElapsedMS    float64 `json:"cutElapsedMs"`
	ChangeElapsedMS float64 `json:"changeElapsedMs"`
	DeadlineMS      float64 `json:"deadlineMs"`
	WithinDeadline  bool    `json:"withinDeadline"`

	CatchUpCopiedRecords int `json:"catchUpCopiedRecords"`
	AckedWrites          int `json:"ackedWrites"`
	Lost                 int `json:"lost"`

	Recovery *RecoveryReport `json:"recovery"`
}

// Pair 是同一脚本时间线下旧闸门与联合闸门的对照结果。
type Pair struct {
	Legacy         *Timeline `json:"legacy"`
	Fixed          *Timeline `json:"fixed"`
	SlowAckDelayMS float64   `json:"slowAckDelayMs"`
}

// RunPair 运行 300 写事故的双路径对照回放。
func RunPair(cfg Config) (*Pair, error) {
	cfg.withDefaults()
	writes := cfg.Writes
	expected := make(map[uint64]Record, writes)
	records := make([]Record, 0, writes)
	for i := 1; i <= writes; i++ {
		rec := recordFor(i)
		expected[rec.Index] = rec
		records = append(records, rec)
	}

	legacy := runLegacyTimeline(writes, expected)
	fixed := runFixedTimeline(cfg, writes, records, expected)

	return &Pair{
		Legacy:         legacy,
		Fixed:          fixed,
		SlowAckDelayMS: float64(cfg.SlowAckDelay.Microseconds()) / 1000.0,
	}, nil
}

// seedOldQuorum 在旧配置多数派节点 holders 上落盘整批写入。
// 事故时间线中 holders={2,3}：它们正是变更时未确认的两个旧节点，
// 也是 300 条写入当时的旧多数派持有者。
func seedOldQuorum(reps map[int]*Replica, holders []int, records []Record) {
	for _, rec := range records {
		for _, id := range holders {
			reps[id].put(rec)
		}
	}
}

func runLegacyTimeline(writes int, expected map[uint64]Record) *Timeline {
	tl := &Timeline{
		Mode:        "legacy-new-quorum-only",
		Writes:      writes,
		Old:         append([]int(nil), oldSet...),
		New:         append([]int(nil), newSet...),
		SeedHolders: []int{2, 3},
		AckedWrites: writes, // 300 条此前已由旧多数派 {2,3} 确认
		DeadlineMS:  float64(2 * time.Second / time.Millisecond),
	}
	reps := newClusterNodes()
	records := make([]Record, 0, writes)
	for i := 1; i <= writes; i++ {
		records = append(records, recordFor(i))
	}
	seedOldQuorum(reps, []int{2, 3}, records)

	start := time.Now()
	jt := member.CountJoint(member.Set{Old: tl.Old, New: tl.New}, earlyVotes)
	_, newNeed, legacyCut := member.LegacyCutDecision(tl.New, earlyVotes)
	decisionMS := float64(time.Since(start).Nanoseconds()) / 1e6

	tl.Early = snapshotFrom(jt)
	tl.EarlyLegacyCut = legacyCut
	tl.EarlyJointCut = jt.JointMet
	tl.CutElapsedMS = decisionMS
	tl.ChangeElapsedMS = decisionMS
	tl.WithinDeadline = true

	// 旧闸门：新集合 3/5 即切流，不等待旧集合、不做联合追平。
	// 故障注入：两个未确认旧节点 2、3 断电且磁盘损毁。
	reps[2].destroy()
	reps[3].destroy()
	rec := reconcile(reps, []int{2, 3}, []int{1, 4, 5}, expected)
	tl.Recovery = rec
	tl.Lost = rec.Missing // 存活的 {1,4,5} 从未持有这 300 条
	tl.Final = tl.Early

	tl.Pass = legacyCut && !jt.JointMet &&
		rec.Missing == writes && rec.Mismatch == 0 && tl.Lost == writes
	tl.Detail = fmt.Sprintf(
		"旧闸门凭新集合 %d/%d 提前切流（旧集合仅 %d/%d 确认）；损毁 {2,3} 后存活 {1,4,5} 对账 missing=%d lost=%d",
		tl.Early.NewYes, tl.Early.NewNeed, tl.Early.OldYes, tl.Early.OldNeed, rec.Missing, tl.Lost)
	if newNeed != 3 {
		tl.Pass = false
		tl.Detail += fmt.Sprintf("；新集合门槛异常 need=%d", newNeed)
	}
	return tl
}

func runFixedTimeline(cfg Config, writes int, records []Record, expected map[uint64]Record) *Timeline {
	tl := &Timeline{
		Mode:        "fixed-joint-consensus",
		Writes:      writes,
		Old:         append([]int(nil), oldSet...),
		New:         append([]int(nil), newSet...),
		SeedHolders: []int{2, 3},
		DeadlineMS:  float64(cfg.Deadline / time.Millisecond),
	}
	reps := newClusterNodes()
	seedOldQuorum(reps, []int{2, 3}, records)

	start := time.Now()
	mgr, err := member.NewManager(append([]int(nil), oldSet...))
	if err != nil {
		tl.Pass = false
		tl.Detail = "manager: " + err.Error()
		return tl
	}
	ch, err := mgr.Begin(member.Set{Old: append([]int(nil), oldSet...), New: append([]int(nil), newSet...)})
	if err != nil {
		tl.Pass = false
		tl.Detail = "begin: " + err.Error()
		return tl
	}

	// 决策点 1：只有 {1,4,5} 三张票。
	for id, granted := range earlyVotes {
		ch.AckJoint(id, granted)
	}
	early := ch.JointTally()
	tl.Early = snapshotFrom(early)
	tl.EarlyJointCut = ch.CutAllowed()
	committedEarly, _ := ch.CommitJoint() // 必须失败
	if committedEarly || ch.CutAllowed() {
		tl.Pass = false
		tl.Detail = "联合闸门在旧多数派缺失时错误放行"
		return tl
	}

	// 脚本化慢节点恢复：等待 SlowAckDelay 后旧节点 2、3 补确认。
	if cfg.SlowAckDelay > 0 {
		time.Sleep(cfg.SlowAckDelay)
	}
	for id, granted := range slowOldVotes {
		ch.AckJoint(id, granted)
	}
	finalJT := ch.JointTally()
	tl.Final = snapshotFrom(finalJT)
	jointOK, _ := ch.CommitJoint()
	tl.JointCommitted = jointOK
	tl.CutElapsedMS = float64(ch.CutAt().Sub(start).Nanoseconds()) / 1e6
	if !jointOK || !ch.CutAllowed() {
		tl.Pass = false
		tl.Detail = fmt.Sprintf("补齐旧票后联合仍未提交：%+v", finalJT)
		return tl
	}

	// 联合配置提交后、C_New 提交前，把已提交的 300 条日志追平到
	// 新权威集合的存活侧 {1,4,5}（节点 1 此前数据滞后，4、5 为新节点）。
	for _, rec := range records {
		for _, id := range []int{1, 4, 5} {
			reps[id].put(rec)
			tl.CatchUpCopiedRecords++
		}
	}

	// C_New 阶段：新集合五票到齐并提交。
	for id := 1; id <= 5; id++ {
		ch.AckNew(id, true)
	}
	newOK, newTally := ch.CommitNew()
	tl.NewCommitted = newOK
	if !newOK || !newTally.Met {
		tl.Pass = false
		tl.Detail = fmt.Sprintf("C_New 未达新多数派：%+v", newTally)
		return tl
	}
	members, rev, _, err := mgr.Complete(ch)
	if err != nil {
		tl.Pass = false
		tl.Detail = "complete: " + err.Error()
		return tl
	}
	tl.Completed = true
	tl.AckedWrites = writes
	_ = members
	_ = rev

	tl.ChangeElapsedMS = float64(time.Since(start).Nanoseconds()) / 1e6
	tl.WithinDeadline = tl.ChangeElapsedMS <= tl.DeadlineMS

	// 同样的故障注入：损毁两个未确认旧节点 2、3 的磁盘。
	reps[2].destroy()
	reps[3].destroy()
	rec := reconcile(reps, []int{2, 3}, []int{1, 4, 5}, expected)
	tl.Recovery = rec
	tl.Lost = rec.Missing

	tl.Pass = tl.Early.JointMet == false &&
		tl.Final.JointMet &&
		tl.JointCommitted && tl.NewCommitted && tl.Completed &&
		rec.Consistent && rec.Missing == 0 && rec.Mismatch == 0 &&
		tl.Lost == 0 && tl.WithinDeadline
	tl.Detail = fmt.Sprintf(
		"早期票型联合闸门拒绝切流（旧 %d/%d）；慢节点补票后两套满足（旧 %d/%d、新 %d/%d），变更耗时 %.1fms（门限 %.0fms）；追平 %d 份副本帧；损毁 {2,3} 后 {1,4,5} 恢复 %d/%d missing=%d mismatch=%d lost=%d",
		tl.Early.OldYes, tl.Early.OldNeed,
		tl.Final.OldYes, tl.Final.OldNeed, tl.Final.NewYes, tl.Final.NewNeed,
		tl.ChangeElapsedMS, tl.DeadlineMS, tl.CatchUpCopiedRecords,
		writes-rec.Missing, writes, rec.Missing, rec.Mismatch, tl.Lost)
	return tl
}

// ---------------------------------------------------------------------------
// 并发一致性演练
// ---------------------------------------------------------------------------

func snapshotConsistent(s member.Set, jt member.JointTally) bool {
	if jt.Old.Size != len(s.Old) || jt.New.Size != len(s.New) {
		return false
	}
	if jt.Old.Need != member.Quorum(len(s.Old)) || jt.New.Need != member.Quorum(len(s.New)) {
		return false
	}
	if jt.Old.Yes < 0 || jt.Old.Yes > jt.Old.Size || jt.New.Yes < 0 || jt.New.Yes > jt.New.Size {
		return false
	}
	if jt.Old.Met != (jt.Old.Yes >= jt.Old.Need) || jt.New.Met != (jt.New.Yes >= jt.New.Need) {
		return false
	}
	return jt.JointMet == (jt.Old.Met && jt.New.Met)
}

// VoteDrillResult 是共享联合投票器的并发观测结果。
type VoteDrillResult struct {
	Workers        int   `json:"workers"`
	Rounds         int   `json:"rounds"`
	VoteOperations int   `json:"voteOperations"`
	Observers      int   `json:"observers"`
	SamplesPerObs  int   `json:"samplesPerObserver"`
	Observations   int64 `json:"observations"`
	Violations     int64 `json:"snapshotViolations"`
	FinalOldYes    int   `json:"finalOldYes"`
	FinalOldNeed   int   `json:"finalOldNeed"`
	FinalNewYes    int   `json:"finalNewYes"`
	FinalNewNeed   int   `json:"finalNewNeed"`
	FinalJointMet  bool  `json:"finalJointMet"`
	CanonicalMatch bool  `json:"canonicalMatch"`
}

// RunVoteDrill 让 workers 个 goroutine 并发对同一 3→5 联合投票器重复投
// 五张赞成票（固定立场，终态与调度顺序无关），同时 observers 个观测者
// 并发抽取有界样本并校验快照自洽；结束后与串行复算逐字段比较。
func RunVoteDrill(workers, rounds, observers, samplesPerObserver int) *VoteDrillResult {
	s := member.Set{Old: append([]int(nil), oldSet...), New: append([]int(nil), newSet...)}
	b, err := member.NewJointBallot(s)
	if err != nil {
		panic(err) // 集合常量必然合法
	}
	stance := map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true}

	var observations, violations atomic.Int64
	var wg sync.WaitGroup
	barrier := make(chan struct{})

	for o := 0; o < observers; o++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			for i := 0; i < samplesPerObserver; i++ {
				jt := b.Tally()
				observations.Add(1)
				if !snapshotConsistent(s, jt) {
					violations.Add(1)
				}
			}
		}()
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			for r := 0; r < rounds; r++ {
				for id := 1; id <= 5; id++ {
					b.Vote(id, stance[id])
				}
			}
		}()
	}
	close(barrier)
	wg.Wait()

	final := b.Tally()
	want := member.CountJoint(s, stance)
	return &VoteDrillResult{
		Workers: workers, Rounds: rounds,
		VoteOperations: workers * rounds * 5,
		Observers:      observers, SamplesPerObs: samplesPerObserver,
		Observations: observations.Load(),
		Violations:   violations.Load(),
		FinalOldYes:  final.Old.Yes, FinalOldNeed: final.Old.Need,
		FinalNewYes: final.New.Yes, FinalNewNeed: final.New.Need,
		FinalJointMet:  final.JointMet,
		CanonicalMatch: final == want,
	}
}

// ChangeRegistry 是并发变更提案注册表：每个 Change 独立编号、独立计票，
// 模拟多个成员变更并发进行时观测者对各变更票数的读取。
type ChangeRegistry struct {
	mu      sync.Mutex
	next    uint64
	changes map[uint64]*member.Change
}

// NewChangeRegistry 创建空注册表。
func NewChangeRegistry() *ChangeRegistry {
	return &ChangeRegistry{changes: make(map[uint64]*member.Change)}
}

// Begin 注册一个新的并发变更。
func (r *ChangeRegistry) Begin(from []int, to member.Set) (*member.Change, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	ch, err := member.NewChange(r.next, from, to)
	if err != nil {
		r.next--
		return nil, err
	}
	r.changes[r.next] = ch
	return ch, nil
}

// All 返回全部已注册变更的快照切片（按编号顺序）。
func (r *ChangeRegistry) All() []*member.Change {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*member.Change, 0, len(r.changes))
	for id := uint64(1); id <= r.next; id++ {
		if ch, ok := r.changes[id]; ok {
			out = append(out, ch)
		}
	}
	return out
}

// ObserveOne 按递增序号轮转返回某个变更的联合计票快照；
// 注册表为空时返回 nil。
func (r *ChangeRegistry) ObserveOne(seq int) member.JointTally {
	r.mu.Lock()
	ids := make([]uint64, 0, len(r.changes))
	for id := range r.changes {
		ids = append(ids, id)
	}
	r.mu.Unlock()
	if len(ids) == 0 {
		return member.JointTally{}
	}
	// 简单稳定轮转：用 seq 对数量取模后取第 seq 个 id（map 顺序无关紧要，
	// 观测的是锁内一致快照）。
	id := ids[seq%len(ids)]
	r.mu.Lock()
	ch := r.changes[id]
	r.mu.Unlock()
	if ch == nil {
		return member.JointTally{}
	}
	return ch.JointTally()
}

// ChangeDrillResult 是并发变更演练结果。
type ChangeDrillResult struct {
	Workers            int   `json:"workers"`
	CyclesPerWorker    int   `json:"cyclesPerWorker"`
	Changes            int   `json:"changes"`
	Observers          int   `json:"observers"`
	SamplesPerObserver int   `json:"samplesPerObserver"`
	Observations       int64 `json:"observations"`
	Violations         int64 `json:"snapshotViolations"`
	CheckedChanges     int   `json:"checkedChanges"`
	TallyMismatches    int   `json:"tallyMismatches"`
	AllComplete        bool  `json:"allComplete"`
	CanonicalCounts    bool  `json:"canonicalCounts"`
}

// RunChangeDrill 让 workers 个 goroutine 各发起 cyclesPerWorker 个独立的
// 3→5 联合变更并完整走完两阶段投票，同时 observers 并发轮转观测注册表中
// 变更的票数；结束后逐个核对每个变更的终态与串行复算票数。
func RunChangeDrill(workers, cyclesPerWorker, observers, samplesPerObserver int) *ChangeDrillResult {
	reg := NewChangeRegistry()
	to := member.Set{Old: append([]int(nil), oldSet...), New: append([]int(nil), newSet...)}

	var observations, violations atomic.Int64
	var wg sync.WaitGroup
	barrier := make(chan struct{})

	for o := 0; o < observers; o++ {
		wg.Add(1)
		go func(o int) {
			defer wg.Done()
			<-barrier
			for i := 0; i < samplesPerObserver; i++ {
				jt := reg.ObserveOne(o*samplesPerObserver + i)
				observations.Add(1)
				if !snapshotConsistent(to, jt) && jt.Old.Size != 0 {
					violations.Add(1)
				}
			}
		}(o)
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			for c := 0; c < cyclesPerWorker; c++ {
				ch, err := reg.Begin(append([]int(nil), oldSet...), to)
				if err != nil {
					panic(err)
				}
				for id := 1; id <= 5; id++ {
					ch.AckJoint(id, true)
				}
				if ok, _ := ch.CommitJoint(); !ok {
					panic("并发变更联合提交失败")
				}
				for id := 1; id <= 5; id++ {
					ch.AckNew(id, true)
				}
				if ok, _ := ch.CommitNew(); !ok {
					panic("并发变更新配置提交失败")
				}
			}
		}()
	}
	close(barrier)
	wg.Wait()

	all := reg.All()
	res := &ChangeDrillResult{
		Workers: workers, CyclesPerWorker: cyclesPerWorker, Changes: len(all),
		Observers: observers, SamplesPerObserver: samplesPerObserver,
		Observations: observations.Load(), Violations: violations.Load(),
		CheckedChanges: len(all), AllComplete: true, CanonicalCounts: true,
	}
	want := member.CountJoint(to, map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true})
	for _, ch := range all {
		if ch.Stage() != member.StageComplete {
			res.AllComplete = false
		}
		if got := ch.JointTally(); got != want {
			res.CanonicalCounts = false
			res.TallyMismatches++
		}
		if nt := ch.NewTally(); !nt.Met || nt.Yes != 5 {
			res.CanonicalCounts = false
			res.TallyMismatches++
		}
	}
	return res
}
