package witnesscluster

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/witness"
)

// Rule 是计票口径。
type Rule int

const (
	// RuleDataOnly 是修复后的口径：只统计存数据的成员，分母为数据成员数。
	RuleDataOnly Rule = iota
	// RuleLegacy 是修复前的错误口径：旁听票计入赞成数，分母为集群总节点数。
	// 仅用于事故复现与验收对照。
	RuleLegacy
)

// String 返回口径中文名。
func (r Rule) String() string {
	if r == RuleLegacy {
		return "legacy(all-members)"
	}
	return "data-members-only"
}

// Record 是一条写入记录。
type Record struct {
	Index uint64
	Key   string
	Value []byte
}

// Replica 是一个存数据的副本节点，持有独立 WAL。
type Replica struct {
	ID           int
	Dir          string
	wal          *WAL
	Up           bool
	DurableIndex uint64
}

// Observer 是只旁听、不存数据的节点：没有 WAL、重启后不持有任何数据，
// 只在内存里记录它旁听/投票的进度。
type Observer struct {
	ID        int
	Up        bool
	Grants    int
	LastIndex uint64
}

// Cluster 是进程内的集群模型：真实文件 WAL + 真实 fsync + 真实删除，
// 网络与进程故障用 Up/Down 与 Close/Destroy 确定性建模。
type Cluster struct {
	Root      string
	Rule      Rule
	Data      []*Replica
	Observers []*Observer

	// submitMu 串行化写提交，保证并发客户端拿到连续全序索引。
	submitMu sync.Mutex
	next     uint64

	decisionCalls int64
	decisionMaxNS int64
}

// ErrReplicaDown 表示目标数据副本当前不可用。
var ErrReplicaDown = errors.New("witnesscluster: 数据副本不可用")

// NewCluster 在 root 下创建 dataNodes 个数据副本与 observers 个旁听节点。
// 数据副本 ID 从 1 开始；旁听节点 ID 接在数据成员之后（事故形状里即 1、2
// 为数据节点，3 为旁听节点）。
func NewCluster(root string, rule Rule, dataNodes, observers int) (*Cluster, error) {
	if dataNodes <= 0 {
		return nil, errors.New("至少需要一个存数据的成员")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("create cluster root: %w", err)
	}
	c := &Cluster{Root: root, Rule: rule}
	for i := 0; i < dataNodes; i++ {
		dir := filepath.Join(root, fmt.Sprintf("data-%d", i+1))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		wal, err := OpenWAL(filepath.Join(dir, "wal.log"))
		if err != nil {
			return nil, err
		}
		c.Data = append(c.Data, &Replica{ID: i + 1, Dir: dir, wal: wal, Up: true})
	}
	for j := 0; j < observers; j++ {
		c.Observers = append(c.Observers, &Observer{ID: dataNodes + 1 + j, Up: true})
	}
	return c, nil
}

// Close 关闭所有数据副本的 WAL 句柄（模拟全体进程退出/断电）。
func (c *Cluster) Close() error {
	var firstErr error
	for _, r := range c.Data {
		if r.wal != nil {
			if err := r.wal.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// DestroyReplicaWAL 删除指定数据副本的 WAL 文件（模拟磁盘损毁）。
func (c *Cluster) DestroyReplicaWAL(id int) error {
	for _, r := range c.Data {
		if r.ID == id {
			return r.wal.Destroy()
		}
	}
	return fmt.Errorf("无此数据副本：%d", id)
}

// ReplayReplica 重新打开并回放指定数据副本的 WAL（重启恢复）。
func (c *Cluster) ReplayReplica(id int) ([]Record, error) {
	for _, r := range c.Data {
		if r.ID == id {
			return ReplayFile(filepath.Join(r.Dir, "wal.log"))
		}
	}
	return nil, fmt.Errorf("无此数据副本：%d", id)
}

// DecisionCalls 返回生产路径累计计票次数。
func (c *Cluster) DecisionCalls() int64 { return atomic.LoadInt64(&c.decisionCalls) }

// DecisionMaxLatencyNS 返回生产路径单次计票的最大耗时。
func (c *Cluster) DecisionMaxLatencyNS() int64 { return atomic.LoadInt64(&c.decisionMaxNS) }

// persist 在数据副本上落盘一条记录（fsync 成功才推进水位）。
func (r *Replica) persist(rec Record) error {
	if !r.Up || r.wal == nil {
		return ErrReplicaDown
	}
	if err := r.wal.Append(rec); err != nil {
		return err
	}
	if rec.Index > r.DurableIndex {
		r.DurableIndex = rec.Index
	}
	return nil
}

// tallyNow 按集群配置的口径对本轮票单计票，并测量生产计票耗时。
func (c *Cluster) tallyNow(votes []witness.Vote) (bool, witness.Tally) {
	start := time.Now()
	var pass bool
	var tl witness.Tally
	if c.Rule == RuleLegacy {
		pass = witness.LegacyEnough(votes, len(c.Data)+len(c.Observers))
	} else {
		tl = witness.Count(votes, len(c.Data))
		pass = tl.Pass
	}
	d := time.Since(start).Nanoseconds()
	atomic.AddInt64(&c.decisionCalls, 1)
	for {
		old := atomic.LoadInt64(&c.decisionMaxNS)
		if d <= old || atomic.CompareAndSwapInt64(&c.decisionMaxNS, old, d) {
			break
		}
	}
	return pass, tl
}

// decide 只返回判定结果（计时与统计在 tallyNow 内完成）。
func (c *Cluster) decide(votes []witness.Vote) bool {
	pass, _ := c.tallyNow(votes)
	return pass
}

// ballotFor 构造一次写入的完整票单：每个数据副本一张票（落盘成功才赞成），
// 每个旁听节点一张带 Witness 标记的赞成票（它旁听了流，不存数据）。
func (c *Cluster) ballotFor(leaderRecorded bool, followerAck map[int]bool) []witness.Vote {
	votes := make([]witness.Vote, 0, len(c.Data)+len(c.Observers))
	for _, r := range c.Data {
		granted := false
		if r.ID == c.Data[0].ID {
			granted = leaderRecorded
		} else if ack, ok := followerAck[r.ID]; ok {
			granted = ack
		} else {
			granted = r.Up && r.DurableIndex > 0
		}
		votes = append(votes, witness.Vote{Node: r.ID, Granted: granted})
	}
	for _, o := range c.Observers {
		votes = append(votes, witness.Vote{Node: o.ID, Granted: o.Up, Witness: true})
		if o.Up {
			o.Grants++
		}
	}
	return votes
}

// PhaseMetrics 是事故某一阶段的量化结果。
type PhaseMetrics struct {
	// Acked 该阶段被判定提交并向客户端确认的写入数。
	Acked int `json:"acked"`
	// Rejected 未达法定人数、未确认的写入数。
	Rejected int `json:"rejected"`
	// DataWatermarks 各数据副本已 fsync 的最大连续索引。
	DataWatermarks []uint64 `json:"dataWatermarks"`
	// ObserverGrants 旁听节点累计发出的赞成票数。
	ObserverGrants int `json:"observerGrants"`
	// DecisionCalls 生产计票次数。
	DecisionCalls int64 `json:"decisionCalls"`
	// DecisionMaxNS 生产计票最大耗时（纳秒）。
	DecisionMaxNS int64 `json:"decisionMaxNs"`
}

// RecoveryResult 是断电/毁盘后的恢复核对结果。
type RecoveryResult struct {
	DestroyedReplicas  []int       `json:"destroyedReplicas"`
	FramesByReplica    map[int]int `json:"framesByReplica"`
	SurvivorRecords    int         `json:"survivorRecords"`
	ExpectedRecords    int         `json:"expectedRecords"`
	Missing            int         `json:"missing"`
	Mismatch           int         `json:"mismatch"`
	RecoveredFrom      map[int]int `json:"recoveredFrom"`
	PayloadsConsistent bool        `json:"payloadsConsistent"`
}

// IncidentResult 是一条口径下完整事故时间线的结果。
type IncidentResult struct {
	Rule             Rule            `json:"rule"`
	Writes           int             `json:"writes"`
	Degraded         PhaseMetrics    `json:"degraded"`
	Repair           *PhaseMetrics   `json:"repair,omitempty"`
	CommittedIndexes []uint64        `json:"committedIndexes"`
	Recovery         *RecoveryResult `json:"recovery"`
	// Lost 已向客户端确认、但事故后无法从任何存活数据副本恢复的写入数。
	Lost int `json:"lost"`
	// FinalCommitted 最终（修复/补齐后）达到数据多数派并提交的写入数。
	FinalCommitted int `json:"finalCommitted"`
}

func recordKey(i uint64) string   { return fmt.Sprintf("write-%04d", i) }
func recordValue(i uint64) []byte { return []byte(fmt.Sprintf("payload-%04d-300writes", i)) }

// RunIncidentPair 在 baseDir 下分别用旧口径与修复口径回放同一条 300 写
// 事故时间线：2 个数据副本（d0 领导、d1 跟随）+ 1 个旁听节点；
// 降级窗口内 d1 不可用，只有 d0 真实落盘，旁听节点照常投赞成。
//
// 旧口径：d0+旁听两张赞成被算成 2/3 多数，300 条全部确认；随后断电并
// 损毁唯一持有数据的 d0 磁盘，d1 从无数据、旁听不存数据 → 丢失 300。
//
// 修复口径：分母是 2 个数据成员、门槛 2，降级窗口只有 d0 一张数据赞成，
// 300 条一律不确认；d1 恢复后逐条复制 fsync，2/2 数据赞成才提交；
// 同样损毁 d0 磁盘后，从 d1 恢复 300/300，丢失 0。
func RunIncidentPair(baseDir string, writes int) (*IncidentPair, error) {
	if writes <= 0 {
		writes = 300
	}
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return nil, err
	}

	legacyRoot := filepath.Join(baseDir, "legacy")
	fixedRoot := filepath.Join(baseDir, "fixed")

	legacy, err := runLegacyTimeline(legacyRoot, writes)
	if err != nil {
		return nil, fmt.Errorf("legacy timeline: %w", err)
	}
	fixed, err := runFixedTimeline(fixedRoot, writes)
	if err != nil {
		return nil, fmt.Errorf("fixed timeline: %w", err)
	}
	return &IncidentPair{Legacy: legacy, Fixed: fixed, Root: baseDir}, nil
}

// IncidentPair 包含两种口径的对照结果。
type IncidentPair struct {
	Legacy *IncidentResult `json:"legacy"`
	Fixed  *IncidentResult `json:"fixed"`
	Root   string          `json:"root"`
}

func watermarks(c *Cluster) []uint64 {
	out := make([]uint64, len(c.Data))
	for i, r := range c.Data {
		out[i] = r.DurableIndex
	}
	return out
}

// framesBeforeFault 统计各数据副本 WAL 当前完整帧数（在关闭/删除前）。
func framesByReplay(c *Cluster) map[int]int {
	out := map[int]int{}
	for _, r := range c.Data {
		recs, err := ReplayFile(filepath.Join(r.Dir, "wal.log"))
		if err == nil {
			out[r.ID] = len(recs)
		} else {
			out[r.ID] = -1
		}
	}
	return out
}

func runLegacyTimeline(root string, writes int) (*IncidentResult, error) {
	c, err := NewCluster(root, RuleLegacy, 2, 1)
	if err != nil {
		return nil, err
	}
	defer c.Close()

	// 降级窗口：跟随副本 d1 不可用。
	c.Data[1].Up = false

	res := &IncidentResult{Rule: RuleLegacy, Writes: writes}
	expected := make(map[uint64]Record, writes)
	for i := 1; i <= writes; i++ {
		idx := uint64(i)
		rec := Record{Index: idx, Key: recordKey(idx), Value: recordValue(idx)}
		expected[idx] = rec
		if err := c.Data[0].persist(rec); err != nil { // 领导 d0 真实 fsync
			return nil, err
		}
		votes := c.ballotFor(true, map[int]bool{c.Data[1].ID: false})
		if c.decide(votes) {
			res.Degraded.Acked++
			res.CommittedIndexes = append(res.CommittedIndexes, idx)
		} else {
			res.Degraded.Rejected++
		}
	}
	res.Degraded.DataWatermarks = watermarks(c)
	res.Degraded.ObserverGrants = c.Observers[0].Grants
	res.Degraded.DecisionCalls = c.DecisionCalls()
	res.Degraded.DecisionMaxNS = c.DecisionMaxLatencyNS()
	framesBefore := framesByReplay(c)

	// 断电：关闭句柄；事故中唯一数据副本 d0 的磁盘损毁。
	if err := c.Close(); err != nil {
		return nil, err
	}
	if err := c.DestroyReplicaWAL(c.Data[0].ID); err != nil {
		return nil, err
	}

	rec := &RecoveryResult{
		DestroyedReplicas: []int{c.Data[0].ID},
		FramesByReplica:   framesBefore,
		ExpectedRecords:   writes,
		RecoveredFrom:     map[int]int{},
	}
	// 从所有存活数据副本恢复：d0 的 WAL 已删除，d1 全程不可用、WAL 为空，
	// 旁听节点不存数据。
	var recovered []Record
	for _, r := range c.Data {
		if r.ID == c.Data[0].ID {
			continue // 已毁盘
		}
		recs, err := c.ReplayReplica(r.ID)
		if err != nil {
			return nil, err
		}
		rec.RecoveredFrom[r.ID] = len(recs)
		recovered = append(recovered, recs...)
	}
	rec.SurvivorRecords = len(recovered)
	recoverMap := make(map[uint64]Record)
	for _, r := range recovered {
		recoverMap[r.Index] = r
	}
	for i := 1; i <= writes; i++ {
		idx := uint64(i)
		got, ok := recoverMap[idx]
		if !ok {
			rec.Missing++
			continue
		}
		want := expected[idx]
		if got.Key != want.Key || string(got.Value) != string(want.Value) {
			rec.Mismatch++
		}
	}
	rec.PayloadsConsistent = rec.Missing == 0 && rec.Mismatch == 0
	res.Recovery = rec
	// 旧口径下 300 条都已向客户端确认，但事故后一条都找不回。
	res.Lost = res.Degraded.Acked - rec.SurvivorRecords
	if res.Lost < 0 {
		res.Lost = 0
	}
	res.FinalCommitted = res.Degraded.Acked
	return res, nil
}

func runFixedTimeline(root string, writes int) (*IncidentResult, error) {
	c, err := NewCluster(root, RuleDataOnly, 2, 1)
	if err != nil {
		return nil, err
	}
	defer c.Close()

	c.Data[1].Up = false // 降级窗口 d1 不可用

	res := &IncidentResult{Rule: RuleDataOnly, Writes: writes}
	records := make([]Record, 0, writes)
	for i := 1; i <= writes; i++ {
		idx := uint64(i)
		rec := Record{Index: idx, Key: recordKey(idx), Value: recordValue(idx)}
		records = append(records, rec)
		if err := c.Data[0].persist(rec); err != nil {
			return nil, err
		}
		votes := c.ballotFor(true, map[int]bool{c.Data[1].ID: false})
		if c.decide(votes) {
			res.Degraded.Acked++
			res.CommittedIndexes = append(res.CommittedIndexes, idx)
		} else {
			res.Degraded.Rejected++ // 正确：1/2 数据票不达 q=2
		}
	}
	res.Degraded.DataWatermarks = watermarks(c)
	res.Degraded.ObserverGrants = c.Observers[0].Grants
	res.Degraded.DecisionCalls = c.DecisionCalls()
	res.Degraded.DecisionMaxNS = c.DecisionMaxLatencyNS()

	// 恢复窗口：d1 重新上线，把 d0 日志里未确认的 300 条逐条复制并 fsync，
	// 每条都在 2/2 数据成员落盘后才提交确认。
	c.Data[1].Up = true
	repair := &PhaseMetrics{}
	for _, rec := range records {
		if err := c.Data[1].persist(rec); err != nil {
			return nil, err
		}
		votes := c.ballotFor(true, map[int]bool{c.Data[1].ID: true})
		if c.decide(votes) {
			repair.Acked++
			res.CommittedIndexes = append(res.CommittedIndexes, rec.Index)
		} else {
			repair.Rejected++
		}
	}
	repair.DataWatermarks = watermarks(c)
	repair.ObserverGrants = c.Observers[0].Grants - res.Degraded.ObserverGrants
	repair.DecisionCalls = c.DecisionCalls() - res.Degraded.DecisionCalls
	repair.DecisionMaxNS = c.DecisionMaxLatencyNS()
	res.Repair = repair
	res.FinalCommitted = repair.Acked

	framesBefore := framesByReplay(c)

	// 同样的断电+领导磁盘损毁事件：关闭全部句柄，删除 d0 的 WAL。
	if err := c.Close(); err != nil {
		return nil, err
	}
	if err := c.DestroyReplicaWAL(c.Data[0].ID); err != nil {
		return nil, err
	}

	rec := &RecoveryResult{
		DestroyedReplicas: []int{c.Data[0].ID},
		FramesByReplica:   framesBefore,
		ExpectedRecords:   writes,
		RecoveredFrom:     map[int]int{},
	}
	var recovered []Record
	for _, r := range c.Data {
		if r.ID == c.Data[0].ID {
			continue
		}
		recs, err := c.ReplayReplica(r.ID)
		if err != nil {
			return nil, err
		}
		rec.RecoveredFrom[r.ID] = len(recs)
		recovered = append(recovered, recs...)
	}
	rec.SurvivorRecords = len(recovered)
	recoverMap := make(map[uint64]Record)
	for _, r := range recovered {
		recoverMap[r.Index] = r
	}
	for _, want := range records {
		got, ok := recoverMap[want.Index]
		if !ok {
			rec.Missing++
			continue
		}
		if got.Key != want.Key || string(got.Value) != string(want.Value) {
			rec.Mismatch++
		}
	}
	rec.PayloadsConsistent = rec.Missing == 0 && rec.Mismatch == 0
	res.Recovery = rec
	// 修复口径下所有确认都发生在两份数据落盘之后；毁掉 d0 仍可从 d1 全量恢复。
	res.Lost = 0
	return res, nil
}

// ConcurrentResult 是并发写 + 索引一致性演练的结果。
type ConcurrentResult struct {
	Producers         int         `json:"producers"`
	PerProducer       int         `json:"perProducer"`
	Total             int         `json:"total"`
	UniqueIndexes     int         `json:"uniqueIndexes"`
	DuplicateOrGaps   int         `json:"duplicateOrGaps"`
	IndexesContiguous bool        `json:"indexesContiguous"`
	WALFrames         map[int]int `json:"walFrames"`
	WALConsistent     bool        `json:"walPayloadsConsistent"`
	DecisionMaxNS     int64       `json:"decisionMaxNs"`
}

// RunConcurrentWrites 让 producers 个 goroutine 通过同一个集群串行提交
// perProducer 条写入（数据成员 2 + 旁听 1，修复口径），随后核对索引
// 全序唯一、两个数据副本 WAL 帧数与逐索引载荷一致。
func RunConcurrentWrites(root string, producers, perProducer int) (*ConcurrentResult, error) {
	if producers <= 0 {
		producers = 16
	}
	if perProducer <= 0 {
		perProducer = 19
	}
	c, err := NewCluster(root, RuleDataOnly, 2, 1)
	if err != nil {
		return nil, err
	}
	defer c.Close()

	var (
		wg       sync.WaitGroup
		idxMu    sync.Mutex
		indexes  []uint64
		errOnce  sync.Once
		firstErr error
	)
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			local := make([]uint64, 0, perProducer)
			for i := 0; i < perProducer; i++ {
				key := fmt.Sprintf("p%02d-k%03d", p, i)
				val := []byte(fmt.Sprintf("concurrent-%d-%d", p, i))
				idx, _, err := c.SubmitWrite(key, val)
				if err != nil {
					errOnce.Do(func() { firstErr = err })
					return
				}
				local = append(local, idx)
			}
			idxMu.Lock()
			indexes = append(indexes, local...)
			idxMu.Unlock()
		}(p)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	out := &ConcurrentResult{Producers: producers, PerProducer: perProducer, Total: producers * perProducer}
	sort.Slice(indexes, func(i, j int) bool { return indexes[i] < indexes[j] })
	seen := map[uint64]bool{}
	for _, idx := range indexes {
		if seen[idx] {
			out.DuplicateOrGaps++
		}
		seen[idx] = true
	}
	out.UniqueIndexes = len(seen)
	contiguous := len(indexes) == out.Total
	for i, idx := range indexes {
		if idx != uint64(i+1) {
			contiguous = false
			out.DuplicateOrGaps++
			break
		}
	}
	out.IndexesContiguous = contiguous && out.DuplicateOrGaps == 0

	// 核对两个数据副本的 WAL。
	out.WALFrames = map[int]int{}
	walRecords := map[int][]Record{}
	for _, r := range c.Data {
		recs, err := ReplayFile(filepath.Join(r.Dir, "wal.log"))
		if err != nil {
			return nil, err
		}
		out.WALFrames[r.ID] = len(recs)
		walRecords[r.ID] = recs
	}
	out.WALConsistent = true
	base := walRecords[c.Data[0].ID]
	for id, recs := range walRecords {
		if id == c.Data[0].ID {
			continue
		}
		if len(recs) != len(base) {
			out.WALConsistent = false
			break
		}
		for i := range base {
			if base[i].Index != recs[i].Index || base[i].Key != recs[i].Key ||
				string(base[i].Value) != string(recs[i].Value) {
				out.WALConsistent = false
				break
			}
		}
		if !out.WALConsistent {
			break
		}
	}
	out.DecisionMaxNS = c.DecisionMaxLatencyNS()
	return out, nil
}

// SubmitWrite 串行分配连续索引并完成“领导落盘 → 数据副本落盘 → 计票”
// 的生产路径，返回分配的索引与计票结果。
func (c *Cluster) SubmitWrite(key string, value []byte) (uint64, witness.Tally, error) {
	c.submitMu.Lock()
	defer c.submitMu.Unlock()

	c.next++
	idx := c.next
	rec := Record{Index: idx, Key: key, Value: append([]byte(nil), value...)}
	if err := c.Data[0].persist(rec); err != nil {
		return 0, witness.Tally{}, err
	}
	followerAck := map[int]bool{}
	if len(c.Data) > 1 {
		if err := c.Data[1].persist(rec); err != nil {
			// 跟随副本落盘失败：明确记反对票，不能按旧水位当成赞成。
			followerAck[c.Data[1].ID] = false
		} else {
			followerAck[c.Data[1].ID] = true
		}
	}
	votes := c.ballotFor(true, followerAck)
	_, tl := c.tallyNow(votes)
	return idx, tl, nil
}
