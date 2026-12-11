package leaderlease

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
)

// ErrStaleTerm 共享日志的任期栅栏拒绝：写入记录的任期低于日志已见到的
// 最高领导任期。它是租约闸门之外的第二层 fencing 防御。
var ErrStaleTerm = errors.New("leaderlease: append rejected by log term fence")

// Record 是一条写入记录（日志帧）。Seq 由 Log 分配，是单条共享日志内的
// 连续位置；Term/Leader 是写它的领导身份（fencing token）。
type Record struct {
	Seq    int64
	Term   int64
	Leader int
	Key    string
	Value  []byte
	AtMS   int64
}

// Clone 返回记录的深拷贝（值载荷也复制），供分析/报告在锁外安全使用。
func (r Record) Clone() Record {
	cp := r
	if r.Value != nil {
		cp.Value = append([]byte(nil), r.Value...)
	}
	return cp
}

// Log 是所有领导共享的一条追加式日志。它自身带任期栅栏：
// 一旦更高任期的领导写入（或显式 AdvanceTerm），更低任期的记录一律拒绝，
// 从数据结构上保证两个领导的分支不可能同时落入同一条日志。
type Log struct {
	mu      sync.Mutex
	records []Record
	maxTerm int64
}

// NewLog 创建空共享日志。
func NewLog() *Log { return &Log{} }

// AdvanceTerm 显式推进日志已知的最高任期（新领导选出并通知日志层）。
func (l *Log) AdvanceTerm(term int64) {
	l.mu.Lock()
	if term > l.maxTerm {
		l.maxTerm = term
	}
	l.mu.Unlock()
}

// MaxTerm 返回日志当前最高任期。
func (l *Log) MaxTerm() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.maxTerm
}

// Len 返回日志帧数。
func (l *Log) Len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.records)
}

// Append 追加一条记录并分配连续 Seq。任期低于 maxTerm 时返回 ErrStaleTerm。
func (l *Log) Append(r Record) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r.Term < l.maxTerm {
		return 0, fmt.Errorf("%w: record term=%d < log maxTerm=%d", ErrStaleTerm, r.Term, l.maxTerm)
	}
	if r.Term > l.maxTerm {
		l.maxTerm = r.Term
	}
	l.records = append(l.records, r)
	l.records[len(l.records)-1].Seq = int64(len(l.records))
	return l.records[len(l.records)-1].Seq, nil
}

// Get 按 Seq 取回记录副本；Seq 不存在时返回 false。
func (l *Log) Get(seq int64) (Record, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if seq < 1 || int(seq) > len(l.records) {
		return Record{}, false
	}
	return l.records[seq-1].Clone(), true
}

// Records 返回日志的快照拷贝（Record 结构体与载荷均复制）。
func (l *Log) Records() []Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Record, len(l.records))
	for i, r := range l.records {
		out[i] = r.Clone()
	}
	return out
}

// Store 把权威租约闸门与共享日志组合成写入口：每次 Write 都在 Gate 的
// 临界区内完成租约判定与日志追加，过期/被栅栏的领导一条都落不进来。
type Store struct {
	Gate *Gate
	Log  *Log
}

// NewStore 组合闸门与日志。
func NewStore(g *Gate, log *Log) *Store {
	return &Store{Gate: g, Log: log}
}

// Write 在闸门当前时钟时刻准入并追加一条记录。被拒绝时返回的错误可用
// errors.Is 判定为 ErrLeaseExpired / ErrFenced / ErrNoLease / ErrStaleTerm。
//
// 注意：term/leader 在进入 Gate.Commit 临界区之前捕获——Commit 持有着
// 闸门锁执行提交回调，回调内不得再调用 Gate 的加锁方法（Mutex 不可重入）。
func (s *Store) Write(key string, value []byte) (Record, error) {
	now := s.Gate.NowMS()
	term := s.Gate.Term()
	leader := s.Gate.LeaderID()
	payload := append([]byte(nil), value...)
	seq, err := s.Gate.Commit(now, func() (int64, error) {
		return s.Log.Append(Record{
			Term:   term,
			Leader: leader,
			Key:    key,
			Value:  payload,
			AtMS:   now,
		})
	})
	if err != nil {
		return Record{}, err
	}
	rec, ok := s.Log.Get(seq)
	if !ok {
		return Record{}, fmt.Errorf("leaderlease: appended seq %d vanished", seq)
	}
	return rec, nil
}

// ForkCount 按日志位置（第 i 条对第 i 条）比较两个领导分支，返回出现
// 分叉的位置数：同一位置两边都有记录，但领导/任期或载荷不同即计一次分叉。
// 题面中旧领导分支 300 条与新领导分支 300 条在 1..300 全部冲突，
// 旧基线 ForkCount 恰为 300；修复后旧分支接受数为 0，ForkCount 为 0。
func ForkCount(a, b []Record) int {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	forks := 0
	for i := 0; i < n; i++ {
		x, y := a[i], b[i]
		if x.Leader != y.Leader || x.Term != y.Term ||
			x.Key != y.Key || !bytes.Equal(x.Value, y.Value) {
			forks++
		}
	}
	return forks
}

// ChainReport 描述一条共享日志是否构成单一一致链条。
type ChainReport struct {
	Length          int
	SeqsContiguous  bool
	UniqueKeys      bool
	MinTerm         int64
	Leaders         map[int]int // leader -> 帧数
	Terms           map[int64]int
	StaleTermFrames int
}

// InspectChain 校验共享日志：Seq 是否恰为 1..n、键是否唯一、
// 是否混入低于栅栏任期的帧，并统计领导/任期分布。
func InspectChain(rs []Record, fenceTerm int64) ChainReport {
	r := ChainReport{Leaders: map[int]int{}, Terms: map[int64]int{}}
	r.Length = len(rs)
	r.SeqsContiguous = true
	r.UniqueKeys = true
	keys := map[string]struct{}{}
	for i, rec := range rs {
		if rec.Seq != int64(i+1) {
			r.SeqsContiguous = false
		}
		if _, dup := keys[rec.Key]; dup {
			r.UniqueKeys = false
		}
		keys[rec.Key] = struct{}{}
		r.Leaders[rec.Leader]++
		r.Terms[rec.Term]++
		if rec.Term < fenceTerm {
			r.StaleTermFrames++
		}
		if i == 0 || rec.Term < r.MinTerm {
			r.MinTerm = rec.Term
		}
	}
	return r
}
