package logmatch

import (
	"errors"
	"fmt"
	"sync"
)

// 日志安全错误。
var (
	// ErrCommittedProtected 表示截断范围会删除已经提交的条目。
	// 已提交记录在 Raft 中不可被覆盖，这是“零覆盖”的结构防线。
	ErrCommittedProtected = errors.New("logmatch: 拒绝截断已提交前缀")
	// ErrIndexGap 表示追加的索引不连续（出现空洞或重复）。
	ErrIndexGap = errors.New("logmatch: 日志索引必须从 1 连续追加")
	// ErrBadAnchor 表示锚点参数非法（负索引等）。
	ErrBadAnchor = errors.New("logmatch: 非法的 prevLogIndex 锚点")
)

// Verdict 是一次锚点一致性检查的结果。
type Verdict struct {
	// Matched 为 true 当且仅当日志在 PrevIndex 处的任期等于 PrevTerm
	// （索引 0 哨兵要求 PrevTerm==0）。
	Matched bool
	// Missing 表示 PrevIndex 超出日志长度（索引不存在）。
	Missing bool
	// PrevIndex / PrevTerm 是被检查的锚点回显。
	PrevIndex int
	PrevTerm  int
	// LogTerm 是日志在锚点处实际的任期；锚点为 0 或缺失时为 0。
	LogTerm int
	// ConflictIndex / ConflictTerm 是任期不符时的冲突提示
	// （Raft AppendEntries 拒绝应答的 hint），供领导回退 nextIndex。
	ConflictIndex int
	ConflictTerm  int
}

// Log 是一条从索引 1 开始、索引连续的内存日志，带读写锁与提交水位。
//
// 不变量：
//   - entries[i].Index == i+1（切片位置即索引减一，热路径 O(1) 直查）；
//   - commit 是单调不减的已提交水位，committed 前缀为 [1, commit]；
//   - TruncateFrom 永远不会删除 [1, commit] 内的条目。
//
// 所有方法并发安全；匹配检查在 RLock 内完成，1500 条规模下为百纳秒级。
type Log struct {
	mu      sync.RWMutex
	entries []Entry
	commit  int
}

// NewLog 用给定条目构造日志，要求索引从 1 开始且严格连续；传入切片会被复制。
func NewLog(entries ...Entry) (*Log, error) {
	l := &Log{}
	if err := l.replaceAll(entries); err != nil {
		return nil, err
	}
	return l, nil
}

// MustNewLog 同 NewLog，但布局非法时 panic（仅用于确定性场景构造）。
func MustNewLog(entries ...Entry) *Log {
	l, err := NewLog(entries...)
	if err != nil {
		panic(err)
	}
	return l
}

// replaceAll 在写锁内整体替换内容，供构造与场景重建使用。
func (l *Log) replaceAll(entries []Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	cp := make([]Entry, len(entries))
	for i, e := range entries {
		want := i + 1
		if e.Index != want {
			return fmt.Errorf("%w: 位置 %d 期望索引 %d，实际 %d", ErrIndexGap, i, want, e.Index)
		}
		cp[i] = e
	}
	l.entries = cp
	l.commit = 0
	return nil
}

// Len 返回条目数（等于最后一条索引；空日志为 0）。
func (l *Log) Len() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return len(l.entries)
}

// LastIndex 返回最后一条的索引；空日志为 0（Raft 0 号哨兵口径）。
func (l *Log) LastIndex() int { return l.Len() }

// LastTerm 返回最后一条的任期；空日志为 0。
func (l *Log) LastTerm() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.entries) == 0 {
		return 0
	}
	return l.entries[len(l.entries)-1].Term
}

// CommitIndex 返回当前已提交水位。
func (l *Log) CommitIndex() int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.commit
}

// SetCommit 推进提交水位，单调不减；返回设置后的水位。
func (l *Log) SetCommit(index int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if index > l.commit {
		if index > len(l.entries) {
			index = len(l.entries)
		}
		l.commit = index
	}
	return l.commit
}

// EntryAt 返回指定索引的条目；索引 0 返回零值与 true（哨兵位置）。
func (l *Log) EntryAt(index int) (Entry, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if index == 0 {
		return Entry{Index: 0, Term: 0}, true
	}
	if index < 1 || index > len(l.entries) {
		return Entry{}, false
	}
	return l.entries[index-1], true
}

// TermAt 返回指定索引处的任期；索引 0 的任期约定为 0。
func (l *Log) TermAt(index int) (int, bool) {
	e, ok := l.EntryAt(index)
	return e.Term, ok
}

// Snapshot 返回全部条目的副本，调用方修改不影响日志。
func (l *Log) Snapshot() []Entry {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]Entry, len(l.entries))
	copy(out, l.entries)
	return out
}

// CheckAnchor 执行 AppendEntries 的 prevLogIndex/prevLogTerm 一致性检查。
// 这是“任期不符必须拒绝”在日志侧的唯一判定入口，O(1)、无堆分配
// （Verdict 为值返回）。
func (l *Log) CheckAnchor(prevIndex, prevTerm int) Verdict {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return checkAnchorLocked(l.entries, prevIndex, prevTerm)
}

// checkAnchorLocked 要求调用方至少持有读锁。
func checkAnchorLocked(entries []Entry, prevIndex, prevTerm int) Verdict {
	v := Verdict{PrevIndex: prevIndex, PrevTerm: prevTerm}
	if prevIndex < 0 {
		return v // 非法锚点，Matched=false
	}
	if prevIndex == 0 {
		// 空前缀：日志侧任期恒为 0。
		v.LogTerm = 0
		v.Matched = prevTerm == 0
		if !v.Matched {
			v.ConflictIndex = 0
			v.ConflictTerm = 0
		}
		return v
	}
	if prevIndex > len(entries) {
		v.Missing = true
		v.ConflictIndex = len(entries)
		return v
	}
	e := entries[prevIndex-1]
	v.LogTerm = e.Term
	if e.Term == prevTerm {
		v.Matched = true
		return v
	}
	// 任期不符：锁定冲突点，供应答拒绝与领导回退使用。
	v.ConflictIndex = prevIndex
	v.ConflictTerm = e.Term
	return v
}

// Append 分配下一个连续索引并追加一条当前任期的条目，返回写入的条目副本。
// 索引分配与切片追加在同一把写锁内，并发调用得到的索引严格为 1..n
// 各一次，不会重复或留洞。
func (l *Log) Append(term int) Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := Entry{Index: len(l.entries) + 1, Term: term}
	l.entries = append(l.entries, e)
	return e
}

// AppendEntry 追加一条显式索引的条目，要求它正好接在当前日志末尾。
// 场景构造与跟随者“截断后追加领导条目”的调和路径使用。
func (l *Log) AppendEntry(e Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	want := len(l.entries) + 1
	if e.Index != want {
		return fmt.Errorf("%w: 期望索引 %d，得到 %d", ErrIndexGap, want, e.Index)
	}
	l.entries = append(l.entries, e)
	return nil
}

// AppendEntries 批量追加连续条目；任一索引不连续则整体不写入。
func (l *Log) AppendEntries(es []Entry) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	start := len(l.entries)
	for i, e := range es {
		if e.Index != start+i+1 {
			return fmt.Errorf("%w: 批量位置 %d 期望索引 %d，得到 %d", ErrIndexGap, i, start+i+1, e.Index)
		}
	}
	l.entries = append(l.entries, es...)
	return nil
}

// TruncateFrom 删除索引 >= index 的全部条目，返回删除条数。
//
// 安全规则：截断区间一旦与已提交前缀 [1, commit] 相交就返回
// ErrCommittedProtected 且不改动日志。这保证任何调用方（包括有缺陷的
// 应答处理路径）都无法通过本类型覆盖已提交记录。index < 1 按 1 处理。
func (l *Log) TruncateFrom(index int) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if index < 1 {
		index = 1
	}
	if index <= l.commit {
		return 0, fmt.Errorf("%w: 截断起点 %d <= 提交水位 %d", ErrCommittedProtected, index, l.commit)
	}
	removed := len(l.entries) - (index - 1)
	if removed < 0 {
		removed = 0
	}
	l.entries = l.entries[:index-1]
	return removed, nil
}

// ForceTruncateFrom 是仅供事故对照模型（LegacyBaseline）使用的无保护截断，
// 生产代码不得调用。它精确复现旧链路“信任应答后重写日志”的破坏性动作。
func (l *Log) ForceTruncateFrom(index int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if index < 1 {
		index = 1
	}
	removed := len(l.entries) - (index - 1)
	if removed < 0 {
		removed = 0
	}
	l.entries = l.entries[:index-1]
	return removed
}
