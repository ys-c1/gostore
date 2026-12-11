package oplog

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// 断号类型。
const (
	// GapMissing 序号跳号：期望 prev+1，实际更大，中间缺了一个或多个序号。
	GapMissing GapKind = "missing"
	// GapDuplicate 重复序号：当前记录与前一条序号相同（基线 TestOplog
	// 中 {1,2,2} 的第三条即此情形）。
	GapDuplicate GapKind = "duplicate"
	// GapBackward 序号回退：当前序号小于前一条。
	GapBackward GapKind = "backward"
)

// GapKind 描述断号的形态。
type GapKind string

// GapInfo 描述日志中第一个（或任意一处）断号。Index 为违规记录在切片/流中的
// 零基下标，面向人的“第几条”用 Position() = Index+1。
type GapInfo struct {
	Index       int     `json:"index"`
	Position    int     `json:"position"`
	Kind        GapKind `json:"kind"`
	PrevSeq     int     `json:"prevSeq"`
	ExpectedSeq int     `json:"expectedSeq"`
	GotSeq      int     `json:"gotSeq"`
	Missing     []int   `json:"missing,omitempty"`
}

// GapError 表示回放在首个断号处按验收要求停止。调用方可用 errors.As 识别。
type GapError struct {
	Gap GapInfo
}

func (e *GapError) Error() string {
	g := e.Gap
	switch g.Kind {
	case GapMissing:
		return fmt.Sprintf("oplog: 第 %d 条记录（下标 %d）断号：前序序号=%d，期望连续序号=%d，实际=%d，缺失序号=%v；回放在断号处停止，越界记录不再执行",
			g.Position, g.Index, g.PrevSeq, g.ExpectedSeq, g.GotSeq, g.Missing)
	case GapDuplicate:
		return fmt.Sprintf("oplog: 第 %d 条记录（下标 %d）断号：序号 %d 与前一条重复（期望 %d）；回放在断号处停止",
			g.Position, g.Index, g.GotSeq, g.ExpectedSeq)
	case GapBackward:
		return fmt.Sprintf("oplog: 第 %d 条记录（下标 %d）断号：序号回退，前序=%d，实际=%d（期望 %d）；回放在断号处停止",
			g.Position, g.Index, g.PrevSeq, g.GotSeq, g.ExpectedSeq)
	default:
		return fmt.Sprintf("oplog: 第 %d 条记录（下标 %d）断号：前序=%d，实际=%d，期望=%d；回放在断号处停止",
			g.Position, g.Index, g.PrevSeq, g.GotSeq, g.ExpectedSeq)
	}
}

// Is 让 errors.Is(err, ErrGap) 成立，方便上层统一判断“因断号停止”。
func (e *GapError) Is(target error) bool { return target == ErrGap }

// ErrGap 是“日志存在断号、回放已在断号处停止”的哨兵错误。
var ErrGap = errors.New("oplog: sequence gap")

// Applier 对一条通过连续性检查的记录执行一次操作。
type Applier func(rec Rec) error

// Source 按顺序产出下一条记录；ok=false 且 err=nil 表示日志结束。
// 流式来源可以按需生成/读取记录，使大日志回放不持有整份切片。
type Source func() (rec Rec, ok bool, err error)

// Result 是一次回放的结果。
type Result struct {
	// Applied 已成功应用的记录数（等于首个断号的零基下标；无断号时等于总条数）。
	Applied int `json:"applied"`
	// StopIndex 回放停止时违规记录的零基下标；正常结束时等于总条数。
	StopIndex int `json:"stopIndex"`
	// Gap 首个断号信息；无断号为 nil。
	Gap *GapInfo `json:"gap,omitempty"`
}

// StoppedAtGap 报告本次回放是否因断号而停止。
func (r Result) StoppedAtGap() bool { return r.Gap != nil }

// newGapInfo 构造一处断号描述。
func newGapInfo(index, prev, got int) GapInfo {
	g := GapInfo{
		Index:       index,
		Position:    index + 1,
		PrevSeq:     prev,
		ExpectedSeq: prev + 1,
		GotSeq:      got,
	}
	switch {
	case got > prev+1:
		g.Kind = GapMissing
		g.Missing = make([]int, 0, got-prev-1)
		for seq := prev + 1; seq < got; seq++ {
			g.Missing = append(g.Missing, seq)
		}
	case got == prev:
		g.Kind = GapDuplicate
	case got < prev:
		g.Kind = GapBackward
	default:
		g.Kind = GapKind("") // 不会发生：仅在 Seq != prev+1 时调用
	}
	return g
}

// Gaps 返回日志中全部断号位置（按出现顺序）。与基线 Gap 不同，它不只返回
// 第一个，用于“14 处断号”这类多点锚点的核验。
func Gaps(rs []Rec) []GapInfo {
	var out []GapInfo
	for i := 1; i < len(rs); i++ {
		if rs[i].Seq != rs[i-1].Seq+1 {
			out = append(out, newGapInfo(i, rs[i-1].Seq, rs[i].Seq))
		}
	}
	return out
}

// Replay 严格按序号连续性回放切片日志：第一条记录作为序号锚点，之后每条
// 记录的 Seq 必须恰好等于前一条 Seq+1。遇到第一个断号立即停止——违规记录
// 及其后的所有记录都不会交给 apply，并返回 *GapError。apply 返回错误或
// ctx 取消时同样立即停止并返回该错误。
//
// Replay 只读取 rs，对同一切片的并发回放是安全的；每个调用方应使用各自的
// 状态/记录器。
func Replay(ctx context.Context, rs []Rec, apply Applier) (Result, error) {
	i := 0
	return ReplayStream(ctx, func() (Rec, bool, error) {
		if i >= len(rs) {
			return Rec{}, false, nil
		}
		rec := rs[i]
		i++
		return rec, true, nil
	}, apply)
}

// ReplayStream 是 Replay 的流式版本：记录由 next 按需供给，引擎本身不缓存
// 整条日志，内存上界与日志长度无关。
func ReplayStream(ctx context.Context, next Source, apply Applier) (Result, error) {
	var (
		prev    int
		hasPrev bool
		applied int
		index   int
	)
	for {
		if err := ctx.Err(); err != nil {
			return Result{Applied: applied, StopIndex: index}, err
		}
		rec, ok, err := next()
		if err != nil {
			return Result{Applied: applied, StopIndex: index}, err
		}
		if !ok {
			return Result{Applied: applied, StopIndex: index}, nil
		}
		if hasPrev && rec.Seq != prev+1 {
			g := newGapInfo(index, prev, rec.Seq)
			return Result{Applied: applied, StopIndex: index, Gap: &g}, &GapError{Gap: g}
		}
		if apply != nil {
			if err := apply(rec); err != nil {
				return Result{Applied: applied, StopIndex: index}, err
			}
		}
		prev = rec.Seq
		hasPrev = true
		applied++
		index++
	}
}

// VersionMismatchError 表示操作携带的序号与状态机当前版本不连续。
type VersionMismatchError struct {
	Version int // 状态机已推进到的版本（最后一条连续序号）
	Want    int // 期望的下一个序号
	Got     int // 实际操作序号
}

func (e *VersionMismatchError) Error() string {
	return fmt.Sprintf("oplog: 错版本操作：状态版本=%d，期望序号=%d，实际序号=%d", e.Version, e.Want, e.Got)
}

// VersionedStore 是按序号推进的版本化状态：只接受 Seq == version+1 的操作。
// 它是回放“错版本为 0”的第二层硬约束——即使回放循环有遗漏，状态机也会
// 拒绝跨版本操作。方法带锁，可被并发调用（每次回放通常使用独立实例）。
type VersionedStore struct {
	mu      sync.Mutex
	version int
	writes  int64
}

// NewVersionedStore 以 baseVersion 为初始版本创建状态（空日志版本为 0 时，
// 第一条 Seq=1 的操作正好匹配）。
func NewVersionedStore(baseVersion int) *VersionedStore {
	return &VersionedStore{version: baseVersion}
}

// Apply 应用一条记录；序号不连续时返回 *VersionMismatchError 且状态不变。
func (s *VersionedStore) Apply(rec Rec) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec.Seq != s.version+1 {
		return &VersionMismatchError{Version: s.version, Want: s.version + 1, Got: rec.Seq}
	}
	s.version = rec.Seq
	s.writes++
	return nil
}

// Version 返回当前状态版本（最后应用的连续序号）。
func (s *VersionedStore) Version() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.version
}

// Writes 返回成功应用的操作数。
func (s *VersionedStore) Writes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

// LegacyReport 是修复前“越过断号继续回放”形态的事故计量。
type LegacyReport struct {
	// Records 日志总条数。
	Records int `json:"records"`
	// Applied 旧回放无条件应用的条数（= Records）。
	Applied int `json:"applied"`
	// Correct 序号恰好接在严格连续前沿之后的应用次数。
	Correct int `json:"correctVersion"`
	// WrongVersion 越过首个断号后、作用在错误版本前沿上的应用次数。
	WrongVersion int `json:"wrongVersion"`
	// FirstGapIndex 首个断号零基下标；无断号为 -1。
	FirstGapIndex int `json:"firstGapIndex"`
	// WrongSeqs 所有错版本应用的序号（按出现顺序）。
	WrongSeqs []int `json:"wrongVersionSeqs"`
}

// LegacyReplay 复现题面事故的旧回放行为：不做断号停止，遍历并执行全部记录
// （apply 的错误在旧路径上被忽略，回放继续）。同时以严格连续前沿为客观
// 判据，逐次判定每次应用是否作用在正确版本上，给出 WrongVersion 计数。
//
// 这是对照实验用的缺陷参照，生产回放路径应使用 Replay。
func LegacyReplay(rs []Rec, apply Applier) LegacyReport {
	rep := LegacyReport{
		Records:       len(rs),
		Applied:       len(rs),
		FirstGapIndex: Gap(rs),
	}
	// 第一条记录作为锚点：前沿初始化为其前一个序号，使首条永远算正确基线。
	frontier := 0
	if len(rs) > 0 {
		frontier = rs[0].Seq - 1
	}
	for _, rec := range rs {
		if apply != nil {
			// 旧形态：无论 apply 返回什么（含版本冲突），循环都继续。
			_ = apply(rec)
		}
		if rec.Seq == frontier+1 {
			frontier = rec.Seq
			rep.Correct++
		} else {
			rep.WrongVersion++
			rep.WrongSeqs = append(rep.WrongSeqs, rec.Seq)
		}
	}
	return rep
}

// ContiguousSource 生成 n 条连续序号 start..start+n-1 的流式来源，不分配
// 日志切片，供大规模回放的时间/内存门禁使用。每次调用返回的 Source 独立，
// 不可被多个 goroutine 共用。
func ContiguousSource(n, start int) Source {
	cur := start
	end := start + n
	return func() (Rec, bool, error) {
		if cur >= end {
			return Rec{}, false, nil
		}
		rec := Rec{Seq: cur, OK: true}
		cur++
		return rec, true, nil
	}
}

// CountApplier 是单 goroutine 热路径用的计数 Applier。
type CountApplier struct{ N int64 }

// Apply 实现 Applier。
func (c *CountApplier) Apply(Rec) error {
	c.N++
	return nil
}
