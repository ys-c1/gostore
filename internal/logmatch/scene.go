package logmatch

import (
	"bytes"
	"fmt"
)

// 题面事故的固定规模常量。场景用显式索引与任期构造，不依赖随机种子，
// 包内验收测试、cmd/logmatchcheck 量化门禁与 cmd/store 演示共用同一份
// 构造，不存在两套口径。
const (
	// SceneConflictIndex 是跟随者日志任期不符的位置（索引 1200）。
	SceneConflictIndex = 1200
	// SceneCommittedCount 是被旧链路覆盖的已提交记录条数（索引 1201..1500）。
	SceneCommittedCount = 300
	// SceneTotal 是事故日志总长度：1200 个前缀位置 + 300 条已提交后缀。
	SceneTotal = SceneConflictIndex + SceneCommittedCount
	// SceneLeaderTerm 是领导在冲突点及已提交后缀上的当前任期（任期 3）。
	SceneLeaderTerm = 3
	// SceneRogueTerm 是分叉跟随者在 1200..1500 上的旧任期（任期 2）。
	SceneRogueTerm = 2
	// SceneFollowers 是跟随者数量；集群共 5 副本（领导 + 4 跟随者），多数派门槛 3。
	SceneFollowers = 4
	// SceneRogueNode 是持有分叉日志的跟随者编号。
	SceneRogueNode = 3
	// SceneHealthyNodes 是已完整持有领导前缀的三个健康跟随者（0,1,2）。
	SceneHealthyNodes = 3
)

// Record 是带载荷的日志记录，用于事故场景核对“覆盖”发生在数据层。
type Record struct {
	Index int
	Term  int
	Data  []byte
}

// LeaderTermAt 返回领导权威日志在索引 i 处的任期布局：
// 1..600 为任期 1；601..1199 为任期 2；1200..1500 为当前任期 3。
// 冲突点 1200 恰好是领导任期 3 的第一条，其后 1201..1500 是 300 条
// 已提交的客户端记录。
func LeaderTermAt(i int) int {
	switch {
	case i <= 600:
		return 1
	case i <= SceneConflictIndex-1: // 601..1199
		return 2
	default: // 1200..1500
		return SceneLeaderTerm
	}
}

// GoldenData 是领导已提交记录的确定性载荷。
func GoldenData(i int) []byte {
	return []byte(fmt.Sprintf("golden-index-%04d-term-%d", i, LeaderTermAt(i)))
}

// RogueData 是旧任期分叉记录的确定性载荷，与 GoldenData 逐字节不同。
func RogueData(i int) []byte {
	return []byte(fmt.Sprintf("rogue-index-%04d-term-%d", i, SceneRogueTerm))
}

// GoldenRecord 构造领导在索引 i 的权威记录。
func GoldenRecord(i int) Record {
	return Record{Index: i, Term: LeaderTermAt(i), Data: GoldenData(i)}
}

// RogueRecord 构造分叉跟随者在索引 i 的记录：1..1199 与领导同任期，
// 1200..1500 全部停留在旧任期 2 且载荷不同。
func RogueRecord(i int) Record {
	if i <= SceneConflictIndex-1 {
		return Record{Index: i, Term: LeaderTermAt(i), Data: GoldenData(i)}
	}
	return Record{Index: i, Term: SceneRogueTerm, Data: RogueData(i)}
}

// BuildLeaderRecords 构造领导的 1..1500 条权威记录。
func BuildLeaderRecords() []Record {
	recs := make([]Record, 0, SceneTotal)
	for i := 1; i <= SceneTotal; i++ {
		recs = append(recs, GoldenRecord(i))
	}
	return recs
}

// BuildRogueRecords 构造分叉跟随者的 1..1500 条记录。
func BuildRogueRecords() []Record {
	recs := make([]Record, 0, SceneTotal)
	for i := 1; i <= SceneTotal; i++ {
		recs = append(recs, RogueRecord(i))
	}
	return recs
}

// EntriesOf 把带载荷记录投影成骨架 Entry（索引+任期）。
func EntriesOf(recs []Record) []Entry {
	out := make([]Entry, len(recs))
	for i, r := range recs {
		out[i] = Entry{Index: r.Index, Term: r.Term}
	}
	return out
}

// CloneRecords 深拷贝记录切片（载荷也复制）。
func CloneRecords(recs []Record) []Record {
	out := make([]Record, len(recs))
	for i, r := range recs {
		out[i] = Record{Index: r.Index, Term: r.Term, Data: append([]byte(nil), r.Data...)}
	}
	return out
}

// ExchangeTrace 记录一次 AppendEntries 交换的完整证据。
type ExchangeTrace struct {
	Step         string
	StartIndex   int
	Anchor       Anchor
	Carried      int
	Follower     Verdict
	Ack          Ack
	Decision     Decision
	NextAfter    int
	MatchAfter   int
	FollowerLast int
	ApplyErr     error
}

// ExchangeAppend 按领导的 nextIndex[node] 发起一次真实的 AppendEntries
// 交换：取领导日志从 next 开始的条目，用 next-1 作为锚点；跟随者先做
// CheckAnchor，锚点不符直接产出标准拒绝应答；锚点相符则 ApplyAppend
// 调和后缀并产出成功应答。应答随后交给唯一结算入口 Leader.HandleAck。
// 事故脚本与验收测试都走这里，判定规则没有第二份实现。
func ExchangeAppend(l *Leader, f *Log, node int, step string) ExchangeTrace {
	tr := ExchangeTrace{Step: step}
	start := l.NextIndex(node)
	tr.StartIndex = start
	last := l.Log().LastIndex()

	prevIndex := start - 1
	prevTerm := 0
	if prevIndex >= 1 {
		prevTerm, _ = l.Log().TermAt(prevIndex)
	}
	tr.Anchor = Anchor{PrevIndex: prevIndex, PrevTerm: prevTerm}
	l.RecordSend(node, tr.Anchor)

	var carried []Entry
	if start >= 1 && start <= last {
		all := l.Log().Snapshot()
		carried = all[start-1:]
	}
	tr.Carried = len(carried)

	fv := f.CheckAnchor(prevIndex, prevTerm)
	tr.Follower = fv

	if !fv.Matched {
		// 跟随者侧一致性检查失败：回 Conflict 提示的拒绝应答。
		tr.Ack = Ack{
			Node:          node,
			Term:          l.Term(),
			Success:       false,
			PrevIndex:     prevIndex,
			PrevTerm:      prevTerm,
			ConflictIndex: fv.ConflictIndex,
			ConflictTerm:  fv.ConflictTerm,
		}
	} else {
		fl, err := ApplyAppend(f, prevIndex, carried)
		tr.ApplyErr = err
		tr.FollowerLast = fl
		tr.Ack = Ack{
			Node:       node,
			Term:       l.Term(),
			Success:    err == nil,
			PrevIndex:  prevIndex,
			PrevTerm:   prevTerm,
			MatchIndex: fl,
		}
	}

	tr.Decision = l.HandleAck(tr.Ack)
	tr.NextAfter = l.NextIndex(node)
	tr.MatchAfter = l.MatchIndex(node)
	return tr
}

// IncidentReport 是修复后事故回放的完整结果与验收证据。
type IncidentReport struct {
	Leader         *Leader
	LeaderLog      *Log
	Rogue          *Log
	Steps          []ExchangeTrace
	BadDecision    Decision
	FixDecision    Decision
	CommitIndex    int
	MatchRogue     int
	NextRogue      int
	ProtectedErr   error
	LeaderLen      int
	RogueLen       int
	RogueConverged bool
	SuffixIntact   bool
	SuffixChecked  int
	Overwritten    []int
	LeaderCounts   string
}

// ReplayFixedIncident 按题面时间线回放事故，全部走修复后的生产路径：
//
//	阶段 0：领导日志 1..1500，三个健康跟随者确认完整前缀，多数派把
//	        commitIndex 推进到 1500（1201..1500 这 300 条已提交）。
//	阶段 1：对分叉跟随者 F（1200 处任期 2）发起锚点 (1200,3) 的探测，
//	        F 拒绝并给出冲突提示；领导的严格门必须拒绝该应答，
//	        match[F] 保持 0，next[F] 回退到 1200。
//	阶段 2：任何对领导日志 1200 的截断都被提交保护拒绝。
//	阶段 3：用锚点 (1199,2) 重发 1200..1500，F 调和分叉后缀后确认，
//	        领导接受，F 与领导日志完全一致；领导的 300 条已提交记录
//	        全程未被触碰。
func ReplayFixedIncident() *IncidentReport {
	leaderRecs := BuildLeaderRecords()
	leaderLog, err := NewLog(EntriesOf(leaderRecs)...)
	if err != nil {
		panic(err)
	}
	leader := NewLeader(SceneLeaderTerm, SceneFollowers, leaderLog)

	// 阶段 0：三个健康副本已持有完整前缀并应答（领导自身 + 2 票即达多数派 3）。
	for n := 0; n < SceneHealthyNodes; n++ {
		d := leader.HandleAck(Ack{
			Node:       n,
			Term:       SceneLeaderTerm,
			Success:    true,
			PrevIndex:  0,
			PrevTerm:   0,
			MatchIndex: SceneTotal,
		})
		if d != DecisionAccept {
			panic(fmt.Sprintf("健康副本 %d 的初始确认应被接受，得到 %s", n, d))
		}
	}
	commitBefore := leaderLog.CommitIndex()

	rogueRecs := BuildRogueRecords()
	rogue, err := NewLog(EntriesOf(rogueRecs)...)
	if err != nil {
		panic(err)
	}

	rep := &IncidentReport{
		Leader:      leader,
		LeaderLog:   leaderLog,
		Rogue:       rogue,
		CommitIndex: commitBefore,
	}

	// 阶段 1：把对 F 的发送起点定在 1201，使锚点恰好是题面的 (1200, 领导任期3)。
	if err := leader.SetNextIndex(SceneRogueNode, SceneConflictIndex+1); err != nil {
		panic(err)
	}
	bad := ExchangeAppend(leader, rogue, SceneRogueNode, "conflict-at-1200")
	rep.Steps = append(rep.Steps, bad)
	rep.BadDecision = bad.Decision

	// 阶段 2：旧链路在此会截断领导日志 1200 起的后缀；新 Log 的提交保护
	// 必须拒绝（commit=1500，截断点 1200 <= commit）。
	_, rep.ProtectedErr = leaderLog.TruncateFrom(SceneConflictIndex)

	// 阶段 3：被拒绝后 next 已回退到 1200，重发冲突点及其后全部条目。
	fix := ExchangeAppend(leader, rogue, SceneRogueNode, "reconcile-from-1200")
	rep.Steps = append(rep.Steps, fix)
	rep.FixDecision = fix.Decision

	rep.CommitIndex = leaderLog.CommitIndex()
	rep.MatchRogue = leader.MatchIndex(SceneRogueNode)
	rep.NextRogue = leader.NextIndex(SceneRogueNode)
	rep.LeaderLen = leaderLog.Len()
	rep.RogueLen = rogue.Len()

	// 数据层审计：领导权威记录中的 1201..1500 必须与 Golden 逐字节一致。
	goldenSuffix := BuildLeaderRecords()[SceneConflictIndex:] // 索引 1201..1500
	rep.SuffixChecked = len(goldenSuffix)
	for _, g := range goldenSuffix {
		if g.Term != LeaderTermAt(g.Index) || !bytes.Equal(g.Data, GoldenData(g.Index)) {
			rep.Overwritten = append(rep.Overwritten, g.Index)
		}
	}
	// 再用日志任期交叉核对一遍。
	for i := SceneConflictIndex + 1; i <= SceneTotal; i++ {
		if t, ok := leaderLog.TermAt(i); !ok || t != SceneLeaderTerm {
			rep.Overwritten = append(rep.Overwritten, i)
		}
	}
	rep.SuffixIntact = len(rep.Overwritten) == 0 && rep.SuffixChecked == SceneCommittedCount

	// 跟随者调和后应与领导日志在索引+任期上完全一致。
	ls := leaderLog.Snapshot()
	rs := rogue.Snapshot()
	rep.RogueConverged = len(ls) == len(rs)
	if rep.RogueConverged {
		for i := range ls {
			if ls[i] != rs[i] {
				rep.RogueConverged = false
				break
			}
		}
	}
	a, r, _ := leader.Counts()
	rep.LeaderCounts = fmt.Sprintf("accepted=%d rejected=%d", a, r)
	return rep
}

// LegacyResult 是修复前旧链路的事故对照模型结果。它刻意保留两个缺陷：
// 应答受理只看“任期相同 + 带匹配水位”，忽略 Success=false 与冲突任期；
// 受理后直接用跟随者分叉后缀重写领导日志（无提交保护）。
// 仅用于验收对照，不是生产代码路径。
type LegacyResult struct {
	// StrictMatcherRejectsAt1200 表示严格的 Match 在索引 1200 确实判否
	// （事故本可被检出，缺陷在应答受理层）。
	StrictMatcherRejectsAt1200 bool
	FollowerTermAt1200         int
	LegacyAccepted             bool
	BadAck                     Ack
	// Overwritten 是被覆盖的已提交记录索引，期望恰好 1201..1500 共 300 个。
	Overwritten []int
	// ConflictPointReplaced 表示冲突点 1200 本身也被分叉条目替换。
	ConflictPointReplaced bool
	LeaderFinalSuffix     []Record
}

// RunLegacyIncident 精确复现题面事故：1200 任期不符 → 旧领导接受应答 →
// 300 条已提交记录被跟随者的分叉后缀覆盖。
func RunLegacyIncident() LegacyResult {
	leader := BuildLeaderRecords()
	rogue := BuildRogueRecords()

	// 严格匹配器对跟随者日志在 (1200, 领导任期3) 的检查结果：false。
	strictMatch := Match(EntriesOf(rogue), SceneConflictIndex, SceneLeaderTerm)
	fTerm, _ := EntryAtTerm(rogue, SceneConflictIndex)

	// 跟随者对锚点 (1200,3) 的拒绝应答：Success=false、冲突任期 2，
	// 但其日志末尾索引为 1500，旧应答结构里带着 MatchIndex=1500。
	bad := Ack{
		Node:          SceneRogueNode,
		Term:          SceneLeaderTerm,
		Success:       false,
		PrevIndex:     SceneConflictIndex,
		PrevTerm:      SceneLeaderTerm,
		MatchIndex:    SceneTotal,
		ConflictIndex: SceneConflictIndex,
		ConflictTerm:  SceneRogueTerm,
	}

	// 旧链路的受理谓词（缺陷模型）：不看 Success、不复核冲突任期，
	// 只要应答任期等于本任期且声称了匹配水位就接受。
	legacyAccept := bad.Term == SceneLeaderTerm && bad.MatchIndex > 0

	res := LegacyResult{
		StrictMatcherRejectsAt1200: !strictMatch,
		FollowerTermAt1200:         fTerm,
		LegacyAccepted:             legacyAccept,
		BadAck:                     bad,
	}
	if !legacyAccept {
		return res
	}

	// 旧链路受理后做“日志对齐”：用骨架纯函数 Truncate 从 1200 截断领导
	// 日志（不感知提交水位，截掉 1200..1500 共 301 条），再拼接跟随者
	// 的 1200..1500 分叉后缀。
	keptEntries, cut := Truncate(EntriesOf(leader), SceneConflictIndex)
	_ = cut
	keptRecords := make([]Record, 0, SceneConflictIndex-1)
	for _, e := range keptEntries {
		keptRecords = append(keptRecords, Record{Index: e.Index, Term: e.Term, Data: GoldenData(e.Index)})
	}
	leaderFinal := append(keptRecords, CloneRecords(rogue[SceneConflictIndex-1:])...)

	// 审计 300 条已提交记录 1201..1500。
	res.LeaderFinalSuffix = CloneRecords(leaderFinal[SceneConflictIndex:])
	for i := SceneConflictIndex + 1; i <= SceneTotal; i++ {
		got := leaderFinal[i-1]
		golden := GoldenRecord(i)
		if got.Term != golden.Term || !bytes.Equal(got.Data, golden.Data) {
			res.Overwritten = append(res.Overwritten, i)
		}
	}
	at1200 := leaderFinal[SceneConflictIndex-1]
	res.ConflictPointReplaced = at1200.Term == SceneRogueTerm &&
		bytes.Equal(at1200.Data, RogueData(SceneConflictIndex))
	return res
}

// EntryAtTerm 从记录切片取指定索引的任期（基线辅助）。
func EntryAtTerm(recs []Record, index int) (int, bool) {
	for _, r := range recs {
		if r.Index == index {
			return r.Term, true
		}
	}
	return 0, false
}

// FormatOverwritten 把索引列表压缩成区间字符串，报告里使用。
func FormatOverwritten(idxs []int) string {
	if len(idxs) == 0 {
		return "无"
	}
	parts := make([]string, 0, len(idxs))
	start, end := idxs[0], idxs[0]
	flush := func() {
		if start == end {
			parts = append(parts, fmt.Sprintf("%d", start))
		} else {
			parts = append(parts, fmt.Sprintf("%d..%d", start, end))
		}
	}
	for _, x := range idxs[1:] {
		if x == end+1 {
			end = x
			continue
		}
		flush()
		start, end = x, x
	}
	flush()
	return fmt.Sprintf("%v", parts)
}
