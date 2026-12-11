package logmatch

import (
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

// 验收口径与题面六条一一对应：
//  1. 索引 1200 任期不符必须拒绝；
//  2. 300 条已提交记录零覆盖（含旧基线精确复现 300 覆盖，证明场景有效）；
//  3. 匹配检查 p99 <= 0.1ms；
//  4. 常驻内存 <= 16MB（由 cmd/logmatchcheck 的 VmHWM 门禁量化）；
//  5. 并发追加观测到的索引一致（16 worker x75 = 1200，索引 1..1200 各一次）；
//  6. 索引为 0 的边界不退化。
//
// 包内测试与 cmd/logmatchcheck 共用 scene.go / concurrency.go 的同一份
// 确定性构造，不存在两套口径。

func TestAcceptance_IndexZeroBoundary(t *testing.T) {
	// 骨架纯函数的 0 号边界：旧实现 Match(log,0,0) 必然 false（日志索引从 1 开始）。
	if !Match(nil, 0, 0) {
		t.Fatal("空日志 + 锚点 (0,0) 必须匹配空前缀")
	}
	big := EntriesOf(BuildLeaderRecords())
	if !Match(big, 0, 0) {
		t.Fatal("1500 条日志 + 锚点 (0,0) 必须匹配空前缀")
	}
	if Match(big, 0, 1) {
		t.Fatal("锚点 (0,1) 任期非 0 必须不匹配")
	}
	if Match(big, 0, SceneLeaderTerm) {
		t.Fatal("锚点 (0,3) 必须不匹配（0 号位置任期约定为 0）")
	}
	if matched, applicable := MatchAt(big, 0, 0); !applicable || !matched {
		t.Fatalf("MatchAt(0,0) 异常：matched=%v applicable=%v", matched, applicable)
	}
	if Match(big, -1, 0) {
		t.Fatal("负索引是非法锚点，不得匹配")
	}

	// 带状态 Log 的 0 边界与空日志追加起点。
	empty := MustNewLog()
	if empty.LastIndex() != 0 || empty.Len() != 0 {
		t.Fatalf("空 Log 的 LastIndex/Len 应为 0，得到 %d/%d", empty.LastIndex(), empty.Len())
	}
	v := empty.CheckAnchor(0, 0)
	if !v.Matched || v.LogTerm != 0 {
		t.Fatalf("空日志 CheckAnchor(0,0) 应匹配且 LogTerm=0：%+v", v)
	}
	if v := empty.CheckAnchor(0, 2); v.Matched {
		t.Fatal("空日志 CheckAnchor(0,2) 不应匹配")
	}
	e := empty.Append(SceneLeaderTerm)
	if e.Index != 1 {
		t.Fatalf("空日志首次 Append 的索引必须是 1，得到 %d", e.Index)
	}
	if v := empty.CheckAnchor(0, 0); !v.Matched {
		t.Fatal("追加后 (0,0) 空前缀锚点仍必须匹配")
	}

	// 骨架既有约定不被破坏：纯 LastIndex(nil) == -1。
	if LastIndex(nil) != -1 {
		t.Fatal("骨架 LastIndex(nil) 必须保持 -1")
	}
}

func TestAcceptance_TermMismatchAt1200Rejected(t *testing.T) {
	rogue := MustNewLog(EntriesOf(BuildRogueRecords())...)

	// 日志侧：1200 处领导任期 3、跟随者任期 2，严格检查必须判否并给冲突提示。
	v := rogue.CheckAnchor(SceneConflictIndex, SceneLeaderTerm)
	if v.Matched {
		t.Fatal("索引 1200 任期 2 != 领导任期 3，检查不得通过")
	}
	if v.ConflictIndex != SceneConflictIndex || v.ConflictTerm != SceneRogueTerm || v.LogTerm != SceneRogueTerm {
		t.Fatalf("冲突提示错误：%+v", v)
	}
	if Match(EntriesOf(BuildRogueRecords()), SceneConflictIndex, SceneLeaderTerm) {
		t.Fatal("纯 Match 对 (1200,3) 必须返回 false")
	}
	// 同一索引上任期相等的锚点仍应通过（1199 处双方都是任期 2）。
	if !rogue.CheckAnchor(SceneConflictIndex-1, 2).Matched {
		t.Fatal("1199 处任期一致，锚点应匹配")
	}

	// 端到端事故回放：第一个交换就是题面的坏应答。
	rep := ReplayFixedIncident()
	if rep.BadDecision != DecisionRejectFailure {
		t.Fatalf("1200 任期不符的应答必须被拒绝，实际结论=%s(%d)", rep.BadDecision, rep.BadDecision)
	}
	bad := rep.Steps[0]
	if bad.Ack.ConflictIndex != SceneConflictIndex || bad.Ack.ConflictTerm != SceneRogueTerm {
		t.Fatalf("坏应答冲突字段不对：%+v", bad.Ack)
	}
	if bad.MatchAfter != 0 {
		t.Fatalf("被拒绝的应答不得推进 matchIndex[F]，实际=%d", bad.MatchAfter)
	}
	if bad.NextAfter != SceneConflictIndex {
		t.Fatalf("拒绝后 nextIndex 必须回退到冲突点 1200，实际=%d", bad.NextAfter)
	}
	// 纠偏成功后 F 才匹配到 1500。
	if rep.Leader.MatchIndex(SceneRogueNode) != SceneTotal {
		t.Fatalf("最终 F 应在纠偏后匹配到 1500，实际=%d", rep.MatchRogue)
	}

	// 领导侧硬门的直接矩阵：即使应答伪装成 Success=true，只要回显锚点任期
	// 与领导日志不符，也必须拒绝且不推进。
	leaderLog := MustNewLog(EntriesOf(BuildLeaderRecords())...)
	ld := NewLeader(SceneLeaderTerm, SceneFollowers, leaderLog)
	d := ld.HandleAck(Ack{
		Node: SceneRogueNode, Term: SceneLeaderTerm, Success: true,
		PrevIndex: SceneConflictIndex, PrevTerm: SceneRogueTerm, // 谎称 1200 处是任期 2
		MatchIndex: SceneTotal,
	})
	if d != DecisionRejectAnchor {
		t.Fatalf("伪装成功但锚点任期不符必须 DecisionRejectAnchor，得到 %s", d)
	}
	if ld.MatchIndex(SceneRogueNode) != 0 {
		t.Fatal("锚点不符的成功应答不得推进 matchIndex")
	}

	// 越界锚点的拒绝应答走 RejectAnchor。
	d = ld.HandleAck(Ack{Node: 0, Term: SceneLeaderTerm, Success: false, PrevIndex: 9999, PrevTerm: 1})
	if d != DecisionRejectAnchor {
		t.Fatalf("越界锚点拒绝结论应为 RejectAnchor，得到 %s", d)
	}
}

func TestAcceptance_ZeroCommittedOverwrite(t *testing.T) {
	rep := ReplayFixedIncident()

	if rep.CommitIndex != SceneTotal {
		t.Fatalf("事故前后提交水位都应为 1500，实际=%d", rep.CommitIndex)
	}
	if !rep.SuffixIntact || rep.SuffixChecked != SceneCommittedCount {
		t.Fatalf("300 条已提交后缀必须全部完好：checked=%d overwritten=%v", rep.SuffixChecked, rep.Overwritten)
	}
	if len(rep.Overwritten) != 0 {
		t.Fatalf("已提交记录出现覆盖索引：%v", rep.Overwritten)
	}
	if rep.LeaderLen != SceneTotal {
		t.Fatalf("领导日志长度必须保持 1500，实际=%d", rep.LeaderLen)
	}
	// 提交保护必须真的拦住旧链路那次截断，而不是仅在场景里跳过。
	if !errors.Is(rep.ProtectedErr, ErrCommittedProtected) {
		t.Fatalf("对 commit=1500 的日志从 1200 截断必须返回 ErrCommittedProtected，得到 %v", rep.ProtectedErr)
	}
	for i := SceneConflictIndex + 1; i <= SceneTotal; i++ {
		term, ok := rep.LeaderLog.TermAt(i)
		if !ok || term != SceneLeaderTerm {
			t.Fatalf("已提交索引 %d 任期被改变：term=%d ok=%v", i, term, ok)
		}
	}
	// 保护被拒后日志切片原样保留。
	if rep.LeaderLog.Len() != SceneTotal {
		t.Fatal("被保护拒绝的截断不得改动日志长度")
	}

	// 对照基线：旧模型必须精确复现“接受坏应答 → 覆盖恰好 300 条”。
	legacy := RunLegacyIncident()
	if !legacy.StrictMatcherRejectsAt1200 {
		t.Fatal("基线前提不成立：严格匹配器应在 1200 判否")
	}
	if legacy.FollowerTermAt1200 != SceneRogueTerm {
		t.Fatalf("基线跟随者 1200 任期应为 2，实际=%d", legacy.FollowerTermAt1200)
	}
	if !legacy.LegacyAccepted {
		t.Fatal("旧受理谓词应接受该应答（事故复现前提）")
	}
	if len(legacy.Overwritten) != SceneCommittedCount {
		t.Fatalf("旧链路应覆盖恰好 300 条，实际=%d（%s）", len(legacy.Overwritten), FormatOverwritten(legacy.Overwritten))
	}
	want := make([]int, SceneCommittedCount)
	for k := range want {
		want[k] = SceneConflictIndex + 1 + k
	}
	if !sort.IntsAreSorted(legacy.Overwritten) || fmt.Sprint(legacy.Overwritten) != fmt.Sprint(want) {
		t.Fatalf("被覆盖索引必须恰好是 1201..1500，实际=%v", legacy.Overwritten)
	}
	if !legacy.ConflictPointReplaced {
		t.Fatal("旧链路下冲突点 1200 本身也应被分叉条目替换")
	}
	// 被覆盖后的载荷确实变成 rogue 载荷（数据层证据，不只是任期变化）。
	if len(legacy.LeaderFinalSuffix) != SceneCommittedCount {
		t.Fatalf("基线后缀记录数应为 300，实际=%d", len(legacy.LeaderFinalSuffix))
	}
	for _, r := range legacy.LeaderFinalSuffix {
		if r.Term != SceneRogueTerm || string(r.Data) != string(RogueData(r.Index)) {
			t.Fatalf("基线索引 %d 未变成分叉数据：term=%d data=%q", r.Index, r.Term, r.Data)
		}
	}
}

func TestAcceptance_FixedReplayConverges(t *testing.T) {
	rep := ReplayFixedIncident()
	if rep.FixDecision != DecisionAccept {
		t.Fatalf("纠偏交换应被接受，得到 %s", rep.FixDecision)
	}
	if !rep.RogueConverged {
		ls := rep.LeaderLog.Snapshot()
		rs := rep.Rogue.Snapshot()
		for i := range ls {
			if i >= len(rs) || ls[i] != rs[i] {
				got := Entry{}
				if i < len(rs) {
					got = rs[i]
				}
				t.Fatalf("跟随者未在索引 %d 收敛：leader=%+v rogue=%+v", i+1, ls[i], got)
			}
		}
		t.Fatal("纠偏后分叉跟随者必须与领导日志逐条一致")
	}
	if rep.RogueLen != SceneTotal || rep.MatchRogue != SceneTotal {
		t.Fatalf("跟随者长度/匹配应为 1500/1500，实际 len=%d match=%d", rep.RogueLen, rep.MatchRogue)
	}
	// 确定性：再跑一次完整场景，结论与计数完全一致。
	again := ReplayFixedIncident()
	if again.BadDecision != rep.BadDecision || again.FixDecision != rep.FixDecision ||
		again.SuffixIntact != rep.SuffixIntact || len(again.Overwritten) != 0 ||
		!again.RogueConverged {
		t.Fatal("事故回放不确定，两次结果不一致")
	}
	l1 := RunLegacyIncident()
	l2 := RunLegacyIncident()
	if fmt.Sprint(l1.Overwritten) != fmt.Sprint(l2.Overwritten) {
		t.Fatal("旧基线回放不确定")
	}
}

func TestAcceptance_QuorumBoundaryMatrix(t *testing.T) {
	// n=1..9 副本、严格多数派 q=n/2+1；对每个实际持有索引 100 的副本数
	// acks=1..n 验证提交水位。领导自身恒持 100，其余 acks-1 个由跟随者
	// 应答结算；q-1/q/q+1 边界自然落在遍历中（n=1 时 q=1）。
	for n := 1; n <= 9; n++ {
		q := n/2 + 1
		if got := NewLeader(1, n-1, MustNewLog()).Quorum(); got != q {
			t.Fatalf("n=%d Quorum()=%d，期望 %d", n, got, q)
		}
		for acks := 1; acks <= n; acks++ {
			l := NewLeader(1, n-1, MustNewLog(makeContiguous(100, 1)...))
			followerAcks := acks - 1 // 领导自己算一票
			for node := 0; node < followerAcks; node++ {
				d := l.HandleAck(Ack{Node: node, Term: 1, Success: true, PrevIndex: 0, PrevTerm: 0, MatchIndex: 100})
				if d != DecisionAccept {
					t.Fatalf("n=%d acks=%d node=%d 应答应接受：%s", n, acks, node, d)
				}
			}
			l.advanceCommit() // 覆盖“仅领导自身”这一没有应答流入的边界
			wantCommit := 0
			if acks >= q {
				wantCommit = 100
			}
			if got := l.Log().CommitIndex(); got != wantCommit {
				t.Fatalf("n=%d q=%d acks=%d：commit=%d 期望 %d", n, q, acks, got, wantCommit)
			}
		}
	}
}

// makeContiguous 生成 1..n、任期 term 的连续条目。
func makeContiguous(n, term int) []Entry {
	out := make([]Entry, n)
	for i := range out {
		out[i] = Entry{Index: i + 1, Term: term}
	}
	return out
}

func TestAcceptance_AckTermAndRangeRules(t *testing.T) {
	log := MustNewLog(makeContiguous(10, 2)...)
	l := NewLeader(2, 3, log)

	// 更高任期：降级，不推进匹配。
	d := l.HandleAck(Ack{Node: 0, Term: 4, Success: true, PrevIndex: 0, PrevTerm: 0, MatchIndex: 10})
	if d != DecisionStepDown || l.Term() != 4 {
		t.Fatalf("更高任期应 StepDown 并更新任期，得到 %s term=%d", d, l.Term())
	}
	if l.MatchIndex(0) != 0 {
		t.Fatal("降级应答不得推进 matchIndex")
	}
	// 更低任期：过期丢弃（领导任期现已为 4）。
	d = l.HandleAck(Ack{Node: 0, Term: 2, Success: true, PrevIndex: 0, PrevTerm: 0, MatchIndex: 10})
	if d != DecisionIgnoreStaleTerm {
		t.Fatalf("低任期应答应丢弃，得到 %s", d)
	}
	// 同任期正常接受（模拟重新当选回任期 2）。
	l.term = 2
	d = l.HandleAck(Ack{Node: 0, Term: 2, Success: true, PrevIndex: 0, PrevTerm: 0, MatchIndex: 8})
	if d != DecisionAccept || l.MatchIndex(0) != 8 {
		t.Fatalf("正常应答应接受并推进到 8：%s match=%d", d, l.MatchIndex(0))
	}
	// 重复/乱序的更小 MatchIndex 不得让水位倒退。
	d = l.HandleAck(Ack{Node: 0, Term: 2, Success: true, PrevIndex: 0, PrevTerm: 0, MatchIndex: 5})
	if d != DecisionAccept || l.MatchIndex(0) != 8 {
		t.Fatalf("旧应答不得使 match 倒退：%s match=%d", d, l.MatchIndex(0))
	}
	// 超出领导日志范围。
	d = l.HandleAck(Ack{Node: 1, Term: 2, Success: true, PrevIndex: 0, PrevTerm: 0, MatchIndex: 999})
	if d != DecisionRejectRange {
		t.Fatalf("MatchIndex 越界应拒绝，得到 %s", d)
	}
	// 非法节点。
	if d := l.HandleAck(Ack{Node: 99, Term: 2}); d != DecisionInvalidNode {
		t.Fatalf("非法节点应 DecisionInvalidNode，得到 %s", d)
	}
	// 回显锚点与实际发送不一致。
	l.RecordSend(2, Anchor{PrevIndex: 5, PrevTerm: 2})
	d = l.HandleAck(Ack{Node: 2, Term: 2, Success: true, PrevIndex: 6, PrevTerm: 2, MatchIndex: 10})
	if d != DecisionRejectBadEcho {
		t.Fatalf("锚点回显不一致应拒绝，得到 %s", d)
	}
}

func TestAcceptance_TruncateProtectionMatrix(t *testing.T) {
	// 已提交前缀保护。
	l := MustNewLog(makeContiguous(10, 1)...)
	l.SetCommit(5)
	if _, err := l.TruncateFrom(5); !errors.Is(err, ErrCommittedProtected) {
		t.Fatalf("从 commit 边界 5 截断必须保护：%v", err)
	}
	if _, err := l.TruncateFrom(3); !errors.Is(err, ErrCommittedProtected) {
		t.Fatalf("截断点伸入已提交前缀必须保护：%v", err)
	}
	removed, err := l.TruncateFrom(6)
	if err != nil || removed != 5 || l.Len() != 5 {
		t.Fatalf("commit 之外的后缀可截断：removed=%d err=%v len=%d", removed, err, l.Len())
	}
	// 无提交水位时允许整体截断（分叉副本调和场景）。
	f := MustNewLog(makeContiguous(1500, SceneRogueTerm)...)
	removed, err = f.TruncateFrom(SceneConflictIndex)
	if err != nil || removed != SceneCommittedCount+1 {
		t.Fatalf("未提交分叉后缀应可截掉 301 条：removed=%d err=%v", removed, err)
	}
	if f.Len() != SceneConflictIndex-1 {
		t.Fatalf("截断后应剩 1199 条，实际 %d", f.Len())
	}
	// SetCommit 单调且钳制到日志长度。
	l2 := MustNewLog(makeContiguous(3, 1)...)
	l2.SetCommit(100)
	if l2.CommitIndex() != 3 {
		t.Fatalf("SetCommit 必须钳制到日志长度 3，实际 %d", l2.CommitIndex())
	}
	l2.SetCommit(1)
	if l2.CommitIndex() != 3 {
		t.Fatal("SetCommit 不得回退水位")
	}

	// ForceTruncateFrom 是仅供旧基线对照的无保护出口：它能删掉已提交前缀，
	// 恰恰说明生产路径必须只使用 TruncateFrom 的保护门（这里固定其行为）。
	l3 := MustNewLog(makeContiguous(10, 1)...)
	l3.SetCommit(8)
	if removed := l3.ForceTruncateFrom(5); removed != 6 || l3.Len() != 4 {
		t.Fatalf("ForceTruncateFrom(5) 应无保护删除 6 条剩 4 条：removed=%d len=%d", removed, l3.Len())
	}
}

// TestAcceptance_MatchLatency 是 0.1ms 匹配检查门禁的包内版本；
// cmd/logmatchcheck 用同样的口径产出量化 JSON。
func TestAcceptance_MatchLatency(t *testing.T) {
	log := MustNewLog(EntriesOf(BuildLeaderRecords())...)
	const samples = 20000
	sink := 0
	for i := 0; i < 1000; i++ {
		v := log.CheckAnchor(SceneConflictIndex, SceneLeaderTerm)
		sink += boolInt(v.Matched)
	}
	durations := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		idx, term := SceneConflictIndex, SceneLeaderTerm
		if i&1 == 0 {
			term = SceneRogueTerm // 交替测量任期不符路径
		}
		start := time.Now()
		v := log.CheckAnchor(idx, term)
		durations = append(durations, time.Since(start))
		sink += boolInt(v.Matched)
	}
	runtime.KeepAlive(sink)
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p50 := durations[len(durations)/2]
	p95 := durations[len(durations)*95/100]
	p99 := durations[len(durations)*99/100]
	limit := 100 * time.Microsecond
	t.Logf("CheckAnchor n=%d p50=%v p95=%v p99=%v（门禁 p99 <= %v）", samples, p50, p95, p99, limit)
	if p99 > limit {
		t.Fatalf("匹配检查 p99=%v 超过 0.1ms 门禁", p99)
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// TestAcceptance_ConcurrentAppendIndexes 验证并发追加下索引严格一致，
// 场景实现与 cmd/logmatchcheck 共用 RunConcurrentAppendScene。
func TestAcceptance_ConcurrentAppendIndexes(t *testing.T) {
	res := RunConcurrentAppendScene(16, 75)
	t.Logf("并发追加一致：%d 生产者 x%d = %d 索引；不同索引=%d 重复/空洞=%d；观察者采样 %d 次、倒退 %d；快照连续=%v",
		res.Producers, res.PerProducer, res.Total, res.UniqueIndexes, res.DuplicateOrGap,
		res.ObserverSamples, res.ObserverDecreases, res.SnapshotContiguous)
	if !res.Pass() {
		t.Fatalf("并发索引一致性未通过：%+v", res)
	}
}

// TestAcceptance_ConcurrentReadersDuringAppend 在追加同时并发做锚点检查，
// 跑 -race 验证读写锁与返回快照无数据竞争。
func TestAcceptance_ConcurrentReadersDuringAppend(t *testing.T) {
	log := MustNewLog()
	var wg sync.WaitGroup
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				_ = log.Append(1)
			}
		}()
	}
	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				idx := 1 + (i % 4000)
				v := log.CheckAnchor(idx, 1)
				_ = v.Matched
				_ = log.Snapshot()
			}
		}()
	}
	wg.Wait()
	if log.Len() != 4000 {
		t.Fatalf("8 写者 x500 后长度应为 4000，实际 %d", log.Len())
	}
}
