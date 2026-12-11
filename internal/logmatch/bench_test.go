package logmatch

import "testing"

// BenchmarkCheckAnchor 测量生产热路径：带 RLock 的 O(1) 锚点检查
// （1500 条日志、索引 1200 任期不符）。验收门禁要求 p99 <= 100µs，
// 基准预期为数百纳秒、零分配。
func BenchmarkCheckAnchor(b *testing.B) {
	log := MustNewLog(EntriesOf(BuildLeaderRecords())...)
	b.ReportAllocs()
	b.ResetTimer()
	var sink Verdict
	for i := 0; i < b.N; i++ {
		sink = log.CheckAnchor(SceneConflictIndex, SceneRogueTerm)
	}
	if sink.ConflictIndex != SceneConflictIndex {
		b.Fatal("benchmark sink 异常")
	}
}

// BenchmarkCheckAnchorMatch 测量任期相符的命中路径。
func BenchmarkCheckAnchorMatch(b *testing.B) {
	log := MustNewLog(EntriesOf(BuildLeaderRecords())...)
	b.ReportAllocs()
	b.ResetTimer()
	var matched bool
	for i := 0; i < b.N; i++ {
		matched = log.CheckAnchor(SceneConflictIndex, SceneLeaderTerm).Matched
	}
	if !matched {
		b.Fatal("应命中")
	}
}

// BenchmarkMatchZeroBoundary 测量索引 0 边界的纯函数检查。
func BenchmarkMatchZeroBoundary(b *testing.B) {
	log := EntriesOf(BuildLeaderRecords())
	b.ReportAllocs()
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		ok = Match(log, 0, 0)
	}
	if !ok {
		b.Fatal("(0,0) 必须匹配")
	}
}

// BenchmarkMatchScanMissing 测量非连续布局回退/缺失索引的线性扫描上界
// （在 1500 条日志中查不存在的索引 99999，扫完整片）。
func BenchmarkMatchScanMissing(b *testing.B) {
	log := EntriesOf(BuildLeaderRecords())
	b.ReportAllocs()
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		ok = Match(log, 99999, SceneLeaderTerm)
	}
	if ok {
		b.Fatal("缺失索引不得匹配")
	}
}

// BenchmarkHandleAckReject 测量坏应答在领导硬门中的结算成本（同一领导
// 重复结算拒绝应答；拒绝路径不推进匹配水位，可安全重复）。
func BenchmarkHandleAckReject(b *testing.B) {
	log := MustNewLog(EntriesOf(BuildLeaderRecords())...)
	l := NewLeader(SceneLeaderTerm, SceneFollowers, log)
	ack := Ack{
		Node: SceneRogueNode, Term: SceneLeaderTerm, Success: false,
		PrevIndex: SceneConflictIndex, PrevTerm: SceneLeaderTerm,
		ConflictIndex: SceneConflictIndex, ConflictTerm: SceneRogueTerm,
	}
	b.ReportAllocs()
	b.ResetTimer()
	var d Decision
	for i := 0; i < b.N; i++ {
		d = l.HandleAck(ack)
	}
	if d != DecisionRejectFailure {
		b.Fatalf("必须拒绝，得到 %s", d)
	}
}
