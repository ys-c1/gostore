package transfer

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"time"
)

// 本文件把题面验收口径逐条落成可判定测试：
//
//	1. 事故对照模型必须确定性复现“30s 才靠超时结束、Acked=false、
//	   旧领导/新领导各写 300、同任期双领导 600 条双写”，证明场景有区分度；
//	2. 修复后的真实 goroutine 事故演练：转移墙钟 ≤ 2000ms、
//	   600 个请求客户端失败=0、台账双写=0、600 条记录在两节点日志
//	   中完整且无重复、任期链恰为 1(领导1) → 2(领导2)；
//	3. 32 个并发转移 + 8 个观测者 + 12 个写协程：任期链严格连续、
//	   观测到的 (term,leader) 全部属于权威链、观测者终态一致、
//	   节点最终收敛、零客户端失败、单次转移 ≤ 2000ms；
//	4. “目标即自身”边界：立即返回 ErrTargetIsSelf、不等待 30s、
//	   64 个并发自身调用全部命中哨兵、任期链不变、原领导仍可写，
//	   且骨架 CanTransfer(1,1)=false 不退化；
//	5. 虚拟时钟下四步握手的逻辑时间线与 fence 语义；
//	6. 测试进程峰值常驻内存 VmHWM ≤ 16MiB（race 构建跳过，
//	   16MB 硬门由 cmd/transferverify 非竞态驱动复测）。

// TestLegacyIncidentReproducesReportedNumbers 先证明对照模型复现了
// 题面的坏指标，否则后续“修复达标”没有区分度。
func TestLegacyIncidentReproducesReportedNumbers(t *testing.T) {
	r := RunLegacyIncident()

	if r.TimeoutMs != LegacyTimeoutMs {
		t.Fatalf("旧转移超时口径=%d want %d", r.TimeoutMs, LegacyTimeoutMs)
	}
	if !r.IncompleteBeforeTimeout {
		t.Fatalf("t=%dms（超时前 1ms）旧 Done 不应判完成：事故“30 秒仍未完成”未复现",
			r.ProbeBeforeTimeoutMs)
	}
	if r.CompletedAtMs != LegacyTimeoutMs || !r.CompletedByTimeout || r.Acked {
		t.Fatalf("旧转移应在 %dms 仅靠超时完成且 Acked=false：completedAt=%d timeout=%v acked=%v",
			LegacyTimeoutMs, r.CompletedAtMs, r.CompletedByTimeout, r.Acked)
	}
	if r.TargetPromotedAtMs != 0 {
		t.Fatalf("缺陷模型中目标应在发起瞬间（t=0）自封领导，实际 @%dms", r.TargetPromotedAtMs)
	}
	if r.OldWrites != IncidentWritesPerSide {
		t.Fatalf("旧领导收写=%d want %d", r.OldWrites, IncidentWritesPerSide)
	}
	if r.NewWrites != IncidentWritesPerSide {
		t.Fatalf("新上任领导收写=%d want %d", r.NewWrites, IncidentWritesPerSide)
	}
	if r.TotalWrites != 2*IncidentWritesPerSide {
		t.Fatalf("两处总写=%d want %d", r.TotalWrites, 2*IncidentWritesPerSide)
	}
	if r.DualConflictingTerms != 1 || r.DualViolationWrites != int64(2*IncidentWritesPerSide) {
		t.Fatalf("旧模型双写归因异常：冲突任期=%d 双写条数=%d want 1/%d",
			r.DualConflictingTerms, r.DualViolationWrites, 2*IncidentWritesPerSide)
	}
	t.Logf("对照复现：转移@%dms 仅超时完成（Acked=%v）；旧领导写=%d 新领导写=%d；"+
		"同任期双领导双写=%d 条",
		r.CompletedAtMs, r.Acked, r.OldWrites, r.NewWrites, r.DualViolationWrites)
}

// TestFixedIncidentMeetsAllGates 在真实并发负载上验证修复后的全部硬指标。
func TestFixedIncidentMeetsAllGates(t *testing.T) {
	r := RunTransferIncident()

	if r.TransferErr != "" {
		t.Fatalf("事故演练中的转移返回错误：%s", r.TransferErr)
	}
	// 门 1：转移在 2 秒内完成（实测墙钟）。
	if !r.WithinDeadline {
		t.Fatalf("转移实测耗时 %.3fms（%dns）超过门限 %dms",
			r.TransferElapsedMs, r.TransferElapsedNs, r.DeadlineMs)
	}
	if r.Transfer == nil || r.Transfer.NewTerm != InitialTerm+1 || r.Transfer.To != TargetNode {
		t.Fatalf("转移结果异常：%+v", r.Transfer)
	}

	// 门 2：双写为 0（独立台账归因）。
	if !r.DualClean || r.Dual.ConflictingTerms != 0 || r.Dual.ViolationWrites != 0 {
		t.Fatalf("双写检测未清零：%+v", r.Dual)
	}
	if r.Dual.AcceptedWrites != int64(2*IncidentWritesPerSide) {
		t.Fatalf("台账接受写=%d want %d（拒绝的尝试不应落账）",
			r.Dual.AcceptedWrites, 2*IncidentWritesPerSide)
	}

	// 门 3：转移期间客户端可见请求失败为 0，600 条全部成功。
	if r.ClientFailures != 0 {
		t.Fatalf("转移期间客户端失败请求=%d（old=%d new=%d）",
			r.ClientFailures, r.OldWave.ClientFailures, r.NewWave.ClientFailures)
	}
	if !r.AllSucceeded || r.TotalSucceeded != int64(2*IncidentWritesPerSide) {
		t.Fatalf("成功请求数=%d/%d，AllSucceeded=%v",
			r.TotalSucceeded, r.TotalRequests, r.AllSucceeded)
	}
	// 非空泛证明：切换窗口里确实有领导类拒绝被透明重试吸收。
	if r.AbsorbedAttempts == 0 {
		t.Fatal("没有任何写尝试遇到 fence/NotLeader：零失败可能是负载未与转移重叠，场景无区分度")
	}

	// 数据完整性：600 个 RequestID 各一次，两节点日志集合一致、无重复。
	if !r.RecordsIntact {
		t.Fatalf("记录完整性异常：unique=%d dup=%d lengthsEqual=%v setsEqual=%v",
			r.UniqueRequestIDs, r.DuplicateLogEntries, r.LogLengthsEqual, r.LogRequestIDSetsEqual)
	}

	// 任期链恰为初始 1→领导1 与转移 2→领导2。
	if len(r.Chain) != 2 {
		t.Fatalf("任期链长度=%d want 2：%+v", len(r.Chain), r.Chain)
	}
	if r.Chain[0].Term != InitialTerm || r.Chain[0].Leader != OldLeaderNode || r.Chain[0].Kind != "initial" {
		t.Fatalf("初始纪元异常：%+v", r.Chain[0])
	}
	head := r.Chain[len(r.Chain)-1]
	if head.Term != InitialTerm+1 || head.Leader != TargetNode || head.Kind != "transfer" {
		t.Fatalf("转移后纪元异常：%+v", head)
	}

	t.Logf("修复达标：转移实测 %.3fms（门限 %dms，逻辑时序 %dms）；600 请求客户端失败=0，"+
		"内部领导拒绝吸收=%d；双写=0；台账接受=%d；旧波终态分布=%v（term1旧领导直接服务=%d）；"+
		"新波终态分布=%v；日志 unique=%d dup=%d",
		r.TransferElapsedMs, r.DeadlineMs, r.Transfer.LogicalElapsedMs,
		r.AbsorbedAttempts, r.Dual.AcceptedWrites,
		r.OldWave.FinalNodeCounts, r.OldWave.ServedOnOldAtTerm1,
		r.NewWave.FinalNodeCounts, r.UniqueRequestIDs, r.DuplicateLogEntries)
}

// TestConcurrentTransfersTermConsistent 跑高密度并发转移与观测，
// 验证“并发转移观测到的任期一致”。
func TestConcurrentTransfersTermConsistent(t *testing.T) {
	r := RunConcurrentTransfers()

	t.Logf("并发转移：calls=%d completed=%d selfRej=%d unknown=%d unexpected=%d；"+
		"观测者=%d samples=%d mismatch=%d pairNotInChain=%d finalMatch=%v；"+
		"写=%d clientFail=%d absorbedRejects=%d served=%d；链长=%d chainOK=%v converged=%v；"+
		"maxTransfer=%.3fms deadlineOK=%v",
		r.TransferCalls, r.CompletedHandoffs, r.SelfRejected, r.UnknownNodeCalls, r.UnexpectedErrors,
		r.Observers, r.ObserverSamples, r.ObserverMismatches, r.PairNotInChain, r.ObserverFinalMatch,
		r.TotalWrites, r.ClientFailures, r.AbsorbedRejects, r.TotalServed,
		len(r.Chain), r.ChainConsistent, r.NodesConverged,
		float64(r.MaxTransferElapsedNs)/1e6, r.TransferDeadlineOK)

	if r.CompletedHandoffs == 0 {
		t.Fatal("并发演练没有任何一次成功转移，场景无区分度")
	}
	if r.SelfRejected == 0 {
		t.Fatal("并发负载中应包含目标即当前领导的自身边界调用")
	}
	if r.UnexpectedErrors != 0 || r.ReturnedTermBad != 0 {
		t.Fatalf("并发转移出现非预期错误=%d 或返回任期与链不符=%d", r.UnexpectedErrors, r.ReturnedTermBad)
	}
	if r.ObserverMismatches != 0 || r.PairNotInChain != 0 {
		t.Fatalf("观测到任期不一致：倒退=%d 链外配对=%d pairs=%v",
			r.ObserverMismatches, r.PairNotInChain, r.ObservedPairs)
	}
	if !r.ObserverFinalMatch {
		t.Fatal("所有观测者收尾快照必须与集群最终快照一致")
	}
	if !r.ChainConsistent {
		t.Fatalf("权威任期链不满足连续/唯一领导/换人：%+v", r.Chain)
	}
	if !r.NodesConverged {
		t.Fatalf("演练结束后节点任期/角色未收敛：%+v", r.NodeStates)
	}
	if !r.Dual.Clean || r.Dual.ViolationWrites != 0 {
		t.Fatalf("并发转移风暴台账出现双写：%+v", r.Dual)
	}
	if r.ClientFailures != 0 {
		t.Fatalf("并发转移+写风暴期间客户端失败=%d，要求 0", r.ClientFailures)
	}
	if !r.TransferDeadlineOK {
		t.Fatalf("并发中最慢一次转移 %.3fms 超过 %dms",
			float64(r.MaxTransferElapsedNs)/1e6, AcceptDeadlineMs)
	}
	if r.MaxTransferElapsedNs > AcceptDeadlineMs*int64(time.Millisecond) {
		t.Fatalf("存在转移超过 2s 门限")
	}
}

// TestTargetSelfBoundaryNoRegression 验证题面点名的自身边界。
func TestTargetSelfBoundaryNoRegression(t *testing.T) {
	r := RunSelfBoundary()

	if !r.PredicateSelfFalse {
		t.Fatal("骨架谓词 CanTransfer(1,1) 必须保持 false")
	}
	if !r.ValidateSentinel {
		t.Fatal("ValidateTransferRequest(1,1) 必须返回 ErrTargetIsSelf")
	}
	if !r.DirectSentinel {
		t.Fatalf("直接转移到自身应返回 ErrTargetIsSelf，got err=%q", r.DirectErr)
	}
	if !r.FastWithinDeadline {
		t.Fatalf("自身边界调用耗时 %.3fms，不应走 30s 超时等待", float64(r.DirectElapsedNs)/1e6)
	}
	if r.DirectElapsedNs > 100_000_000 { // 100ms 的严格 sanity
		t.Fatalf("自身边界调用耗时 %dns，疑似进入了等待", r.DirectElapsedNs)
	}
	if r.StressSentinel != int64(r.StressCalls) || r.StressOtherErrors != 0 {
		t.Fatalf("64 个并发自身调用：哨兵命中=%d/%d 其他错误=%d",
			r.StressSentinel, r.StressCalls, r.StressOtherErrors)
	}
	if r.ChainLen != 1 || r.Head.Term != InitialTerm || r.Head.Leader != OldLeaderNode {
		t.Fatalf("自身边界不得推进任期/改变领导：chainLen=%d head=%+v", r.ChainLen, r.Head)
	}
	if !r.LeaderWriteOK || r.LeaderWriteTerm != InitialTerm {
		t.Fatalf("自身边界后原领导数据面应仍可在 term=%d 写：ok=%v term=%d",
			InitialTerm, r.LeaderWriteOK, r.LeaderWriteTerm)
	}
	t.Logf("自身边界达标：直接调用 %dns 命中哨兵；%d 并发全部拒绝；链保持 term=%d leader=%d；原领导写正常",
		r.DirectElapsedNs, r.StressCalls, r.Head.Term, r.Head.Leader)
}

// TestVirtualClockHandshakeTimeline 用确定性虚拟时钟锁定四步握手的
// 逻辑时序与 fence/promote 语义。
func TestVirtualClockHandshakeTimeline(t *testing.T) {
	vc := &VirtualClock{}
	c := NewCluster(DefaultPolicy(), vc)

	tr, err := c.Transfer(context.Background(), TargetNode)
	if err != nil {
		t.Fatalf("虚拟时钟转移失败：%v", err)
	}
	// DefaultPolicy 每步 RPC 延迟 5ms，共 4 步：逻辑耗时 20ms。
	if tr.LogicalElapsedMs != 20 {
		t.Fatalf("逻辑转移耗时=%dms want 20ms（时序常量被改动？）", tr.LogicalElapsedMs)
	}
	if tr.CatchUpAtMs != 5 || tr.FencedAtMs != 10 || tr.PromotedAtMs != 15 || tr.CompletedAtMs != 20 {
		t.Fatalf("阶段时间戳异常：catchUp=%d fence=%d promote=%d done=%d",
			tr.CatchUpAtMs, tr.FencedAtMs, tr.PromotedAtMs, tr.CompletedAtMs)
	}
	if tr.NewTerm != InitialTerm+1 || tr.To != TargetNode {
		t.Fatalf("转移结果任期/目标异常：%+v", tr)
	}

	// 旧领导已 fence：写入在落账前被拒，且错误可 errors.Is 命中 ErrFenced。
	_, err = c.NodeWrite(OldLeaderNode, WriteRequest{RequestID: 1}, vc.NowMs())
	if !errors.Is(err, ErrFenced) {
		t.Fatalf("fence 后旧领导写应返回 ErrFenced，got %v", err)
	}
	// 新领导在 term=2 接受写。
	wr, err := c.NodeWrite(TargetNode, WriteRequest{RequestID: 2, Key: "k"}, vc.NowMs())
	if err != nil {
		t.Fatalf("新领导应接受写：%v", err)
	}
	if wr.Term != InitialTerm+1 || wr.Node != TargetNode {
		t.Fatalf("新领导写入结果异常：%+v", wr)
	}
	if !c.Ledger().Snapshot().Clean {
		t.Fatal("单次有序转移后台账必须无双写")
	}

	// 幂等：同一 RequestID 重放返回 Duplicate，台账不重复计数。
	wr2, err := c.NodeWrite(TargetNode, WriteRequest{RequestID: 2, Key: "k"}, vc.NowMs())
	if err != nil || !wr2.Duplicate {
		t.Fatalf("相同 RequestID 重放应幂等返回 Duplicate：%+v err=%v", wr2, err)
	}
	if got := c.Ledger().Snapshot().AcceptedWrites; got != 1 {
		t.Fatalf("幂等重放后台账接受数=%d want 1", got)
	}
}

// TestUnknownTargetRejected 验证非法目标错误分支不产生任何状态变更。
func TestUnknownTargetRejected(t *testing.T) {
	c := NewCluster(DefaultPolicy(), RealClock{})
	before := c.Snapshot()
	_, err := c.Transfer(context.Background(), 99)
	if !errors.Is(err, ErrUnknownNode) {
		t.Fatalf("目标 99 应返回 ErrUnknownNode，got %v", err)
	}
	after := c.Snapshot()
	if len(after.Chain) != len(before.Chain) || after.Term != before.Term || after.Leader != before.Leader {
		t.Fatalf("非法目标不得改变任期链：before=%+v after=%+v", before, after)
	}
}

// TestDecisionLatencySampled 对边界谓词做采样计时，证明判定是
// 纳秒级纯内存操作，2s 门限有数量级余量。
func TestDecisionLatencySampled(t *testing.T) {
	var sink bool
	st := MeasureLatency(50000, func() { sink = CanTransfer(OldLeaderNode, TargetNode) })
	t.Logf("CanTransfer 采样 samples=%d p50=%dns p99=%dns max=%dns mean=%.1fns",
		st.Samples, st.P50Ns, st.P99Ns, st.MaxNs, st.MeanNs)
	if !sink {
		t.Fatal("latency sink 未消费结果")
	}
	if st.P99Ns > 1_000_000 {
		t.Fatalf("CanTransfer p99=%dns 异常慢", st.P99Ns)
	}
}

// TestResidentMemoryUnder16MB 直接读取本测试进程真实 RSS 高水位。
// race 构建下检测器自身占用另一个口径，显式跳过；16MB 门控由
// cmd/transferverify 的非竞态精简驱动（-trimpath -ldflags=-s -w）复测。
func TestResidentMemoryUnder16MB(t *testing.T) {
	if RaceEnabled {
		t.Skip("race 构建内存口径不同；16MB 门控由 cmd/transferverify 非竞态驱动测量")
	}
	// 先跑完整事故/并发/边界演练，让工作集包含真实负载而非空进程基线。
	_ = RunLegacyIncident()
	_ = RunTransferIncident()
	_ = RunSelfBoundary()
	_ = RunConcurrentTransfers()
	runtime.GC()
	rss, hwm, err := ProcessMemory()
	if err != nil {
		t.Fatalf("读取进程内存失败，不能把缺失读数当作通过：%v", err)
	}
	t.Logf("常驻内存 RSS=%.2fMiB VmHWM=%.2fMiB（上限 16MiB）",
		float64(rss)/1048576, float64(hwm)/1048576)
	if hwm <= 0 {
		t.Fatal("VmHWM 读数为 0")
	}
	if hwm > MemoryLimitBytes {
		t.Fatalf("峰值常驻内存 %.2fMiB 超过 16MiB", float64(hwm)/1048576)
	}
}

func TestProcessMemoryReaderWorks(t *testing.T) {
	if RaceEnabled {
		t.Skip("race 构建下验证 proc 读取意义不大")
	}
	rss, hwm, err := ProcessMemory()
	if err != nil {
		t.Fatal(err)
	}
	if rss <= 0 || hwm <= 0 || hwm < rss {
		t.Fatalf("内存读数不合理 rss=%d hwm=%d", rss, hwm)
	}
}
