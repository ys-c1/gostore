package crossdc

import "testing"

func checkMark(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

// TestAcceptanceCriteria 用与 cmd/lagcheck 相同的验收编排跑缩小参数，
// 覆盖题目全部六条验收口径。内存 RSS 阈值由独立驱动在干净进程度量，
// go test 测试二进制自身 RSS 远大于 16MB，这里关闭内存门控。
func TestAcceptanceCriteria(t *testing.T) {
	cfg := FastAcceptanceConfig()
	rep := RunAcceptance(cfg)
	for _, c := range rep.Checks {
		t.Logf("[%s] %s :: %s", checkMark(c.OK), c.Name, c.Detail)
		if !c.OK {
			t.Errorf("验收项失败：%s -> %s", c.Name, c.Detail)
		}
	}
	if !rep.Pass {
		t.Fatal("验收编排报告未全部通过")
	}
}

// TestFullScaleAcceptance 以接近驱动默认的规模跑一遍（不度量 RSS），
// 锁定数字余量与多轮切换的零丢失。
func TestFullScaleAcceptance(t *testing.T) {
	cfg := DefaultAcceptanceConfig()
	cfg.CheckMemory = false
	rep := RunAcceptance(cfg)
	for _, c := range rep.Checks {
		if !c.OK {
			t.Errorf("完整规模验收项失败：%s -> %s", c.Name, c.Detail)
		}
	}
	if rep.Steady.MaxLagMs > LagLimitMs {
		t.Fatalf("稳态最大滞后 %dms 超过 %dms", rep.Steady.MaxLagMs, LagLimitMs)
	}
	if rep.Steady.MaxPending > PendingLimit {
		t.Fatalf("稳态最大积压 %d 超过 %d", rep.Steady.MaxPending, PendingLimit)
	}
	if rep.Failover.TotalLost != 0 || rep.Failover.FailedPromotions != 0 {
		t.Fatalf("切换存在丢失/失败提升：lost=%d failed=%d", rep.Failover.TotalLost, rep.Failover.FailedPromotions)
	}
	if !rep.Pass {
		t.Fatal("完整规模验收未全部通过")
	}
	t.Logf("稳态 maxLag=%dms maxPending=%d；切换 maxDrain=%dms；对照排水=%dms",
		rep.Steady.MaxLagMs, rep.Steady.MaxPending, rep.Failover.MaxDrainMs, rep.Baseline.FixedDrainMs)
}

// TestIncidentBaselineReproduction 确保对照模型确实复现事故的三个头条
// 数字（8s / 12000 / 300），且同一 12000 条队列经新引擎排水后零丢失、
// 1 秒内追平——防止验收在空实现上假通过。
func TestIncidentBaselineReproduction(t *testing.T) {
	b := RunBaselineIncident()
	if b.BurstEntries != IncidentBurstEntries {
		t.Fatalf("突发条目应为 %d，实际 %d", IncidentBurstEntries, b.BurstEntries)
	}
	if b.OldFeederQueue != IncidentPending || b.OldHeadAgeMs != IncidentLagMs {
		t.Fatalf("旧停等模型应复现积压=%d/队首年龄=%dms，实际 queue=%d age=%dms",
			IncidentPending, IncidentLagMs, b.OldFeederQueue, b.OldHeadAgeMs)
	}
	if !b.OldHealthyVerdict {
		t.Fatal("旧健康闸门对在线链路 + 事故读数应误判健康")
	}
	if b.OldLost != IncidentLost {
		t.Fatalf("旧无屏障切换应丢 %d 条，实际 %d", IncidentLost, b.OldLost)
	}
	if !b.FixedPromoted || b.FixedLost != 0 {
		t.Fatalf("新引擎排水切换应成功且零丢失：promoted=%v lost=%d", b.FixedPromoted, b.FixedLost)
	}
	if !b.FixedDrainWithin1s || b.FixedDrainMs > LagLimitMs {
		t.Fatalf("新引擎排水应在 1s 内完成，实际 %dms", b.FixedDrainMs)
	}
	t.Logf("事故对照：旧模型丢失=%d；新引擎排水 %dms 零丢失", b.OldLost, b.FixedDrainMs)
}

// TestEvaluateThresholdBoundaries 锁定健康裁决的边界口径。
func TestEvaluateThresholdBoundaries(t *testing.T) {
	// 恰好等于阈值按“以内”放行。
	if v := Evaluate(Stat{LagMs: 1000, Pending: 1000}, 1000, 1000, 1000, 1000, 1500); !v.OK() {
		t.Fatalf("边界等值应健康：%+v", v)
	}
	// 任一指标越线即不健康。
	if Evaluate(Stat{LagMs: 1001, Pending: 1}, 10, 10, 1000, 1000, 1500).OK() {
		t.Fatal("滞后 1001ms 应不健康")
	}
	if Evaluate(Stat{LagMs: 1, Pending: 1001}, 10, 10, 1000, 1000, 1500).OK() {
		t.Fatal("积压 1001 应不健康")
	}
	// 事故读数在验收阈值下必须不健康。
	if EvaluateAcceptance(IncidentStat, IncidentLagMs, IncidentLagMs).OK() {
		t.Fatal("8s/12000 事故读数不应通过验收阈值")
	}
	// 采样陈旧：数值再小也不能沿用旧结论。
	if v := EvaluateAcceptance(Stat{LagMs: 1, Pending: 1}, 5000, 1000); v.OK() || !v.Stale {
		t.Fatalf("陈旧采样应判不健康且标记 stale：%+v", v)
	}
	if !EvaluateAcceptance(Stat{LagMs: 1, Pending: 1}, 1000, 500).OK() {
		t.Fatal("新鲜且在限内应健康")
	}
	// 非法阈值 fail-closed。
	if Evaluate(Stat{}, 0, 0, 0, 1000, 1500).OK() {
		t.Fatal("lagLimit=0 必须 fail-closed")
	}
	if Evaluate(Stat{}, 0, 0, 1000, 0, 1500).OK() {
		t.Fatal("pendingLimit=0 必须 fail-closed")
	}
}

// TestZeroLossFailoverRounds 直接审计多轮切换（含中断轮）。
func TestZeroLossFailoverRounds(t *testing.T) {
	cfg := FastAcceptanceConfig()
	m := runFailoverRounds(cfg)
	if m.Rounds != cfg.SwitchRounds {
		t.Fatalf("轮数应为 %d，实际 %d", cfg.SwitchRounds, m.Rounds)
	}
	if m.TotalLost != 0 {
		t.Fatalf("切换累计丢失 %d", m.TotalLost)
	}
	if m.FailedPromotions != 0 || m.ChecksumMismatches != 0 || m.GapRounds != 0 {
		t.Fatalf("提升异常：failed=%d checksum=%d gap=%d",
			m.FailedPromotions, m.ChecksumMismatches, m.GapRounds)
	}
	if m.RefusedDuringPartition != cfg.PartitionRounds {
		t.Fatalf("中断中拒绝切换轮数应为 %d，实际 %d", cfg.PartitionRounds, m.RefusedDuringPartition)
	}
	if m.RecoveredPromoted != cfg.SwitchRounds {
		t.Fatalf("恢复后应全部提升成功：%d/%d", m.RecoveredPromoted, cfg.SwitchRounds)
	}
}

// TestPartitionBoundary 验证网络中断边界上的检测、拒绝带病切换、
// 恢复后零丢失与指标回限。
func TestPartitionBoundary(t *testing.T) {
	m := runPartitionDrill(FastAcceptanceConfig())
	if m.GateDetectMs > 100 {
		t.Fatalf("链路闸门检测过慢：%dms", m.GateDetectMs)
	}
	if m.VerdictDetectMs < 0 {
		t.Fatal("滞后/积压裁决应在中断期间越线")
	}
	if !m.RefusedSwitchDuringOutage {
		t.Fatal("中断未追平时必须拒绝切换")
	}
	if !m.RecoveryPromoted || m.RecoveryLost != 0 {
		t.Fatalf("恢复后切换应零丢失：promoted=%v lost=%d drain=%d",
			m.RecoveryPromoted, m.RecoveryLost, m.RecoveryDrainMs)
	}
	if m.PostMaxLagMs > LagLimitMs || m.PostMaxPending > PendingLimit {
		t.Fatalf("恢复后指标未回限：lag=%dms pending=%d", m.PostMaxLagMs, m.PostMaxPending)
	}
	if !m.StaleSampleUnhealthy || !m.IncidentStatUnhealthy {
		t.Fatal("陈旧采样与事故读数都应判不健康")
	}
	t.Logf("partition: gateDetect=%dms verdictDetect=%dms recoveryDrain=%dms postLag=%d postPending=%d writes=%d",
		m.GateDetectMs, m.VerdictDetectMs, m.RecoveryDrainMs, m.PostMaxLagMs, m.PostMaxPending, m.RecoveredWrites)
}

// TestConcurrentObservationConsistency 是并发观测一致性的专项入口
// （race 脚本会以 -race 再跑一次）。
func TestConcurrentObservationConsistency(t *testing.T) {
	m := runConcurrencyDrill(FastAcceptanceConfig())
	if m.CoherenceViolations != 0 {
		t.Fatalf("快照自洽性违约 %d 次", m.CoherenceViolations)
	}
	if m.SnapshotMismatches != 0 || !m.SettledEqual {
		t.Fatalf("结算后并发观测不一致：mismatch=%d settled=%v finalPending=%d",
			m.SnapshotMismatches, m.SettledEqual, m.FinalPending)
	}
}

// TestEngineDrainIncidentBacklog 单独锁定事故规模队列的排水性能与
// 零丢失，不依赖完整编排。
func TestEngineDrainIncidentBacklog(t *testing.T) {
	entries := MakeBurstEntries(IncidentBurstEntries, IncidentBurstDuration, IncidentBurstRatePerSec, "unit")
	e := NewEngine(DefaultConfig())
	e.seedLeader(entries)
	out := e.PromoteZeroLoss(10000)
	if !out.Promoted || out.Missing != 0 || !out.ChecksumMatch || !out.Contiguous {
		t.Fatalf("事故队列排水切换失败：%+v", out)
	}
	if out.DrainMs > LagLimitMs {
		t.Fatalf("排水耗时 %dms 超过 1000ms", out.DrainMs)
	}
	if got := LogChecksum(e.RemoteLog()); got != LogChecksum(e.LeaderLog()) {
		t.Fatal("排水后校验和不一致")
	}
}
