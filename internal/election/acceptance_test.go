package election

import (
	"testing"
	"time"
)

// TestAcceptanceCriteria 用与 cmd/votecheck 相同的验收编排验证题目六条
// 验收标准。内存 RSS 阈值由独立驱动 cmd/votecheck 在干净进程中度量
// （go test 测试二进制自身 RSS 远大于 8MB，不作为该指标口径）。
func TestAcceptanceCriteria(t *testing.T) {
	cfg := DefaultAcceptanceConfig()
	cfg.BoundaryRounds = 200
	cfg.BoundaryObservers = 2
	cfg.WriteCount = 1200
	cfg.HammerIterations = 200
	cfg.HammerGoroutines = 16
	cfg.LatencyCalls = 32000
	cfg.CheckMemory = false
	cfg.BaselineRounds = 50
	cfg.BaselineWrites = 1200

	rep := RunAcceptance(cfg)
	for _, c := range rep.Checks {
		t.Logf("[%s] %s :: %s", acceptanceMark(c.OK), c.Name, c.Detail)
		if !c.OK {
			t.Errorf("验收项失败：%s -> %s", c.Name, c.Detail)
		}
	}
	if !rep.Pass {
		t.Fatal("验收编排报告未全部通过")
	}
}

func acceptanceMark(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

// TestSameTermSplitEndToEnd 精确描述事故：3 节点、同任期、节点 1/2
// 各自自投并并发拉票；断言同任期唯一领导、争议节点仅一票、1200 次
// 写入压力下零覆盖且三副本一致。
func TestSameTermSplitEndToEnd(t *testing.T) {
	cfg := DefaultAcceptanceConfig()
	cfg.BoundaryRounds = 50
	cfg.WriteCount = 1200
	cfg.CheckMemory = false
	cfg.LatencyCalls = 4096
	rep := RunAcceptance(cfg)

	if rep.GrantViolationCount != 0 {
		t.Fatalf("存在同任期多投：%d", rep.GrantViolationCount)
	}
	if rep.DualLeaderEvents != 0 || rep.BoundaryTwoWinnerRds != 0 {
		t.Fatalf("出现双领导：探针=%d 双领导轮=%d", rep.DualLeaderEvents, rep.BoundaryTwoWinnerRds)
	}
	if rep.BoundaryZeroWinnerRds != 0 {
		t.Fatalf("存在无法选出领导的轮次：%d", rep.BoundaryZeroWinnerRds)
	}
	if rep.CommittedWrites != 1200 || rep.WriteErrors != 0 {
		t.Fatalf("写入异常：提交=%d 错误=%d", rep.CommittedWrites, rep.WriteErrors)
	}
	if !rep.KVConsistent || rep.FinalValue != "v-1200" {
		t.Fatalf("副本状态不一致或末值错误：consistent=%v final=%q", rep.KVConsistent, rep.FinalValue)
	}
	if rep.VoteMaxUS > float64(cfg.LatencyLimit.Microseconds()) {
		t.Fatalf("投票最大耗时 %.2fµs 超过 10ms", rep.VoteMaxUS)
	}
}

// TestBaselineModelReproducesIncident 确保对照模型确实能复现缺陷，
// 防止验收测试在空实现上“假通过”。
func TestBaselineModelReproducesIncident(t *testing.T) {
	b := RunBaselineIncident(10, 1200)
	if b.DoubleGrantRounds != 10 {
		t.Fatalf("朴素模型应确定性双投 10 轮，实际 %d", b.DoubleGrantRounds)
	}
	if b.DualLeaderTerms != 10 {
		t.Fatalf("朴素模型应出现 10 个同任期双领导，实际 %d", b.DualLeaderTerms)
	}
	if b.Overwrites != 1200 {
		t.Fatalf("朴素模型应复现 1200 次覆盖，实际 %d", b.Overwrites)
	}
}

// TestLatencyThresholdSanity 直接锁定 10ms 阈值的统计口径。
func TestLatencyThresholdSanity(t *testing.T) {
	stats := runLatencyBench(8000, 8)
	if max := stats.Max(); max > 10*time.Millisecond {
		t.Fatalf("投票最大耗时 %v 超过 10ms", max)
	}
	if p99 := stats.Percentile(0.99); p99 > 10*time.Millisecond {
		t.Fatalf("投票 p99 耗时 %v 超过 10ms", p99)
	}
}
