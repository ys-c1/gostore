package reconcile

import (
	"context"
	"testing"
)

// TestAcceptanceSmokeProfile 在 go test 内运行最小验收编排，
// 证明六条标准对应的门限逻辑在真实文件 + 真实帧协议下端到端成立。
// 60GB 全尺度与 64MiB 驱动进程口径由 cmd/reconcheck --profile full
// 与 scripts/verify_reconcile.sh 单独实测（go test 二进制自身 RSS 不作内存口径）。
func TestAcceptanceSmokeProfile(t *testing.T) {
	rep, err := RunAcceptance(context.Background(), Options{
		Profile:       ProfileSmoke,
		DataDir:       t.TempDir(),
		EnforceMemory: false, // 测试二进制含 testing/race 运行时，不套用驱动 64MiB 口径
	})
	if err != nil {
		t.Fatalf("验收编排返回错误: %v", err)
	}
	for _, g := range rep.Gates {
		if !g.Pass {
			t.Errorf("门限未通过: %s | value=%v limit=%v | %s", g.Name, g.Value, g.Limit, g.Detail)
		}
	}
	if !rep.Pass {
		t.Fatal("smoke 验收报告 Pass=false")
	}
	if rep.Concurrency == nil || rep.Concurrency.Mismatches != 0 ||
		rep.Concurrency.RepairFailures != 0 || rep.Concurrency.RootMismatches != 0 {
		t.Fatalf("并发一致性异常: %+v", rep.Concurrency)
	}
	// 至少一个差异场景满足 1.2 门且实际比率非常紧。
	foundRatio := false
	for _, s := range rep.Scenarios {
		if s.Kind == "diff" {
			foundRatio = true
			if s.Ratio > RatioLimit {
				t.Fatalf("场景 %s 比率 %.4f 超门", s.Name, s.Ratio)
			}
			if !s.RepairedEqual {
				t.Fatalf("场景 %s 修复后未逐字节一致", s.Name)
			}
		}
	}
	if !foundRatio {
		t.Fatal("缺少差异场景")
	}
}
