package membercheck

import (
	"testing"
	"time"
)

// TestRunAllGates 在 go test 环境执行完整门禁集：内存硬门改为只测量不强制
// （测试二进制自身 RSS 受 testing 运行时影响，16MiB 硬判由精简驱动
// cmd/memberverify 在 scripts/acceptance.sh 中执行），其余门禁全部必须通过。
func TestRunAllGates(t *testing.T) {
	cfg := DefaultConfig()
	cfg.CheckMemory = false
	cfg.SlowAckDelay = 2 * time.Millisecond
	cfg.LatencySamples = 2000
	cfg.VoteDrillWorkers = 4
	cfg.VoteDrillRounds = 10
	cfg.VoteDrillObservers = 4
	cfg.VoteSamples = 200
	cfg.ChangeDrillWorkers = 4
	cfg.ChangeCyclesPerWorker = 4
	cfg.ChangeObservers = 4
	cfg.ChangeSamples = 200

	rep := Run(cfg)
	if len(rep.Order) != 8 {
		t.Fatalf("应有 8 道门禁，实际 %d：%v", len(rep.Order), rep.Order)
	}
	for _, name := range rep.Order {
		g := rep.Gates[name]
		if !g.Pass {
			t.Errorf("门禁 %s 未通过：%s", name, g.Actual)
		}
	}
	if !rep.OverallPass {
		t.Fatal("OverallPass 应为 true")
	}
}

// TestDefaultConfigMatchesPrompt 固化题面量化口径，防止后续调参漂移。
func TestDefaultConfigMatchesPrompt(t *testing.T) {
	c := DefaultConfig()
	if c.Writes != 300 {
		t.Fatalf("写入数应为 300，实际 %d", c.Writes)
	}
	if c.Deadline != 2*time.Second {
		t.Fatalf("变更门限应为 2s，实际 %v", c.Deadline)
	}
	if c.MemLimitBytes != 16<<20 {
		t.Fatalf("内存门限应为 16MiB，实际 %d", c.MemLimitBytes)
	}
	if !c.CheckMemory {
		t.Fatal("默认应启用内存硬判")
	}
}
