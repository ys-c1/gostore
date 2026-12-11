package raftelect

import (
	"os"
	"runtime"
	"testing"
	"time"
)

// slow 环境（-short、CI、race）下跳过墙钟测试，避免调度抖动造成误报；
// 确定性模拟器测试在任何环境下都覆盖同样的验收语义。
func skipWallClock(t *testing.T) {
	t.Helper()
	if testing.Short() || os.Getenv("RAFTELECT_WALL") == "" {
		t.Skip("墙钟测试：设置 RAFTELECT_WALL=1 启用")
	}
}

// TestWallClockElectUnderJitter 真实 goroutine + 200ms 抖动网络下的
// 端到端验收：5 秒内唯一选主、选举失败 0 次、之后稳定 10 秒不重新选举。
func TestWallClockElectUnderJitter(t *testing.T) {
	skipWallClock(t)
	start := time.Now()
	c, err := NewCluster(DefaultConfig(), 20261212)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	st, ok := c.WaitLeader(MaxElectWallMS * time.Millisecond)
	wall := time.Since(start)
	if !ok {
		t.Fatalf("5s 墙钟内未能选主：%+v", st)
	}
	if wall > MaxElectWallMS*time.Millisecond {
		t.Fatalf("选主墙钟耗时 %v 超过 5s", wall)
	}
	if st.Failed != 0 {
		t.Fatalf("抖动下选举失败次数应为 0，实际 %d", st.Failed)
	}
	if st.LeadersElected != 1 {
		t.Fatalf("应恰好出现 1 个领导者，实际 %d", st.LeadersElected)
	}
	if !c.StableFor(10 * time.Second) {
		t.Fatal("当选后 10 秒内出现无主窗口或重新选举")
	}
	t.Logf("墙钟选主耗时=%v 领导者=node%d 任期=%d 尝试=%d 失败=%d",
		wall, st.LeaderID, st.LeaderTerm, st.Attempts, st.Failed)
}

// TestWallClockTermsConsistent 真实并发选主后，所有节点任期一致。
func TestWallClockTermsConsistent(t *testing.T) {
	skipWallClock(t)
	c, err := NewCluster(DefaultConfig(), 777)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	st, ok := c.WaitLeader(MaxElectWallMS * time.Millisecond)
	if !ok {
		t.Fatalf("未能选主：%+v", st)
	}
	terms := c.Terms()
	for i, term := range terms {
		if term != st.LeaderTerm {
			t.Fatalf("node%d 任期 %d 与领导者任期 %d 不一致：%v",
				i, term, st.LeaderTerm, terms)
		}
	}
}

// TestWallClockMemoryUnder8MB 实时集群稳态常驻内存 8MB 以内。
func TestWallClockMemoryUnder8MB(t *testing.T) {
	skipWallClock(t)
	const limitBytes = 8 << 20
	c, err := NewCluster(DefaultConfig(), 555)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	if _, ok := c.WaitLeader(MaxElectWallMS * time.Millisecond); !ok {
		t.Fatal("选主失败")
	}
	if !c.StableFor(5 * time.Second) {
		t.Fatal("领导者未稳定")
	}
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	if m.HeapAlloc > limitBytes {
		t.Fatalf("实时集群常驻堆占用 %dKB 超过 8MB", m.HeapAlloc>>10)
	}
	t.Logf("实时集群稳态 HeapAlloc=%dKB Goroutines=%d",
		m.HeapAlloc>>10, runtime.NumGoroutine())
}

// TestNewClusterRejectsUnsafeConfig 实时集群同样拒绝退化配置。
func TestNewClusterRejectsUnsafeConfig(t *testing.T) {
	if _, err := NewCluster(FixedTimeoutConfig(5), 1); err == nil {
		t.Fatal("固定 150ms 超时 + 200ms 抖动的配置必须被拒绝")
	}
}
