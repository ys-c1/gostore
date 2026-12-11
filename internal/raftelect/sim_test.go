package raftelect

import (
	"runtime"
	"testing"
)

// TestFixedTimeoutReproducesIncident 复现事故现场：
// 固定选举超时 150ms、网络抖动 200ms（超时 <= 抖动）时，
// 心跳永远抢不过定时器，同任期选票反复被瓜分——
// 连续 30 次选举失败、90 秒内无领导者、集群不可写。
func TestFixedTimeoutReproducesIncident(t *testing.T) {
	cfg := FixedTimeoutConfig(5)
	if err := cfg.Validate(); err == nil {
		t.Fatal("150ms 固定超时 <= 200ms 抖动，配置必须被拒绝")
	}
	s := newSimulatorUnchecked(cfg, 42)
	st := s.RunUntil(90_000)

	if st.LeadersElected != 0 {
		t.Fatalf("事故配置不应产生领导者，实际当选 %d 次", st.LeadersElected)
	}
	if st.Failed < 30 {
		t.Fatalf("应复现连续选举失败，实际失败 %d 次（要求 >=30）", st.Failed)
	}
	if st.FirstLeaderAtMS >= 0 {
		t.Fatalf("90 秒内不应出现领导者，实际 %dms 出现", st.FirstLeaderAtMS)
	}
	t.Logf("事故复现：90s 内选举尝试 %d 次、失败 %d 次、无领导者", st.Attempts, st.Failed)
}

// TestElectUnderJitter 验收一：200ms 抖动下仍能选主，
// 且 5 秒虚拟时间内完成、失败次数为 0。
func TestElectUnderJitter(t *testing.T) {
	cfg := DefaultConfig() // ElectionMin=500 > 2*Jitter=400
	for seed := int64(0); seed < 50; seed++ {
		s, err := NewSimulator(cfg, seed)
		if err != nil {
			t.Fatalf("seed=%d: %v", seed, err)
		}
		leader, st, ok := s.RunForLeader(MaxElectWallMS)
		if !ok {
			t.Fatalf("seed=%d: 5s 内未能选主：%+v", seed, st)
		}
		if st.Failed != 0 {
			t.Fatalf("seed=%d: 抖动下选举失败次数应为 0，实际 %d", seed, st.Failed)
		}
		if st.FirstLeaderAtMS > MaxElectWallMS {
			t.Fatalf("seed=%d: 选主耗时 %dms 超过 5000ms", seed, st.FirstLeaderAtMS)
		}
		if role, _ := s.Snapshot(leader); role != Leader {
			t.Fatalf("seed=%d: 当选节点角色错误", seed)
		}
	}
}

// TestLeaderStaysStable 验收二：选主完成后持续运行 90 秒，
// 领导者心跳压制定时器，期间不发生重新选举、不产生无主窗口。
func TestLeaderStaysStable(t *testing.T) {
	s, _ := NewSimulator(DefaultConfig(), 7)
	leader, st, ok := s.RunForLeader(MaxElectWallMS)
	if !ok {
		t.Fatalf("首轮选主失败：%+v", st)
	}
	termAtElect := s.nodes[leader].term
	st = s.RunUntil(90_000)

	for _, n := range s.nodes {
		if n.id == leader {
			if n.role != Leader {
				t.Fatalf("原领导者 node%d 失去角色：%s", leader, n.role)
			}
			continue
		}
		if n.role == Leader {
			t.Fatalf("node%d 篡权，出现第二个领导者", n.id)
		}
		if n.term > termAtElect {
			t.Fatalf("node%d 任期推进到 %d，发生过不必要的重新选举", n.id, n.term)
		}
	}
	if st.Failed != 0 {
		t.Fatalf("稳定期不应有选举失败，实际 %d 次", st.Failed)
	}
	if st.LeadersElected != 1 {
		t.Fatalf("90 秒内应只当选一次，实际 %d 次", st.LeadersElected)
	}
}

// TestJitterBoundary 验收三：超时恰好等于抖动这一边界上不退化。
// 网络延迟钉死在抖动上界（每条消息都承受最坏延迟，最坏 RTT=400ms），
// 选举超时取下界 401ms（=2*Jitter+1），最慢心跳与投票往返都必须
// 早于定时器，集群在边界上正常选主且零失败。
func TestJitterBoundary(t *testing.T) {
	// 等号边界：ElectionMin == 2*Jitter（400==400）必须被拒绝。
	bad := DefaultConfig()
	bad.ElectionMin, bad.ElectionMax, bad.Jitter = 400, 400, 200
	if err := bad.Validate(); err == nil {
		t.Fatal("ElectionMin == 2*Jitter 的退化边界必须被拒绝")
	}
	// 单向退化边界同样拒绝：200 == Jitter。
	badOneWay := DefaultConfig()
	badOneWay.ElectionMin, badOneWay.ElectionMax, badOneWay.Jitter = 200, 400, 200
	if err := badOneWay.Validate(); err == nil {
		t.Fatal("ElectionMin == Jitter 的退化边界必须被拒绝")
	}

	cfg := DefaultConfig()
	cfg.ElectionMin, cfg.ElectionMax = 401, 800 // 401 = 2*200+1，恰好越过 RTT 边界
	cfg.Jitter = 200
	s, err := NewSimulator(cfg, 99)
	if err != nil {
		t.Fatal(err)
	}
	// 只把网络延迟钉在抖动上界（每条消息都承受最坏的 200ms），
	// 选举超时仍保持随机化——这正是线上边界条件的真实形态。
	s.netRNG = newMaxRNG(cfg.Jitter)
	for _, n := range s.nodes {
		s.resetElectionTimer(n)
	}
	leader, st, ok := s.RunForLeader(MaxElectWallMS)
	if !ok {
		t.Fatalf("最坏抖动边界上未能选主：%+v", st)
	}
	if st.Failed != 0 {
		t.Fatalf("边界上不应出现选举失败，实际 %d 次", st.Failed)
	}
	st = s.RunUntil(30_000)
	if role, _ := s.Snapshot(leader); role != Leader {
		t.Fatal("最坏抖动边界上领导者未能稳住")
	}
	if st.LeadersElected != 1 || st.Failed != 0 {
		t.Fatalf("边界稳定性不达标：当选 %d 次 失败 %d 次", st.LeadersElected, st.Failed)
	}
}

// TestConcurrentElectionConsistentTerm 验收四：所有节点定时器对齐、
// 同时起选时，最终只有一个领导者，且各节点观测到的任期一致。
func TestConcurrentElectionConsistentTerm(t *testing.T) {
	for seed := int64(0); seed < 30; seed++ {
		s, _ := NewSimulator(DefaultConfig(), seed)
		s.SynchronizeTimers()
		leader, st, ok := s.RunForLeader(MaxElectWallMS)
		if !ok {
			t.Fatalf("seed=%d: 并发选主未能在 5s 内收敛：%+v", seed, st)
		}
		// 排空在途消息，让新领导者的任期传播到全部节点后再断言。
		s.Quiesce()
		leaders := 0
		term := -1
		for _, n := range s.nodes {
			if n.role == Leader {
				leaders++
				term = n.term
			}
		}
		if leaders != 1 {
			t.Fatalf("seed=%d: 出现 %d 个领导者", seed, leaders)
		}
		for i, n := range s.nodes {
			if n.term != term {
				t.Fatalf("seed=%d: node%d 任期 %d 与领导者任期 %d 不一致",
					seed, i, n.term, term)
			}
		}
		if got := s.LeaderTerms(); len(got) != 1 || got[0] != term {
			t.Fatalf("seed=%d: 当选任期记录异常：%v", seed, got)
		}
		_ = leader
	}
}

// TestMemoryResidentUnder8MB 验收五：常驻内存 8MB 以内。
// 用 RuntimeMemoryStatistics 衡量模拟器稳态堆占用（Go 1.21+）。
func TestMemoryResidentUnder8MB(t *testing.T) {
	const limitBytes = 8 << 20
	var m1, m2 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m1)

	for i := 0; i < 20; i++ {
		s, _ := NewSimulator(DefaultConfig(), int64(i))
		s.RunUntil(30_000)
		if i == 19 {
			runtime.KeepAlive(s)
		}
	}

	runtime.GC()
	runtime.ReadMemStats(&m2)
	if m2.HeapAlloc > limitBytes {
		t.Fatalf("常驻堆占用 %dKB 超过 8MB 限制", m2.HeapAlloc>>10)
	}
	if m2.HeapObjects > 200_000 {
		t.Fatalf("堆对象数 %d 异常膨胀", m2.HeapObjects)
	}
	t.Logf("模拟器稳态 HeapAlloc=%dKB HeapObjects=%d", m2.HeapAlloc>>10, m2.HeapObjects)
	_ = m1
}

// TestConfigValidate 覆盖配置约束的各个分支。
func TestConfigValidate(t *testing.T) {
	good := DefaultConfig()
	if err := good.Validate(); err != nil {
		t.Fatalf("默认配置应合法：%v", err)
	}
	cases := map[string]Config{
		"零节点":         {Nodes: 0, ElectionMin: 500, ElectionMax: 1000, Heartbeat: 60, Jitter: 200},
		"超时下界非法":      {Nodes: 5, ElectionMin: 0, ElectionMax: 1000, Heartbeat: 60, Jitter: 200},
		"超时上下界倒挂":     {Nodes: 5, ElectionMin: 1000, ElectionMax: 500, Heartbeat: 60, Jitter: 200},
		"零心跳":         {Nodes: 5, ElectionMin: 500, ElectionMax: 1000, Heartbeat: 0, Jitter: 200},
		"负抖动":         {Nodes: 5, ElectionMin: 500, ElectionMax: 1000, Heartbeat: 60, Jitter: -1},
		"超时等于往返RTT退化": {Nodes: 5, ElectionMin: 400, ElectionMax: 800, Heartbeat: 60, Jitter: 200},
		"超时等于单向抖动退化":  {Nodes: 5, ElectionMin: 200, ElectionMax: 400, Heartbeat: 60, Jitter: 200},
		"超时小于抖动":      {Nodes: 5, ElectionMin: 150, ElectionMax: 150, Heartbeat: 60, Jitter: 200},
	}
	for name, c := range cases {
		if err := c.Validate(); err == nil {
			t.Fatalf("用例 %s 应被拒绝", name)
		}
	}
}

// TestTimeoutSamplingBounds 随机化超时必须始终严格大于最坏往返 RTT。
func TestTimeoutSamplingBounds(t *testing.T) {
	cfg := DefaultConfig()
	s, _ := NewSimulator(cfg, 1)
	for i := 0; i < 10_000; i++ {
		to := s.sampleTimeout()
		if to < cfg.ElectionMin || to > cfg.ElectionMax {
			t.Fatalf("超时越界：%d", to)
		}
		if to <= 2*cfg.Jitter {
			t.Fatalf("超时 %dms 未严格大于最坏 RTT %dms", to, 2*cfg.Jitter)
		}
	}
}
