package raftelect

import "testing"

// TestClusterSizes 覆盖 3/5/7 节点规模：法定人数随规模变化，
// 任意规模在 200ms 抖动下都要 5s 内选主且零失败。
func TestClusterSizes(t *testing.T) {
	for _, nodes := range []int{3, 5, 7} {
		cfg := DefaultConfig()
		cfg.Nodes = nodes
		for seed := int64(0); seed < 20; seed++ {
			s, err := NewSimulator(cfg, seed)
			if err != nil {
				t.Fatalf("nodes=%d seed=%d: %v", nodes, seed, err)
			}
			_, st, ok := s.RunForLeader(MaxElectWallMS)
			if !ok {
				t.Fatalf("nodes=%d seed=%d: 5s 内未能选主：%+v", nodes, seed, st)
			}
			if st.Failed != 0 {
				t.Fatalf("nodes=%d seed=%d: 失败 %d 次", nodes, seed, st.Failed)
			}
			s.Quiesce()
			leaders := 0
			for _, n := range s.nodes {
				if n.role == Leader {
					leaders++
				}
			}
			if leaders != 1 {
				t.Fatalf("nodes=%d seed=%d: 领导者数 %d", nodes, seed, leaders)
			}
		}
	}
}

// TestSingleNode 单节点集群应立即自选，不受抖动影响。
func TestSingleNode(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Nodes = 1
	cfg.Jitter = 200
	s, err := NewSimulator(cfg, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, st, ok := s.RunForLeader(MaxElectWallMS)
	if !ok {
		t.Fatalf("单节点未能自选：%+v", st)
	}
	if st.Failed != 0 || st.LeadersElected != 1 {
		t.Fatalf("单节点指标异常：%+v", st)
	}
}

// TestQuorumSizes 法定人数随集群规模正确变化。
func TestQuorumSizes(t *testing.T) {
	cases := map[int]int{1: 1, 3: 2, 5: 3, 7: 4, 9: 5}
	for nodes, want := range cases {
		if got := Quorum(nodes); got != want {
			t.Fatalf("%d 节点法定人数应为 %d，实际 %d", nodes, want, got)
		}
	}
}
