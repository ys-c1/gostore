package placement

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

// buildTopo 构造 r 个机架、每机架 nodesPerRack 个节点的拓扑。
func buildTopo(r, nodesPerRack int) []Node {
	nodes := make([]Node, 0, r*nodesPerRack)
	id := 0
	for ri := 0; ri < r; ri++ {
		for ni := 0; ni < nodesPerRack; ni++ {
			nodes = append(nodes, Node{ID: id, Rack: rackName(ri)})
			id++
		}
	}
	return nodes
}

func rackName(i int) string {
	return "r" + string(rune('a'+i))
}

func TestRejectBadTopology(t *testing.T) {
	if _, err := New(nil); err == nil {
		t.Fatal("空拓扑应报错")
	}
	if _, err := New([]Node{{ID: 1, Rack: ""}}); err == nil {
		t.Fatal("空机架名应报错")
	}
	if _, err := New([]Node{{ID: 1, Rack: "a"}, {ID: 1, Rack: "b"}}); err == nil {
		t.Fatal("重复节点应报错")
	}
}

func TestPlaceSpreadAcrossRacks(t *testing.T) {
	p, err := New(buildTopo(5, 4)) // 5 机架 20 节点
	if err != nil {
		t.Fatal(err)
	}
	for n := 1; n <= 5; n++ {
		for key := uint64(1); key <= 500; key++ {
			reps, err := p.Place(key, n)
			if err != nil {
				t.Fatalf("Place(%d,%d): %v", key, n, err)
			}
			if len(reps) != n {
				t.Fatalf("副本数不对: 得 %d 要 %d", len(reps), n)
			}
			if !p.Spread(reps) {
				t.Fatalf("key=%d n=%d 副本未分散到不同机架: %v", key, n, reps)
			}
			if err := p.Check(reps); err != nil {
				t.Fatalf("自检应通过: %v", err)
			}
		}
	}
}

// 回归原始故障：三个副本全落同一机架时，放置校验必须拒绝。
func TestCheckRejectsSameRack(t *testing.T) {
	p, err := New(buildTopo(3, 3))
	if err != nil {
		t.Fatal(err)
	}
	bad := []int{0, 1, 2} // 机架 a 的三个节点（buildTopo 机架内连续编号）
	if p.Spread(bad) {
		t.Fatal("同机架三副本不应判为分散")
	}
	if err := p.Check(bad); err == nil {
		t.Fatal("同机架三副本必须被放置校验拒绝")
	}
	if p.Balanced(bad) {
		t.Fatal("同机架三副本不应判为均衡")
	}
	ok, err := p.Place(42, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Spread(ok) || p.Check(ok) != nil {
		t.Fatal("合法放置未通过校验")
	}
}

// 1200 条写入、三副本：任一机架断电，丢数据为 0。
func TestSingleRackFailureZeroLoss(t *testing.T) {
	const writes = 1200
	p, err := New(buildTopo(5, 4))
	if err != nil {
		t.Fatal(err)
	}
	placed := make(map[uint64][]int, writes)
	for key := uint64(1); key <= writes; key++ {
		reps, err := p.Place(key, 3)
		if err != nil {
			t.Fatal(err)
		}
		placed[key] = reps
	}
	for ri := 0; ri < p.RackCount(); ri++ {
		lost := p.LostOnRackFailure(placed, rackName(ri))
		if lost != 0 {
			t.Fatalf("机架 %s 断电丢失 %d 条写入，应为 0", rackName(ri), lost)
		}
	}
}

// 边界：副本数超过机架数时不退化——按机架均摊，各机架至多相差 1，
// 且同一节点不会承载同一 key 的两个副本。
func TestMoreReplicasThanRacks(t *testing.T) {
	p, err := New(buildTopo(3, 4)) // 3 机架 12 节点
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		n          int
		wantMinMax int
	}{
		{4, 2},  // 2,1,1
		{5, 2},  // 2,2,1
		{6, 2},  // 2,2,2
		{7, 3},  // 3,2,2
		{9, 3},  // 3,3,3
		{12, 4}, // 4,4,4 铺满全部节点
	}
	for _, c := range cases {
		for key := uint64(1); key <= 300; key++ {
			reps, err := p.Place(key, c.n)
			if err != nil {
				t.Fatalf("Place(%d,%d): %v", key, c.n, err)
			}
			if !p.Balanced(reps) {
				t.Fatalf("n=%d 未按机架均摊: %v", c.n, reps)
			}
			if err := p.Check(reps); err != nil {
				t.Fatalf("n=%d 自检失败: %v", c.n, err)
			}
			seen := map[int]bool{}
			for _, id := range reps {
				if seen[id] {
					t.Fatalf("n=%d 节点 %d 承载同一 key 的重复副本", c.n, id)
				}
				seen[id] = true
			}
			counts := map[int]int{}
			for _, id := range reps {
				counts[p.nodeRack[p.nodeIndex[id]]]++
			}
			for _, k := range counts {
				if k > c.wantMinMax {
					t.Fatalf("n=%d 单机架副本数 %d 超过上限 %d", c.n, k, c.wantMinMax)
				}
			}
		}
	}

	// 超过总节点数：明确报错而非静默退化。
	if _, err := p.Place(1, 13); err == nil {
		t.Fatal("副本数超过节点总数应报错")
	}
	if _, err := p.Place(1, 0); err == nil {
		t.Fatal("非正副本数应报错")
	}
}

// 机架容量受限时的配额转移：仍须满足分散、不超容量与自检。
func TestUnevenRackCapacity(t *testing.T) {
	nodes := []Node{
		{0, "a"}, {1, "a"},
		{2, "b"}, {3, "b"}, {4, "b"}, {5, "b"},
		{6, "c"},
	}
	p, err := New(nodes)
	if err != nil {
		t.Fatal(err)
	}
	capOf := map[int]int{0: 2, 1: 4, 2: 1}
	for n := 1; n <= 7; n++ {
		reps, err := p.Place(99, n)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if len(reps) != n {
			t.Fatalf("n=%d 返回副本数 %d", n, len(reps))
		}
		seenNode := map[int]bool{}
		rackCount := map[int]int{}
		for _, id := range reps {
			if seenNode[id] {
				t.Fatalf("n=%d 出现重复节点", n)
			}
			seenNode[id] = true
			ri := p.nodeRack[p.nodeIndex[id]]
			rackCount[ri]++
			if rackCount[ri] > capOf[ri] {
				t.Fatalf("n=%d 机架 %s 超出节点容量", n, p.racks[ri])
			}
		}
		if err := p.Check(reps); err != nil {
			t.Fatalf("n=%d 自检失败: %v", n, err)
		}
		// n <= 机架数时必须机架互异。
		if n <= p.RackCount() && !p.Spread(reps) {
			t.Fatalf("n=%d 未做到机架互异", n)
		}
	}

	// 容量受限下机架互异仍是硬保证：n=3 不得把两个副本塞进容量大的机架。
	reps, err := p.Place(99, 3)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Spread(reps) {
		t.Fatalf("容量不对称时 n=3 未机架互异: %v", reps)
	}
}

// 并发放置：同一 key 任何时序下结果完全一致；不同 key 分布与串行一致。
func TestConcurrentPlacementConsistency(t *testing.T) {
	p, err := New(buildTopo(6, 4))
	if err != nil {
		t.Fatal(err)
	}
	const goroutines = 32
	const perG = 200

	// 先串行算出基准结果。
	baseline := map[uint64][]int{}
	for key := uint64(1); key <= 500; key++ {
		reps, err := p.Place(key, 3)
		if err != nil {
			t.Fatal(err)
		}
		baseline[key] = reps
	}

	// 全新放置器上并发跑，结果必须与基准逐条相等。
	p2, _ := New(buildTopo(6, 4))
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				key := uint64(seed*perG+i)%500 + 1
				reps, err := p2.Place(key, 3)
				if err != nil {
					t.Error(err)
					return
				}
				want := baseline[key]
				if len(reps) != len(want) {
					t.Errorf("key=%d 副本数不一致", key)
					return
				}
				for j := range reps {
					if reps[j] != want[j] {
						t.Errorf("key=%d 并发放置结果漂移: %v != %v", key, reps, want)
						return
					}
				}
			}
		}(g)
	}
	wg.Wait()

	// 同一 key 由不同 goroutine 同时放置，结果必须逐字节相同。
	p3, _ := New(buildTopo(6, 4))
	const dup = 16
	results := make([][]int, dup)
	var wg2 sync.WaitGroup
	for i := 0; i < dup; i++ {
		wg2.Add(1)
		go func(i int) {
			defer wg2.Done()
			r, err := p3.Place(7777, 5)
			if err != nil {
				t.Error(err)
				return
			}
			results[i] = r
		}(i)
	}
	wg2.Wait()
	for i := 1; i < dup; i++ {
		for j := range results[0] {
			if results[i][j] != results[0][j] {
				t.Fatal("同 key 并发放置观测到不同分布")
			}
		}
	}
}

// 长期运行后分布仍均匀：每机架承载的副本数偏差不超过 10%。
func TestDistributionEvenness(t *testing.T) {
	const racks = 5
	p, err := New(buildTopo(racks, 4))
	if err != nil {
		t.Fatal(err)
	}
	const writes = 5000
	rackLoad := make([]int, racks)
	for key := uint64(1); key <= writes; key++ {
		reps, err := p.Place(key, 3)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range reps {
			rackLoad[p.nodeRack[p.nodeIndex[id]]]++
		}
	}
	ideal := writes * 3 / racks
	for ri, load := range rackLoad {
		dev := load - ideal
		if dev < 0 {
			dev = -dev
		}
		if dev*10 > ideal {
			t.Fatalf("机架 %s 负载 %d 偏离理想值 %d 超过 10%%", rackName(ri), load, ideal)
		}
	}
}

// 验收：单次放置判定在 0.1 毫秒以内。
func TestPlacementLatency(t *testing.T) {
	p, err := New(buildTopo(10, 8)) // 80 节点
	if err != nil {
		t.Fatal(err)
	}
	// 预热
	for i := 0; i < 1000; i++ {
		if _, err := p.Place(uint64(i), 3); err != nil {
			t.Fatal(err)
		}
	}
	const n = 10000
	start := time.Now()
	for i := 0; i < n; i++ {
		if _, err := p.Place(uint64(i+1000), 3); err != nil {
			t.Fatal(err)
		}
	}
	avg := time.Since(start).Nanoseconds() / n
	const limitNs = 100_000 // 0.1ms
	if avg > limitNs {
		t.Fatalf("平均放置判定 %dns 超过 %dns", avg, limitNs)
	}
	t.Logf("平均放置判定 %dns（上限 %dns）", avg, limitNs)
}

// 验收：常驻内存在 16MB 以内。
func TestResidentMemory(t *testing.T) {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	p, err := New(buildTopo(32, 16)) // 512 节点的较大拓扑
	if err != nil {
		t.Fatal(err)
	}
	// 产生真实负载，防止拓扑被优化掉。
	for i := 0; i < 10000; i++ {
		if _, err := p.Place(uint64(i), 3); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	heap := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	const limit = 16 << 20 // 16MB
	if heap < 0 {
		heap = int64(p.SizeBytes())
	}
	if heap > limit {
		t.Fatalf("常驻堆内存 %d 字节超过 16MB", heap)
	}
	t.Logf("常驻堆增量 %d 字节，SizeBytes 估算 %d 字节（上限 %d）", heap, p.SizeBytes(), limit)
}

// 放置器自身的输出在任何拓扑、任何副本数下都必须通过 Check。
func TestPlaceOutputsAlwaysCheck(t *testing.T) {
	topos := [][]Node{
		buildTopo(3, 3),
		buildTopo(5, 4),
		buildTopo(8, 2),
		{
			{0, "a"}, {1, "a"},
			{2, "b"}, {3, "b"}, {4, "b"}, {5, "b"},
			{6, "c"},
		},
	}
	for ti, nodes := range topos {
		p, err := New(nodes)
		if err != nil {
			t.Fatal(err)
		}
		for n := 1; n <= p.NodeCount(); n++ {
			for key := uint64(1); key <= 100; key++ {
				reps, err := p.Place(key, n)
				if err != nil {
					t.Fatalf("topo=%d key=%d n=%d: %v", ti, key, n, err)
				}
				if err := p.Check(reps); err != nil {
					t.Fatalf("topo=%d key=%d n=%d 自身输出未通过 Check: %v", ti, key, n, err)
				}
			}
		}
	}
}

// Check 必须拒绝各类非法外部放置。
func TestCheckRejectsBadPlacements(t *testing.T) {
	p, err := New(buildTopo(3, 3))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Check([]int{0, 3, 999}); err == nil {
		t.Fatal("未知节点应报错")
	}
	if err := p.Check([]int{0, 0, 1}); err == nil {
		t.Fatal("重复节点应报错")
	}
	// 容量均为 3：[3,0,0] 存在可改善转移，必须拒绝。
	if err := p.Check([]int{0, 1, 2}); err == nil {
		t.Fatal("单机架三副本应被拒绝")
	}
	// [2,1,0] 差为 2 且空机架有余量，必须拒绝。
	if err := p.Check([]int{0, 1, 3, 4}); err == nil {
		t.Fatal("非均衡放置 [2,1,0] 应被拒绝")
	}
	// [2,1,1] 是 n=4 的最优均摊，应通过。
	if err := p.Check([]int{0, 1, 3, 6}); err != nil {
		t.Fatalf("最优均摊放置应通过: %v", err)
	}
}

// 并发记账：所有节点负载之和必须精确等于放置的副本总数。
func TestConcurrentLoadAccounting(t *testing.T) {
	p, err := New(buildTopo(6, 4))
	if err != nil {
		t.Fatal(err)
	}
	const goroutines = 16
	const perG = 500
	const rf = 3
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < perG; i++ {
				if _, err := p.Place(uint64(seed*perG+i+1), rf); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	var total uint64
	for id := 0; id < p.NodeCount(); id++ {
		load, ok := p.Load(id)
		if !ok {
			t.Fatalf("节点 %d 负载查询失败", id)
		}
		total += load
	}
	want := uint64(goroutines * perG * rf)
	if total != want {
		t.Fatalf("负载总和 %d 不等于放置副本总数 %d", total, want)
	}
}

func BenchmarkPlace3(b *testing.B) {
	p, err := New(buildTopo(10, 8))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.Place(uint64(i), 3); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPlaceParallel(b *testing.B) {
	p, err := New(buildTopo(10, 8))
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var k uint64
		for pb.Next() {
			k++
			if _, err := p.Place(k, 3); err != nil {
				b.Fatal(err)
			}
		}
	})
}
