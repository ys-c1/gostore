package witness

import (
	"sync"
	"testing"
)

// 题面事故的票单形状：节点 1 是数据副本且赞成，节点 2 是另一个数据副本
// 但反对（不可用），节点 3 是只旁听、不存数据的节点且投了赞成。
// 集群拓扑 = 2 个数据成员 + 1 个旁听节点。
func incidentVotes() []Vote {
	return []Vote{
		{Node: 1, Granted: true},
		{Node: 2, Granted: false},
		{Node: 3, Granted: true, Witness: true},
	}
}

// 验收核心：票数只按存数据的成员算。旁听票被排除，分母是数据成员数 2，
// 门槛 Quorum(2)=2；只有 1 张数据赞成票时不得判定多数派。
func TestIncidentShapeObserverVoteExcluded(t *testing.T) {
	vs := incidentVotes()

	tally := Count(vs, 2)
	if tally.DataMembers != 2 || tally.Need != 2 {
		t.Fatalf("分母/门槛错误：%+v", tally)
	}
	if tally.DataYes != 1 {
		t.Fatalf("数据赞成票应为 1（节点 3 的旁听赞成不得计入），实际 %d", tally.DataYes)
	}
	if tally.ObserverVotes != 1 || tally.ObserverYes != 1 {
		t.Fatalf("旁听票应被观测但排除：%+v", tally)
	}
	if tally.Pass || Enough(vs, 2) {
		t.Fatal("1 张数据赞成 + 1 张旁听赞成不得构成数据多数派（事故根因）")
	}

	// 对照旧口径：3 个总节点、两张赞成（含旁听）被误判为多数派。
	if !LegacyEnough(vs, 3) {
		t.Fatal("旧口径应当复现事故误判，否则对照模型失效")
	}

	// 两个数据副本都赞成时才达标（旁听节点是否存在都不影响）。
	bothData := []Vote{
		{Node: 1, Granted: true},
		{Node: 2, Granted: true},
		{Node: 3, Granted: true, Witness: true},
	}
	if !Enough(bothData, 2) {
		t.Fatal("2/2 数据成员赞成必须达标，旁听票不应影响该判定")
	}
	withoutObserver := bothData[:2]
	if Count(bothData, 2).DataYes != Count(withoutObserver, 2).DataYes {
		t.Fatal("加入旁听票前后数据赞成数必须一致")
	}
}

func TestQuorumBounds(t *testing.T) {
	cases := map[int]int{0: 0, -3: 0, 1: 1, 2: 2, 3: 2, 4: 3, 5: 3, 7: 4, 8: 5}
	for n, want := range cases {
		if got := Quorum(n); got != want {
			t.Fatalf("Quorum(%d)=%d， want %d", n, got, want)
		}
	}
}

// 边界矩阵：数据成员 n=1..9，赞成数据票取 q-1/q/q+1；
// 每种拓扑再叠加 0..4 个旁听赞成票，判定结果必须只由数据票决定。
func TestBoundaryMatrixObserversDoNotMoveQuorum(t *testing.T) {
	for n := 1; n <= 9; n++ {
		q := Quorum(n)
		for _, yes := range []int{q - 1, q, q + 1} {
			if yes < 0 || yes > n {
				continue
			}
			want := yes >= q
			for obs := 0; obs <= 4; obs++ {
				vs := make([]Vote, 0, n+obs)
				// yes 个数据赞成，其余数据票反对。
				for i := 0; i < n; i++ {
					vs = append(vs, Vote{Node: i + 1, Granted: i < yes})
				}
				// obs 个旁听节点全部投赞成（最容易诱导旧口径误判的形状）。
				for j := 0; j < obs; j++ {
					vs = append(vs, Vote{Node: 100 + j, Granted: true, Role: RoleObserver})
				}
				got := Enough(vs, n)
				if got != want {
					t.Fatalf("n=%d q=%d dataYes=%d observers=%d：判定=%v want %v",
						n, q, yes, obs, got, want)
				}
				tl := Count(vs, n)
				if tl.DataYes != yes || tl.ObserverYes != obs {
					t.Fatalf("n=%d yes=%d obs=%d 计票字段错误：%+v", n, yes, obs, tl)
				}
				if tl.Pass != want {
					t.Fatalf("Tally.Pass 与 Enough 不一致")
				}
			}
		}
	}

	// 恰好一半的偶数边界：n=4，2 张数据赞成 = 一半但不是多数（q=3）。
	half := []Vote{{Node: 1, Granted: true}, {Node: 2, Granted: true},
		{Node: 3, Granted: false}, {Node: 4, Granted: false},
		{Node: 9, Granted: true, Witness: true}, {Node: 10, Granted: true, Role: RoleObserver}}
	if Enough(half, 4) {
		t.Fatal("4 个数据成员恰有 2 票（一半）不得判为多数派")
	}
}

func TestExplicitRoleAndMemberTopology(t *testing.T) {
	members := []Member{
		{ID: 1, Role: RoleData},
		{ID: 2, Role: RoleData},
		{ID: 3, Role: RoleObserver},
		{ID: 4, Role: RoleObserver},
	}
	if got := DataMemberCount(members); got != 2 {
		t.Fatalf("数据成员数应为 2，实际 %d", got)
	}
	// 用 Role 而非 Witness 标记旁听，口径同样排除。
	vs := []Vote{
		{Node: 1, Granted: true},
		{Node: 2, Granted: false},
		{Node: 3, Granted: true, Role: RoleObserver},
		{Node: 4, Granted: true, Role: RoleObserver},
	}
	tl := Count(vs, DataMemberCount(members))
	if tl.Pass || tl.DataYes != 1 || tl.ObserverYes != 2 {
		t.Fatalf("RoleObserver 未被正确排除：%+v", tl)
	}
}

func TestZeroDataMembersNeverPasses(t *testing.T) {
	vs := []Vote{{Node: 1, Granted: true, Witness: true}}
	if Count(vs, 0).Pass || Enough(vs, 0) {
		t.Fatal("没有存数据的成员时，即使旁听票全赞成也不得通过")
	}
}

// 并发计票一致性：同一票单被多个 goroutine 同时计数，结果必须与串行
// 基准完全相同；Collector 并发收票时，任意快照内部一致且终值正确。
func TestConcurrentCountObservationsConsistent(t *testing.T) {
	vs := incidentVotes()
	const goroutines = 16
	const iterations = 2000
	want := Count(vs, 2)

	var wg sync.WaitGroup
	var mu sync.Mutex
	mismatches := 0
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				got := Count(vs, 2)
				if got != want {
					mu.Lock()
					mismatches++
					mu.Unlock()
					return
				}
				// 用 Enough 再观测一次，必须与 Tally.Pass 一致。
				if Enough(vs, 2) != want.Pass {
					mu.Lock()
					mismatches++
					mu.Unlock()
					return
				}
			}
		}()
	}
	wg.Wait()
	if mismatches != 0 {
		t.Fatalf("并发计票出现 %d 次不一致观测", mismatches)
	}

	// Collector：G 个 goroutine 各投固定票，并发 Add + 并发 Snapshot。
	c := NewCollector(3) // 拓扑：3 个数据成员
	ballot := []Vote{
		{Node: 1, Granted: true},
		{Node: 2, Granted: true},
		{Node: 3, Granted: false},
		{Node: 4, Granted: true, Witness: true},
	}
	var addWG, snapWG sync.WaitGroup
	const adders, perAdder = 8, 100
	addWG.Add(adders)
	for a := 0; a < adders; a++ {
		go func(seed int) {
			defer addWG.Done()
			for i := 0; i < perAdder; i++ {
				v := ballot[(seed+i)%len(ballot)]
				tl := c.Add(v)
				if tl.DataYes > tl.DataVotesSeen || tl.ObserverYes > tl.ObserverVotes ||
					tl.Need != Quorum(3) || tl.Pass != (tl.DataYes >= tl.Need) {
					t.Errorf("Add 返回了不自洽快照：%+v", tl)
					return
				}
			}
		}(a)
	}
	snapWG.Add(4)
	for s := 0; s < 4; s++ {
		go func() {
			defer snapWG.Done()
			for i := 0; i < 5000; i++ {
				tl := c.Snapshot()
				// 快照必须满足计票内部不变量：赞成数不超过对应票数，
				// Pass 与门槛判定一致。
				if tl.DataYes > tl.DataVotesSeen || tl.ObserverYes > tl.ObserverVotes ||
					tl.Need != Quorum(3) || tl.Pass != (tl.DataYes >= tl.Need) {
					t.Errorf("Snapshot 不自洽：%+v", tl)
					return
				}
			}
		}()
	}
	addWG.Wait()
	snapWG.Wait()

	final := c.Snapshot()
	totalVotes := adders * perAdder
	if c.Len() != totalVotes {
		t.Fatalf("收集票数=%d want %d", c.Len(), totalVotes)
	}
	// 每张完整票单循环里数据赞成占 2/3（节点 1、2），旁听赞成占 1/4。
	// 直接用串行 Count 复算，避免硬编码循环配比。
	all := c.Votes()
	if final != Count(all, 3) {
		t.Fatal("Collector 终态与串行 Count 不一致")
	}
	if final.DataYes == 0 || !final.Pass {
		t.Fatalf("并发收集的终态应达到 3 数据成员的多数派：%+v", final)
	}
}

// Count 必须零堆分配（计票热路径的内存口径）。
func TestCountAllocs(t *testing.T) {
	vs := make([]Vote, 64)
	for i := range vs {
		vs[i] = Vote{Node: i, Granted: i%2 == 0}
		if i%7 == 0 {
			vs[i].Witness = true
		}
	}
	allocs := testing.AllocsPerRun(1000, func() { _ = Count(vs, 48) })
	if allocs != 0 {
		t.Fatalf("Count 每次产生 %.2f 次堆分配，要求 0", allocs)
	}
}

func BenchmarkCountIncident(b *testing.B) {
	vs := incidentVotes()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Count(vs, 2)
	}
}

func BenchmarkCountLargeCluster(b *testing.B) {
	// 9 个数据成员 + 4 个旁听节点的典型票单。
	vs := make([]Vote, 0, 13)
	for i := 0; i < 9; i++ {
		vs = append(vs, Vote{Node: i + 1, Granted: i < 5})
	}
	for j := 0; j < 4; j++ {
		vs = append(vs, Vote{Node: 100 + j, Granted: true, Role: RoleObserver})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Count(vs, 9)
	}
}
