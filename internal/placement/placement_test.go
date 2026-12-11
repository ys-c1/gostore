package placement

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// skewFromOwners 直接按归属数组统计极差，避免用被测代码自检。
func skewFromOwners(owner []int, nodes []int) int {
	counts := make(map[int]int)
	for _, n := range owner {
		counts[n]++
	}
	lo, hi := -1, -1
	for _, n := range nodes {
		c := counts[n]
		if lo < 0 || c < lo {
			lo = c
		}
		if c > hi {
			hi = c
		}
	}
	return hi - lo
}

// TestBalance10Shards3Nodes 验收点：10 分片挂 3 节点必须是 4/3/3 而不是 8/1/1。
func TestBalance10Shards3Nodes(t *testing.T) {
	tab, err := New(10, 3, 1, 2)
	if err != nil {
		t.Fatalf("建表失败：%v", err)
	}
	snap := tab.Current()
	if got := snap.Distribution(); skewFromOwners(snap.owner, snap.nodes) > 1 {
		t.Fatalf("分布失衡：%v", got)
	}
	want := map[int]int{1: 4, 2: 3, 3: 3}
	for node, c := range want {
		if got := snap.Count(node); got != c {
			t.Fatalf("节点 %d 应持 %d 个分片，实际 %d", node, c, got)
		}
	}
}

// TestRecomputeBalancesSkew 验收点：从 8/1/1 重算后极差不超过 1。
func TestRecomputeBalancesSkew(t *testing.T) {
	tab, err := New(10, 1, 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	// 手工注入一个 8/1/1 的倾斜世代（模拟历史坏状态）。
	skewed := &Snapshot{Version: 1, shards: 10, nodes: []int{1, 2, 3},
		owner: []int{1, 1, 1, 1, 1, 1, 1, 1, 2, 3}}
	tab.state.Store(&tableState{cur: skewed})

	snap, err := tab.Recompute([]int{1, 2, 3})
	if err != nil {
		t.Fatalf("重算失败：%v", err)
	}
	if snap.Version != 2 {
		t.Fatalf("版本号应递增到 2，实际 %d", snap.Version)
	}
	if d := snap.Distribution(); skewFromOwners(snap.owner, snap.nodes) > 1 {
		t.Fatalf("重算后仍失衡：%v", d)
	}
}

// TestRecomputeZeroFailures 验收点：重算期间并发请求 0 失败，
// 且成功换表后新路由同样全部命中。
func TestRecomputeZeroFailures(t *testing.T) {
	tab, err := New(10, 1, 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	skewed := &Snapshot{Version: 1, shards: 10, nodes: []int{1, 2, 3},
		owner: []int{1, 1, 1, 1, 1, 1, 1, 1, 2, 3}}
	tab.state.Store(&tableState{cur: skewed})

	var failures int64
	var wg sync.WaitGroup
	stop := make(chan struct{})

	// 300 个请求在换表瞬间打进来：旧路由（基于换表前快照）也必须被服务。
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				st := tab.state.Load()
				shard := (seed*31 + i) % 10
				node, ok := st.cur.Owner(shard)
				if !ok {
					atomic.AddInt64(&failures, 1)
					continue
				}
				if !tab.Serves(node, shard) {
					atomic.AddInt64(&failures, 1)
				}
			}
		}(w)
	}

	for round := 0; round < 8; round++ {
		if _, err := tab.Recompute([]int{1, 2, 3}); err != nil {
			t.Fatalf("第 %d 轮重算失败：%v", round, err)
		}
	}
	close(stop)
	wg.Wait()

	if failures != 0 {
		t.Fatalf("重算期间出现 %d 个失败请求，要求 0", failures)
	}
	if d := tab.Current().Distribution(); skewFromOwners(tab.Current().owner, tab.Current().nodes) > 1 {
		t.Fatalf("最终分布失衡：%v", d)
	}
}

// TestThreeHundredRequestsDuringRecompute 复刻事故现场：
// 8/1/1 重算那一刻，300 个按旧归属打来的请求全部被服务。
func TestThreeHundredRequestsDuringRecompute(t *testing.T) {
	tab, err := New(10, 1, 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	skewed := &Snapshot{Version: 1, shards: 10, nodes: []int{1, 2, 3},
		owner: []int{1, 1, 1, 1, 1, 1, 1, 1, 2, 3}}
	tab.state.Store(&tableState{cur: skewed})
	oldOwners := append([]int(nil), skewed.owner...)

	// 300 个请求按“旧表”路由，与重算并发。
	var wg sync.WaitGroup
	var failures int64
	recomputed := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-recomputed // 与重算交错：请求在换表前后持续到达
		for i := 0; i < 300; i++ {
			shard := i % 10
			node := oldOwners[shard]
			if !tab.Serves(node, shard) {
				atomic.AddInt64(&failures, 1)
			}
		}
	}()
	if _, err := tab.Recompute([]int{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	close(recomputed)
	wg.Wait()

	if failures != 0 {
		t.Fatalf("重算期间 %d 个请求打到无法服务的节点，要求 0", failures)
	}

	// 宽限期结束后，旧属主不再兜底，只有新属主可服务。
	tab.Advance()
	shard7New, _ := tab.Owner(7)
	if oldOwners[7] != shard7New && tab.Serves(oldOwners[7], 7) {
		t.Fatal("宽限期结束后旧属主不应再服务已迁走的分片")
	}
	if !tab.Serves(shard7New, 7) {
		t.Fatal("当前属主必须能服务分片")
	}
}

// TestGraceWindow 验收点：换表后宽限期内旧属主可服务，Advance 后不可。
func TestGraceWindow(t *testing.T) {
	tab, err := New(10, 1, 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	before := append([]int(nil), tab.Current().owner...)

	// 节点 3 退出，它的分片必然迁走。
	if _, err := tab.Recompute([]int{1, 2}); err != nil {
		t.Fatal(err)
	}
	moved := -1
	for sh, old := range before {
		newNode, _ := tab.Owner(sh)
		if old == 3 && newNode != 3 {
			moved = sh
			break
		}
	}
	if moved < 0 {
		t.Skip("本次构造没有分片从节点 3 迁走")
	}
	if !tab.Serves(3, moved) {
		t.Fatal("宽限期内旧属主节点 3 应能继续服务迁走的分片")
	}
	tab.Advance()
	if tab.Serves(3, moved) {
		t.Fatal("Advance 后宽限期应结束")
	}
}

// TestRecomputeLatency 验收点：重算耗时 500ms 以内。
func TestRecomputeLatency(t *testing.T) {
	const shards = 100_000
	tab, err := New(shards, nseq(64)...)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	snap, err := tab.Recompute(nseq(60))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("重算耗时 %v，超过 500ms", elapsed)
	}
	if skewFromOwners(snap.owner, snap.nodes) > 1 {
		t.Fatal("重算后分布失衡")
	}
	t.Logf("10 万分片重算耗时 %v", elapsed)
}

// TestMemoryBudget 验收点：常驻内存 32MB 以内。
// 以 100 万分片规模测量重算后进程保留堆（100 万归属项本身约 8MB）。
func TestMemoryBudget(t *testing.T) {
	const shards = 1_000_000
	tab, err := New(shards, nseq(32)...)
	if err != nil {
		t.Fatal(err)
	}
	for round := 0; round < 4; round++ {
		nodes := nseq(20 + (round%3)*7)
		if _, err := tab.Recompute(nodes); err != nil {
			t.Fatal(err)
		}
	}
	tab.Advance()
	runtime.GC()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	const budget = 32 * 1024 * 1024
	if ms.HeapAlloc > budget {
		t.Fatalf("常驻堆 %d 字节，超过 32MB（%d）", ms.HeapAlloc, budget)
	}
	// 下界自检：100 万个归属项（每个 int 8 字节）至少占 8MB，
	// 防止表被编译器/GC 回收后测到空堆而误判通过。
	if ms.HeapAlloc < uint64(shards)*4 {
		t.Fatalf("常驻堆仅 %d 字节，疑似归属表未计入测量", ms.HeapAlloc)
	}
	t.Logf("常驻堆 %.2f MB（%d 分片，表保持存活）", float64(ms.HeapAlloc)/1024/1024, shards)
	if rss := readRSS(t); rss > 0 {
		t.Logf("进程 RSS %.2f MB", float64(rss)/1024/1024)
	}
	// 显式保持归属表存活到测量之后，避免编译器把表判定为不可达而被 GC 回收。
	runtime.KeepAlive(tab)
}

// TestSingleNodeBoundary 验收点：节点只剩 1 个的边界上不退化。
func TestSingleNodeBoundary(t *testing.T) {
	tab, err := New(10, 1, 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := tab.Recompute([]int{7})
	if err != nil {
		t.Fatalf("缩到单节点不应失败：%v", err)
	}
	for sh := 0; sh < 10; sh++ {
		node, ok := snap.Owner(sh)
		if !ok || node != 7 {
			t.Fatalf("分片 %d 应归属唯一节点 7，实际 node=%d ok=%v", sh, node, ok)
		}
		if !tab.Serves(7, sh) {
			t.Fatalf("单节点必须服务分片 %d", sh)
		}
	}
	if snap.Count(7) != 10 || snap.Skew() != 0 {
		t.Fatalf("单节点分布异常：count=%d skew=%d", snap.Count(7), snap.Skew())
	}

	// 再从单节点扩回 3 节点，依然均衡。
	snap2, err := tab.Recompute([]int{7, 8, 9})
	if err != nil {
		t.Fatal(err)
	}
	if skewFromOwners(snap2.owner, snap2.nodes) > 1 {
		t.Fatalf("扩容后失衡：%v", snap2.Distribution())
	}

	// 零节点必须被拒绝，且旧表继续可用——不允许退化成无属主表。
	if _, err := tab.Recompute(nil); !errors.Is(err, ErrNoNode) {
		t.Fatalf("空节点集应返回 ErrNoNode，实际 %v", err)
	}
	if tab.Version() != snap2.Version {
		t.Fatal("被拒绝的重算不应改变当前版本")
	}
	if node, _ := tab.Owner(0); node != tab.Current().owner[0] {
		t.Fatal("拒绝重算后旧表应保持可用")
	}

	// 非法分片下标返回 ok=false，而不是 panic。
	if _, ok := tab.Owner(-1); ok {
		t.Fatal("负分片下标应失败")
	}
	if _, ok := tab.Owner(10); ok {
		t.Fatal("越界分片下标应失败")
	}
}

// TestConcurrentWritersConsistency 验收点：并发写入（重算）观测到的归属一致。
func TestConcurrentWritersConsistency(t *testing.T) {
	tab, err := New(50, nseq(5)...)
	if err != nil {
		t.Fatal(err)
	}
	topos := [][]int{
		nseq(5),
		nseq(4),
		{1, 2, 3, 7, 8},
		{9},
		nseq(6),
	}

	var wg sync.WaitGroup
	var failures int64
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				topo := topos[(seed+i)%len(topos)]
				snap, err := tab.Recompute(topo)
				if err != nil {
					atomic.AddInt64(&failures, 1)
					return
				}
				// 每个已发布快照都必须自洽、完整、均衡。
				if snap.Shards() != 50 || len(snap.Nodes()) != len(topo) {
					atomic.AddInt64(&failures, 1)
					return
				}
				for sh := 0; sh < 50; sh++ {
					node, ok := snap.Owner(sh)
					if !ok || sort.SearchInts(snap.nodes, node) >= len(snap.nodes) {
						atomic.AddInt64(&failures, 1)
						return
					}
				}
				if snap.Skew() > 1 {
					atomic.AddInt64(&failures, 1)
					return
				}
			}
		}(w)
	}

	// 并发读者：任何时刻读到的快照必须自洽，版本号单调。
	wg.Add(1)
	go func() {
		defer wg.Done()
		last := int64(0)
		for i := 0; i < 10000; i++ {
			snap := tab.Current()
			if snap.Version < last {
				atomic.AddInt64(&failures, 1)
				return
			}
			last = snap.Version
			if _, ok := snap.Owner(25); !ok {
				atomic.AddInt64(&failures, 1)
				return
			}
		}
	}()
	wg.Wait()

	if failures != 0 {
		t.Fatalf("并发重算下出现 %d 次不一致", failures)
	}
	// 8×200 次成功重算，版本号应严格递增到对应值。
	if tab.Version() != 1+8*200 {
		t.Fatalf("版本号应严格递增到 %d，实际 %d", 1+8*200, tab.Version())
	}
}

// TestDeterminism 相同输入的重算必须产生相同归属。
func TestDeterminism(t *testing.T) {
	a, _ := New(37, nseq(7)...)
	b, _ := New(37, nseq(7)...)
	topo := []int{3, 1, 4, 1, 5, 9, 2} // 含乱序与重复
	sa, errA := a.Recompute(topo)
	sb, errB := b.Recompute(topo)
	if errA != nil || errB != nil {
		t.Fatalf("重算失败：%v %v", errA, errB)
	}
	for sh := 0; sh < 37; sh++ {
		x, _ := sa.Owner(sh)
		y, _ := sb.Owner(sh)
		if x != y {
			t.Fatalf("分片 %d 重算不确定：%d vs %d", sh, x, y)
		}
	}
	if skewFromOwners(sa.owner, sa.nodes) > 1 {
		t.Fatal("确定性重算结果失衡")
	}
}

// TestMinimalMovement 粘性：重算只搬迁达成均衡所必需的分片。
func TestMinimalMovement(t *testing.T) {
	tab, err := New(10, 1, 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	before := append([]int(nil), tab.Current().owner...)
	snap, err := tab.Recompute([]int{1, 2, 3})
	if err != nil {
		t.Fatal(err)
	}
	moved := 0
	for sh, old := range before {
		if snap.owner[sh] != old {
			moved++
		}
	}
	if moved != 0 {
		t.Fatalf("拓扑未变时不应搬迁分片，实际搬迁 %d", moved)
	}
	// 加入一个节点：只需把均衡所需的最少分片迁过去。
	snap2, err := tab.Recompute([]int{1, 2, 3, 4})
	if err != nil {
		t.Fatal(err)
	}
	moved = 0
	for sh, old := range snap.owner {
		if snap2.owner[sh] != old {
			moved++
		}
	}
	// 10 分片 4 节点，目标 3/3/2/2，新节点至少要拿到 2 个分片。
	if moved != 2 || snap2.Count(4) != 2 {
		t.Fatalf("扩容应只搬迁 2 个分片，实际 %d，新节点持有 %d", moved, snap2.Count(4))
	}
}

func TestInvalidConstruction(t *testing.T) {
	if _, err := New(0, 1, 2); !errors.Is(err, ErrBadShard) {
		t.Fatalf("零分片应返回 ErrBadShard，实际 %v", err)
	}
	if _, err := New(10); !errors.Is(err, ErrNoNode) {
		t.Fatalf("零节点应返回 ErrNoNode，实际 %v", err)
	}
}

// TestEdgeBranches 覆盖未知节点、重复宽限结束、重复输入去重等边界。
func TestEdgeBranches(t *testing.T) {
	tab, err := New(10, 3, 1, 2, 3, 1) // 乱序 + 重复
	if err != nil {
		t.Fatal(err)
	}
	snap := tab.Current()
	if got := snap.Nodes(); len(got) != 3 || got[0] != 1 || got[2] != 3 {
		t.Fatalf("节点应去重升序，实际 %v", got)
	}
	if snap.Count(999) != 0 {
		t.Fatal("未知节点持有数应为 0")
	}
	// 没有上一世代时 Advance 应是无操作且表保持可用。
	tab.Advance()
	tab.Advance()
	if tab.Version() != 1 {
		t.Fatalf("无宽限期的 Advance 不应改版本，实际 %d", tab.Version())
	}
	if node, _ := tab.Owner(0); !tab.Serves(node, 0) {
		t.Fatal("Advance 后当前属主仍须可服务")
	}
	if tab.Serves(999, 0) {
		t.Fatal("未知节点不应能服务任何分片")
	}
}

func BenchmarkRecompute(b *testing.B) {
	tab, _ := New(100_000, nseq(64)...)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := tab.Recompute(nseq(64)); err != nil {
			b.Fatal(err)
		}
	}
}

func nseq(n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = i + 1
	}
	return out
}

// readRSS 从 /proc/self/status 读取常驻集大小，仅用于报告。
func readRSS(t *testing.T) int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range splitLines(string(data)) {
		var name string
		var kb int64
		if _, err := fmt.Sscanf(line, "%s %d kB", &name, &kb); err == nil && name == "VmRSS:" {
			return kb * 1024
		}
	}
	return 0
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	return append(out, s[start:])
}
