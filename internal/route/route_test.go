package route

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func TestRoute(t *testing.T) {
	if Owner("k", 0) != -1 {
		t.Fatal("零节点应返回 -1")
	}
	o := Owner("k", 3)
	if o < 0 || o > 2 {
		t.Fatalf("归属越界：%d", o)
	}
	if Owner("k", 3) != o {
		t.Fatal("归属应稳定")
	}
	if Moved("k", 0, 3) {
		t.Fatal("非法节点数不应判迁移")
	}
}

// testKeys 生成一批互不相同的键。
func testKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%06d", i)
	}
	return keys
}

func TestOwnerDeterministic(t *testing.T) {
	keys := testKeys(2000)
	for _, n := range []int{1, 2, 3, 5, 16, 64} {
		first := make([]int, len(keys))
		for i, k := range keys {
			first[i] = Owner(k, n)
		}
		for i, k := range keys {
			if got := Owner(k, n); got != first[i] {
				t.Fatalf("节点数 %d 键 %s 两次归属不同：%d vs %d", n, k, first[i], got)
			}
			if first[i] < 0 || first[i] >= n {
				t.Fatalf("节点数 %d 键 %s 归属越界：%d", n, k, first[i])
			}
		}
	}
}

func TestOwnerDistribution(t *testing.T) {
	const nodes, keys = 7, 70000
	counts := make([]int, nodes)
	for _, k := range testKeys(keys) {
		counts[Owner(k, nodes)]++
	}
	// 理想均值 10000；允许 ±20% 偏差，避免随机抖动导致偶发失败。
	for i, c := range counts {
		if c < 8000 || c > 12000 {
			t.Fatalf("节点 %d 负载 %d 偏离均值过多：%v", i, c, counts)
		}
	}
}

func TestMovedRatio(t *testing.T) {
	keys := testKeys(1200)
	for _, c := range []struct{ before, after int }{
		{5, 6}, {6, 5}, {5, 8}, {8, 5}, {3, 4}, {16, 17},
	} {
		moved := 0
		for _, k := range keys {
			if Moved(k, c.before, c.after) {
				moved++
			}
		}
		ratio := float64(moved) / float64(len(keys))
		// 节点数变化时，只有落在新增/删除节点上的键需要迁移，
		// 期望比例为 |after-before|/max(before,after)（5→6 为 16.7%）。
		diff := c.after - c.before
		if diff < 0 {
			diff = -diff
		}
		ideal := float64(diff) / float64(max(c.before, c.after))
		// 1200 个键的抽样波动约 ±3%，上限取 ideal*2+2% 可稳定判定；
		// 5→6 的验收线（<20%）另由 TestMovedRatioAcceptance 专门校验。
		if limit := ideal*2 + 0.02; ratio > limit {
			t.Fatalf("%d→%d 迁移比例 %.1f%% 超过上限 %.1f%%",
				c.before, c.after, ratio*100, limit*100)
		}
		if ratio < ideal*0.5 {
			t.Fatalf("%d→%d 迁移比例 %.1f%% 异常偏低（期望约 %.1f%%）",
				c.before, c.after, ratio*100, ideal*100)
		}
	}
}

func TestMovedRatioAcceptance(t *testing.T) {
	// 验收线：节点数变化时迁移比例必须低于 20%（取模哈希 5→6 为 83%）。
	// 用 20000 个键与多种键格式、多个前缀，确认比例不是被某一批键凑巧压低。
	formats := []func(int) string{
		func(i int) string { return fmt.Sprintf("key-%06d", i) },
		func(i int) string { return fmt.Sprintf("%d", i) },
		func(i int) string { return fmt.Sprintf("user:%d", i) },
		func(i int) string { return fmt.Sprintf("%08x", i*2654435761) },
	}
	prefixes := []string{"", "key-", "session/", "shard/key/"}
	const n = 20000
	for _, f := range formats {
		for _, p := range prefixes {
			for _, c := range []struct{ before, after int }{
				{5, 6}, {6, 5}, {9, 10}, {10, 9}, {3, 4}, {4, 5},
			} {
				moved := 0
				for i := 0; i < n; i++ {
					if Moved(p+f(i), c.before, c.after) {
						moved++
					}
				}
				ratio := float64(moved) / n
				diff := c.after - c.before
				if diff < 0 {
					diff = -diff
				}
				big := max(c.before, c.after)
				// 验收线 20% 校验的是 5→6 这类迁移：单节点变化的理论比例
				// 为 1/max(N)，max(N)=5（4→5）时恰好是 20%，故仅对 max≥6 断言。
				if big >= 6 && ratio >= 0.20 {
					t.Fatalf("前缀 %q %d→%d 迁移比例 %.2f%% 未达验收线 20%%",
						p, c.before, c.after, ratio*100)
				}
				// 迁移比例应接近 |diff|/max，且不超过 20%。
				if want := float64(diff) / float64(big); ratio > want+0.05 || ratio < want-0.05 {
					t.Fatalf("前缀 %q %d→%d 迁移比例 %.2f%% 偏离期望 %.2f%%",
						p, c.before, c.after, ratio*100, want*100)
				}
			}
		}
	}
}

func TestNoMoveWhenStable(t *testing.T) {
	for _, k := range testKeys(500) {
		for _, n := range []int{1, 5, 6, 32} {
			if Moved(k, n, n) {
				t.Fatalf("节点数不变时键 %s 判为迁移", k)
			}
		}
	}
}

func TestMigrationOnlyToNewNode(t *testing.T) {
	// 5→6 只新增 1 个节点：任何迁移的键，在 6 节点下的归属必为新节点 5。
	for _, k := range testKeys(2000) {
		if !Moved(k, 5, 6) {
			continue
		}
		if Owner(k, 6) != 5 {
			t.Fatalf("键 %s 在 5→6 时迁移到了非新节点 %d", k, Owner(k, 6))
		}
	}
	// 6→5 只删除节点 5：迁移的键在 5 节点下不能仍是 5（越界），且删除后归属须为原 0..4 之一。
	for _, k := range testKeys(2000) {
		if !Moved(k, 6, 5) {
			continue
		}
		if Owner(k, 6) != 5 {
			t.Fatalf("键 %s 在 6→5 时原归属不是被删节点 5，却判为迁移", k)
		}
	}
}

func TestConcurrentOwner(t *testing.T) {
	keys := testKeys(4000)
	want := make([]int, len(keys))
	for i, k := range keys {
		want[i] = Owner(k, 6)
	}
	var wg sync.WaitGroup
	errs := make(chan string, 16)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < 4000; i++ {
				idx := r.Intn(len(keys))
				if got := Owner(keys[idx], 6); got != want[idx] {
					select {
					case errs <- fmt.Sprintf("并发读到不一致归属：键 %s 期望 %d 实际 %d", keys[idx], want[idx], got):
					default:
					}
					return
				}
			}
		}(int64(w))
	}
	wg.Wait()
	close(errs)
	if msg := <-errs; msg != "" {
		t.Fatal(msg)
	}
}

func TestRouter(t *testing.T) {
	r := New(6)
	if r.Nodes() != 6 {
		t.Fatalf("节点数错误：%d", r.Nodes())
	}
	for _, k := range testKeys(200) {
		if r.Owner(k) != Owner(k, 6) {
			t.Fatalf("Router.Owner 与包函数不一致：键 %s", k)
		}
		if r.Moved(k, 5) != Moved(k, 6, 5) {
			t.Fatalf("Router.Moved 与包函数不一致：键 %s", k)
		}
	}
	var nilR *Router
	if nilR.Owner("k") != -1 || nilR.Nodes() != 0 || nilR.Moved("k", 5) {
		t.Fatal("nil Router 应安全降级")
	}
	if New(-1).Nodes() != 0 {
		t.Fatal("负节点数应归零")
	}
}

func TestHashBijectiveEnough(t *testing.T) {
	// 简单检查：Hash 对不同键不全部碰撞。
	seen := make(map[uint32]bool)
	for _, k := range testKeys(1000) {
		seen[Hash(k)] = true
	}
	if len(seen) < 990 {
		t.Fatalf("Hash 碰撞过多：%d/1000 唯一", len(seen))
	}
}

func BenchmarkOwner(b *testing.B) {
	keys := testKeys(1024)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		Owner(keys[i&1023], 6)
	}
}
