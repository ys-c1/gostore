package quorum

import (
	"errors"
	"math/bits"
	"testing"
	"time"
)

func TestQuorum(t *testing.T) {
	if !Valid(Config{Nodes: 5, W: 3, R: 3}) {
		t.Fatal("3+3>5 应有效")
	}
	if Valid(Config{Nodes: 5, W: 2, R: 2}) {
		t.Fatal("2+2<=5 不应有效")
	}
	if Valid(Config{Nodes: 0, W: 1, R: 1}) {
		t.Fatal("零节点不应有效")
	}
	if Quorum(5) != 3 {
		t.Fatalf("多数派应为 3：%d", Quorum(5))
	}
}

// 原缺陷：五副本配 2 加 2，W+R == N 被当成有效。等号组合的读写集合
// 可以完全不相交，必须拒绝。
func TestEqualSumRejected(t *testing.T) {
	for n := 1; n <= 64; n++ {
		for w := 1; w <= n; w++ {
			r := n - w
			if r < 1 {
				continue
			}
			if Valid(Config{Nodes: n, W: w, R: r}) {
				t.Fatalf("%d 副本 %d+%d 恰好等于副本总数，应拒绝", n, w, r)
			}
			if err := Validate(Config{Nodes: n, W: w, R: r}); !errors.Is(err, ErrDisjoint) {
				t.Fatalf("%d 副本 %d+%d 应返回 ErrDisjoint：%v", n, w, r, err)
			}
		}
	}
}

// 穷举所有子集对，直接验证：Valid 为真当且仅当最小交集至少为 1。
func TestValidMatchesBruteForceIntersection(t *testing.T) {
	for n := 1; n <= 8; n++ {
		all := 1 << n
		for w := 1; w <= n; w++ {
			for r := 1; r <= n; r++ {
				minInter := n + 1
				for aw := 0; aw < all; aw++ {
					if bits.OnesCount(uint(aw)) != w {
						continue
					}
					for ar := 0; ar < all; ar++ {
						if bits.OnesCount(uint(ar)) != r {
							continue
						}
						if inter := bits.OnesCount(uint(aw & ar)); inter < minInter {
							minInter = inter
						}
					}
				}
				got := Valid(Config{Nodes: n, W: w, R: r})
				want := minInter >= 1
				if got != want {
					t.Fatalf("%d 副本 %d 写 %d 读：Valid=%v，最小交集=%d", n, w, r, got, minInter)
				}
				if got && MinIntersection(Config{Nodes: n, W: w, R: r}) != minInter {
					t.Fatalf("%d 副本 %d 写 %d 读：MinIntersection 应为 %d", n, w, r, minInter)
				}
			}
		}
	}
}

// 偶数副本边界不退化：判据只比较和与总数，奇数偶数同一规则；
// 且 Quorum 在偶数上仍是严格多数派。
func TestEvenReplicaBoundary(t *testing.T) {
	cases := []struct {
		cfg  Config
		want bool
	}{
		{Config{Nodes: 4, W: 2, R: 2}, false},
		{Config{Nodes: 4, W: 2, R: 3}, true},
		{Config{Nodes: 4, W: 3, R: 3}, true},
		{Config{Nodes: 6, W: 3, R: 3}, false},
		{Config{Nodes: 6, W: 3, R: 4}, true},
		{Config{Nodes: 6, W: 4, R: 3}, true},
	}
	for _, c := range cases {
		if got := Valid(c.cfg); got != c.want {
			t.Fatalf("%+v：Valid=%v，应为 %v", c.cfg, got, c.want)
		}
	}
	for _, n := range []int{2, 4, 6, 8, 10} {
		if q := Quorum(n); q <= n/2 || q != n/2+1 {
			t.Fatalf("%d 副本多数派应为 %d：%d", n, n/2+1, q)
		}
	}
}

func TestRangeErrors(t *testing.T) {
	cases := []struct {
		cfg  Config
		want error
	}{
		{Config{Nodes: 0, W: 1, R: 1}, ErrNoNodes},
		{Config{Nodes: -3, W: 1, R: 1}, ErrNoNodes},
		{Config{Nodes: 5, W: 0, R: 3}, ErrQuorumRange},
		{Config{Nodes: 5, W: 3, R: 0}, ErrQuorumRange},
		{Config{Nodes: 5, W: 6, R: 3}, ErrQuorumRange},
		{Config{Nodes: 5, W: 3, R: 6}, ErrQuorumRange},
	}
	for _, c := range cases {
		if err := Validate(c.cfg); !errors.Is(err, c.want) {
			t.Fatalf("%+v 应返回 %v：%v", c.cfg, c.want, err)
		}
	}
	if Valid(Config{Nodes: 5, W: 6, R: 3}) {
		t.Fatal("读写副本数超过副本总数应拒绝")
	}
}

// 验收项：预检耗时 ≤ 0.05 毫秒（50 微秒）。预检只有整数比较，
// 单次成本在几十纳秒。这里按批计时算每次成本，避免单次样本被
// 调度抢占放大；另取最坏值做数量级兜底，防止算法退化成线性扫描。
// 结果写入包级 sink，防止编译器把整次调用优化掉。
func TestValidateLatency(t *testing.T) {
	cfgs := []Config{
		{Nodes: 5, W: 3, R: 3},
		{Nodes: 5, W: 2, R: 2},
		{Nodes: 1024, W: 700, R: 400},
	}
	const iters = 200000
	start := time.Now()
	for i := 0; i < iters; i++ {
		errSink = Validate(cfgs[i%len(cfgs)])
	}
	perCall := time.Since(start) / iters
	if perCall > 50*time.Microsecond {
		t.Fatalf("预检每次耗时 %v 超过 50 微秒", perCall)
	}

	// 最坏单次：只拦截三个数量级以上的退化，不把抢占当失败。
	var worst time.Duration
	for i := 0; i < 20000; i++ {
		t0 := time.Now()
		errSink = Validate(cfgs[i%len(cfgs)])
		if d := time.Since(t0); d > worst {
			worst = d
		}
	}
	if worst > time.Millisecond {
		t.Fatalf("最坏单次预检 %v 超过 1 毫秒，疑似算法退化", worst)
	}
	t.Logf("每次 %v，最坏单次 %v", perCall, worst)
}

// errSink 阻止编译器消除 Validate 调用。
var errSink error

// 预检不分配堆内存：判据只有整数比较。
func TestValidateNoAlloc(t *testing.T) {
	cfg := Config{Nodes: 5, W: 2, R: 2}
	if n := testing.AllocsPerRun(1000, func() { _ = Validate(cfg) }); n != 0 {
		t.Fatalf("预检不应分配堆内存：%v allocs/op", n)
	}
}

func BenchmarkValidate(b *testing.B) {
	cfg := Config{Nodes: 5, W: 3, R: 3}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		errSink = Validate(cfg)
	}
}
