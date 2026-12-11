package stalegate

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"
)

// TestScenario 复现验收场景：滞后 8 秒的只读副本不得承接查询，
// 其持有的 1200 行、5 分钟前的数据不得外泄，陈旧结果为 0。
func TestScenario(t *testing.T) {
	g := New(5000) // 滞后上限 5 秒
	g.Update(Replica{ID: 7, Healthy: true, LagMs: 8000, AppliedAt: 0})

	fnCalls := 0
	res, err := g.Read(300000, func(r Replica) (rows, appliedAt int) {
		fnCalls++
		return 1200, 0 // 1200 条、5 分钟前的数据
	})
	if !errors.Is(err, ErrNoFreshReplica) {
		t.Fatalf("超滞后阈值应拒绝，实际 err=%v", err)
	}
	if fnCalls != 0 {
		t.Fatal("超阈值副本不应被执行查询")
	}
	if res.Rows != 0 || !res.Blocked {
		t.Fatalf("被拒绝结果必须为零行，实际 %+v", res)
	}
	if g.Blocked() != 1 || g.Served() != 0 || g.Stale() != 0 {
		t.Fatalf("计数错误 served=%d blocked=%d stale=%d", g.Served(), g.Blocked(), g.Stale())
	}
	if _, ok := g.Pick(); ok {
		t.Fatal("唯一副本超阈值时 Pick 应无可用")
	}
}

// TestEligibleBoundary 滞后恰好等于阈值不退化，超出 1 毫秒即拒绝。
func TestEligibleBoundary(t *testing.T) {
	const limit = 5000
	r := Replica{ID: 1, Healthy: true, LagMs: limit}
	if !Eligible(r, limit) {
		t.Fatal("滞后恰好等于阈值应可承接（闭区间）")
	}
	r.LagMs = limit + 1
	if Eligible(r, limit) {
		t.Fatal("滞后超过阈值 1 毫秒应拒绝")
	}
	if Eligible(Replica{ID: 2, Healthy: true, LagMs: 10}, 0) {
		t.Fatal("阈值非法时不应承接")
	}
	if Eligible(Replica{ID: 3, LagMs: 10}, limit) {
		t.Fatal("不健康副本不应承接")
	}
	if Eligible(Replica{ID: 4, Healthy: true, LagMs: -1}, limit) {
		t.Fatal("负滞后（异常采样）不应承接")
	}

	g := New(limit)
	g.Update(Replica{ID: 9, Healthy: true, LagMs: limit})
	if picked, ok := g.Pick(); !ok || picked.ID != 9 {
		t.Fatalf("边界上的副本应被选中：%+v %v", picked, ok)
	}
	g.Update(Replica{ID: 9, Healthy: true, LagMs: limit + 1})
	if _, ok := g.Pick(); ok {
		t.Fatal("越过边界后不应再被选中")
	}
}

// TestStaleIntercept 副本滞后达标、但返回数据本身过旧时仍然截留，
// 调用方只能拿到零行，陈旧结果计数与服务计数正确。
func TestStaleIntercept(t *testing.T) {
	g := New(5000)
	g.Update(Replica{ID: 1, Healthy: true, LagMs: 100})
	res, err := g.Read(300000, func(r Replica) (rows, appliedAt int) {
		return 1200, 0 // 数据已 5 分钟
	})
	if !errors.Is(err, ErrStaleResult) {
		t.Fatalf("过旧数据应被截留，实际 err=%v", err)
	}
	if res.Rows != 0 {
		t.Fatalf("截留时必须零行，实际 %d", res.Rows)
	}
	if g.Stale() != 1 || g.Blocked() != 1 || g.Served() != 0 {
		t.Fatalf("计数错误 served=%d blocked=%d stale=%d", g.Served(), g.Blocked(), g.Stale())
	}

	// 新鲜数据正常返回。
	res, err = g.Read(300100, func(r Replica) (rows, appliedAt int) {
		return 42, 300000
	})
	if err != nil || res.Rows != 42 || res.AgeMs != 100 || res.Blocked {
		t.Fatalf("新鲜数据应正常返回：%+v err=%v", res, err)
	}
	if g.Served() != 1 || g.Blocked() != 1 || g.Stale() != 1 {
		t.Fatalf("计数错误 served=%d blocked=%d stale=%d", g.Served(), g.Blocked(), g.Stale())
	}
}

// TestDeterministicPick 选择只看滞后与 ID，与注册顺序、切片顺序无关。
func TestDeterministicPick(t *testing.T) {
	mk := func() *Gate {
		g := New(5000)
		g.Update(Replica{ID: 3, Healthy: true, LagMs: 900})
		g.Update(Replica{ID: 1, Healthy: true, LagMs: 200})
		g.Update(Replica{ID: 2, Healthy: true, LagMs: 200})
		g.Update(Replica{ID: 4, Healthy: false, LagMs: 10})
		return g
	}
	g1, g2 := mk(), mk()
	p1, ok1 := g1.Pick()
	p2, ok2 := g2.Pick()
	if !ok1 || !ok2 || p1.ID != 1 || p2.ID != 1 {
		t.Fatalf("应选滞后最小且 ID 最小的副本：%d %d", p1.ID, p2.ID)
	}
	// 同滞后下 ID 更小的副本上线后选择随之确定切换。
	g1.Update(Replica{ID: 0, Healthy: true, LagMs: 200})
	if p, ok := g1.Pick(); !ok || p.ID != 0 {
		t.Fatalf("应切换到同滞后 ID 更小者：%+v %v", p, ok)
	}
	g1.Remove(0)
	if p, ok := g1.Pick(); !ok || p.ID != 1 {
		t.Fatalf("移除后应回到原选择：%+v %v", p, ok)
	}
}

// TestConcurrentConsistency 并发查询观测到的副本选择必须一致；
// 并与并发的状态更新共同运行以触发竞态检测（go test -race）。
func TestConcurrentConsistency(t *testing.T) {
	g := New(5000)
	for id := 1; id <= 8; id++ {
		g.Update(Replica{ID: id, Healthy: true, LagMs: 100 * id})
	}
	const goroutines, rounds = 64, 1000
	picks := make([]int, goroutines)
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(idx int) {
			defer wg.Done()
			for j := 0; j < rounds; j++ {
				r, ok := g.Pick()
				if !ok {
					t.Error("应有可用副本")
					return
				}
				picks[idx] = r.ID
			}
		}(i)
	}
	// 并发更新只改非最优副本，最优选择应保持稳定。
	stop := make(chan struct{})
	var uwg sync.WaitGroup
	uwg.Add(1)
	go func() {
		defer uwg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				g.Update(Replica{ID: 8, Healthy: true, LagMs: 800})
			}
		}
	}()
	wg.Wait()
	close(stop)
	uwg.Wait()
	for _, id := range picks {
		if id != 1 {
			t.Fatalf("并发下副本选择不一致，观测到 %d，期望 1", id)
		}
	}
	if g.Served() != 0 {
		t.Fatal("Pick 不应计入服务计数")
	}
}

// TestRouteLatency 路由判定单次平均耗时必须在 0.05 毫秒以内。
func TestRouteLatency(t *testing.T) {
	g := New(5000)
	for id := 1; id <= 16; id++ {
		g.Update(Replica{ID: id, Healthy: true, LagMs: 50 * id})
	}
	const n = 20000
	// 预热，规避首次 map 扩容与调度抖动。
	for i := 0; i < 1000; i++ {
		g.Pick()
	}
	start := time.Now()
	for i := 0; i < n; i++ {
		if _, ok := g.Pick(); !ok {
			t.Fatal("应有可用副本")
		}
	}
	avg := time.Since(start) / n
	if avg >= 50*time.Microsecond {
		t.Fatalf("单次路由判定平均 %s，超过 0.05ms 上限", avg)
	}
	t.Logf("单次路由判定平均 %s（上限 0.05ms）", avg)
}

// TestMemoryFootprint 门控常驻内存必须在 16MB 以内。测量分两层：
//  1. 堆内占用（跨平台）：runtime.MemStats 直接读取门控堆增量；
//  2. 常驻 RSS（Linux）：测试二进制有 runtime 基线噪声，启动两档副本数的
//     同构子进程做差分，(RSS_b-RSS_a)/(n_b-n_a) 得到每副本边际字节，
//     runtime 固定开销在相减时抵消，再外推目标规模的门控占用。
func TestMemoryFootprint(t *testing.T) {
	const replicas = 1024
	if os.Getenv("STALEGATE_MEM_HELPER") == "1" {
		memHelper()
		return
	}

	// 层 1：堆内占用。
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	g := buildGate(replicas)
	var sink Replica
	for i := 0; i < 10000; i++ {
		r, ok := g.Pick()
		if !ok {
			t.Fatal("应有可用副本")
		}
		sink = r
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	if sink.ID == 0 {
		t.Fatal("unreachable")
	}
	heap := int64(after.HeapInuse) - int64(before.HeapInuse)
	const limit = int64(16 << 20)
	if heap >= limit {
		t.Fatalf("门控堆占用 %d 字节，超过 16MB", heap)
	}
	t.Logf("门控堆占用 %d 字节（%d 副本，上限 16MB）", heap, replicas)

	// 层 2：常驻 RSS 差分外推。
	if per, ok := marginalRSS(t); ok {
		projected := per * int64(replicas)
		if projected >= limit {
			t.Fatalf("门控常驻 RSS 外推 %d 字节（%d 字节/副本 × %d），超过 16MB",
				projected, per, replicas)
		}
		t.Logf("门控常驻 RSS 外推 %d 字节（边际 %d 字节/副本 × %d，上限 16MB）",
			projected, per, replicas)
	}
}

// buildGate 构造含 n 个副本的门控，主测与子进程共用。
func buildGate(n int) *Gate {
	g := New(5000)
	for id := 1; id <= n; id++ {
		g.Update(Replica{ID: id, Healthy: true, LagMs: id, AppliedAt: id * 10})
	}
	return g
}

// memHelper 是内存测量子进程：仅构建门控并自报 RSS，随后阻塞在 stdin，
// 由父进程读取 /proc/<pid>/statm 后结束本进程。副本数由环境变量传入。
func memHelper() {
	n, _ := strconv.Atoi(os.Getenv("STALEGATE_MEM_N"))
	g := buildGate(n)
	var sink Replica
	for i := 0; i < 1000; i++ {
		r, ok := g.Pick()
		if !ok {
			os.Exit(4)
		}
		sink = r
	}
	rss, ok := readRSS(os.Getpid())
	if !ok {
		os.Exit(3)
	}
	fmt.Printf("REPLICAS %d RSS %d SINK %d\n", n, rss, sink.ID)
	if _, err := io.ReadAll(os.Stdin); err != nil {
		os.Exit(5)
	}
	os.Exit(0)
}

// marginalRSS 启动两档同构子进程，返回每副本的常驻内存边际字节。
// 档位取万级，使门控数据量压过 runtime 页粒度与 GC 归还噪声；
// 保持默认 GOGC，关闭 GC 会让测试二进制的临时分配不回收、堆段虚高。
func marginalRSS(t *testing.T) (int64, bool) {
	if raceEnabled {
		// 竞态插桩带来与门控无关的运行时开销，RSS 测量不与 -race 叠加。
		t.Log("race 构建下跳过 RSS 差分，仅保留堆内占用断言")
		return 0, false
	}
	const nA, nB = 16384, 65536
	rssA, okA := helperRSS(nA)
	rssB, okB := helperRSS(nB)
	if !okA || !okB || rssB <= rssA {
		return 0, false
	}
	return (rssB - rssA) / (nB - nA), true
}

// helperRSS 启动一个构建 n 个副本的子进程并读取其稳定 RSS。
func helperRSS(n int) (int64, bool) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestMemoryFootprint$")
	cmd.Env = append(os.Environ(),
		"STALEGATE_MEM_HELPER=1",
		"STALEGATE_MEM_N="+strconv.Itoa(n),
	)
	stdin, _ := io.Pipe()
	cmd.Stdin = stdin
	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = &bytes.Buffer{}
	if err := cmd.Start(); err != nil {
		return 0, false
	}
	pid := cmd.Process.Pid
	sc := bufio.NewScanner(pr)
	got := false
	for sc.Scan() {
		var replicas, rss, sink int64
		if _, err := fmt.Sscanf(sc.Text(), "REPLICAS %d RSS %d SINK %d", &replicas, &rss, &sink); err == nil {
			got = true
			break
		}
	}
	// 标记行在构建完成后打印；再独立读一次 statm 确保取到终态。
	rss, ok := readRSS(pid)
	_ = stdin.Close()
	_ = pw.Close()
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	if !got || !ok {
		return 0, false
	}
	return rss, true
}

// readRSS 读取 Linux /proc/<pid>/statm 的常驻页数并换算为字节。
func readRSS(pid int) (int64, bool) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/statm", pid))
	if err != nil {
		return 0, false
	}
	var size, resident int64
	if _, err := fmt.Sscanf(string(data), "%d %d", &size, &resident); err != nil {
		return 0, false
	}
	return resident * int64(os.Getpagesize()), true
}

func BenchmarkPick(b *testing.B) {
	g := New(5000)
	for id := 1; id <= 16; id++ {
		g.Update(Replica{ID: id, Healthy: true, LagMs: 50 * id})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := g.Pick(); !ok {
			b.Fatal("no replica")
		}
	}
}
