package failback

import (
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	// 验收口径常量，集中放置避免魔法数字。
	wantReflow    = 0.90          // 回流率 >= 90%
	wantDeviation = 0.20          // 负载偏差 < 20%
	wantMaxPickNs = int64(50_000) // 回退判定 <= 0.05ms = 50µs
	wantMemBytes  = 16 << 20      // 常驻内存 <= 16MB
)

func sec(n int) time.Time { return time.Unix(int64(n), 0) }

func newTestRouter(t *testing.T) *Router {
	t.Helper()
	r, err := NewRouter(1, 2, DefaultConfig())
	if err != nil {
		t.Fatalf("构造路由器失败: %v", err)
	}
	return r
}

// 基础状态机：阈值翻转、恢复需连续成功、抖动不提前恢复。
func TestStateMachineThresholds(t *testing.T) {
	r := newTestRouter(t)

	// 两次失败未达阈值（默认 3），仍判健康。
	r.RecordPrimary(false, sec(1))
	r.RecordPrimary(false, sec(2))
	if r.PrimaryState() != StateHealthy {
		t.Fatal("未达失败阈值不应判不可用")
	}
	// 第三次失败 -> 不可用，Pick 改投备节点。
	r.RecordPrimary(false, sec(3))
	if r.PrimaryState() != StateUnhealthy || r.Pick() != 2 {
		t.Fatal("达到失败阈值应切到备节点")
	}

	// 恢复中途插入一次失败：连续成功计数必须清零，不能提前回流。
	r.RecordPrimary(true, sec(4))
	if r.PrimaryState() != StateUnhealthy {
		t.Fatal("单次成功不应恢复")
	}
	r.RecordPrimary(false, sec(5))
	r.RecordPrimary(true, sec(6))
	if r.PrimaryState() != StateUnhealthy {
		t.Fatal("成功计数被失败打断后不应恢复")
	}
	r.RecordPrimary(true, sec(7))
	if r.PrimaryState() != StateHealthy {
		t.Fatal("连续两次成功应恢复")
	}
	if r.Pick() != 1 {
		t.Fatal("恢复后必须确定性回到主节点")
	}
}

// 主节点持续不可用这一边界：长期停留备节点，状态不回退、不退化。
func TestPrimaryPermanentlyDown(t *testing.T) {
	r := newTestRouter(t)
	for i := 1; i <= 1000; i++ {
		r.RecordPrimary(false, sec(i))
	}
	if r.PrimaryState() != StateUnhealthy {
		t.Fatal("持续失败应稳定保持不可用")
	}
	for i := 0; i < 10_000; i++ {
		if got := r.Pick(); got != 2 {
			t.Fatalf("主持续不可用时请求必须稳定压在备节点，得到 %d", got)
		}
	}
	if r.BackupPicks() != 10_000 || r.PrimaryPicks() != 0 {
		t.Fatal("持续不可用边界上选路计数不应漂移")
	}

	// 恢复窗口：单次成功仍不恢复，连续成功后才恢复，边界行为可收敛。
	r.RecordPrimary(true, sec(2000))
	if r.PrimaryState() != StateUnhealthy {
		t.Fatal("边界恢复同样受连续成功阈值约束")
	}
	r.RecordPrimary(true, sec(2001))
	if r.Pick() != 1 {
		t.Fatal("满足恢复阈值后应回到主节点")
	}
}

// 主备同时不可用时保持主节点归属，不在两个坏节点间漂移。
func TestBothDownPinsPrimary(t *testing.T) {
	r := newTestRouter(t)
	for i := 0; i < 3; i++ {
		r.RecordPrimary(false, sec(i))
		r.RecordBackup(false, sec(i))
	}
	if r.Pick() != 1 {
		t.Fatal("双节点不可用时应保持主节点归属等待恢复")
	}
}

// 探测历史环形缓冲：定长、时间顺序、超容量覆盖最旧记录。
func TestProbeHistoryRing(t *testing.T) {
	r := newTestRouter(t) // History=8
	for i := 1; i <= 10; i++ {
		r.RecordPrimary(i%2 == 0, sec(i))
	}
	h := r.History(1)
	if len(h) != 8 {
		t.Fatalf("历史应定长 8，得到 %d", len(h))
	}
	for i := 1; i < len(h); i++ {
		if !h[i].At.After(h[i-1].At) {
			t.Fatal("历史必须按时间顺序输出")
		}
	}
	if h[0].At != sec(3) {
		t.Fatalf("最旧记录应被覆盖，首条期望 t=3，得到 %v", h[0].At)
	}
	if r.History(99) != nil {
		t.Fatal("未知节点历史应为 nil")
	}
}

func TestStateString(t *testing.T) {
	if StateHealthy.String() != "healthy" || StateUnhealthy.String() != "unhealthy" {
		t.Fatalf("状态字符串异常: %q %q", StateHealthy, StateUnhealthy)
	}
}

func TestConfigValidation(t *testing.T) {
	if _, err := NewRouter(1, 1, DefaultConfig()); !errors.Is(err, ErrSameNode) {
		t.Fatalf("同节点应报 ErrSameNode，得到 %v", err)
	}
	bad := []Config{
		{FailThreshold: 0, SuccessThreshold: 2, History: 8},
		{FailThreshold: 3, SuccessThreshold: 0, History: 8},
		{FailThreshold: 3, SuccessThreshold: 2, History: 2},
	}
	for _, c := range bad {
		if _, err := NewRouter(1, 2, c); !errors.Is(err, ErrBadConfig) {
			t.Fatalf("非法配置应报 ErrBadConfig：%+v -> %v", c, err)
		}
	}
}

// 端到端：主节点抖动 3 秒，客户端全量改投备节点；恢复后回流率 >= 90%。
// 探测周期 1s：失败阈值 3 抑制瞬时误判，成功阈值 2 保证快速回流。
func TestThreeSecondJitterReflow(t *testing.T) {
	r, err := NewRouter(10, 20, Config{FailThreshold: 3, SuccessThreshold: 2, History: 8})
	if err != nil {
		t.Fatal(err)
	}

	// t=0..2 稳态：1000 个请求全部走主。
	for at := 0; at <= 2; at++ {
		r.RecordPrimary(true, sec(at))
		r.RecordBackup(true, sec(at))
	}
	for i := 0; i < 1000; i++ {
		if r.Pick() != 10 {
			t.Fatal("稳态亲和必须一致指向主节点")
		}
	}

	// t=3..5 主节点抖动 3 秒：连续 3 次失败后判不可用，请求全部改投备节点。
	jitterStart := 3
	for at := jitterStart; at <= jitterStart+2; at++ {
		r.RecordPrimary(false, sec(at))
	}
	if r.PrimaryState() != StateUnhealthy {
		t.Fatal("抖动达到阈值后应判不可用")
	}
	failoverPicks := 0
	for i := 0; i < 2000; i++ {
		if r.Pick() != 20 {
			t.Fatal("故障窗口内请求必须全部改投备节点")
		}
		failoverPicks++
	}
	if failoverPicks != 2000 {
		t.Fatalf("故障窗口改投数量异常: %d", failoverPicks)
	}

	// 抖动结束：连续 2 次成功探测即恢复，随后 2000 个请求统计回流率。
	r.RecordPrimary(true, sec(6))
	r.RecordPrimary(true, sec(7))
	if r.PrimaryState() != StateHealthy {
		t.Fatal("主节点恢复检测失败")
	}
	// 清空累计计数，单独度量恢复后窗口。
	resetCounters(r)
	for i := 0; i < 2000; i++ {
		r.Pick()
	}
	ratio := r.ReflowRatio()
	if ratio < wantReflow {
		t.Fatalf("回流率 %.2f 低于验收线 %.2f", ratio, wantReflow)
	}
	if r.PrimaryPicks() != 2000 {
		t.Fatalf("恢复后应 100%% 回流主节点，实际 %d", r.PrimaryPicks())
	}
}

// 对称双分片（A: 主1/备2，B: 主2/备1）验证整体负载偏差 < 20%。
// 两个分片各自经历相同的抖动与恢复，恢复后两边互为承接，负载回归均衡。
func TestSymmetricShardsLoadDeviation(t *testing.T) {
	cfg := DefaultConfig()
	shardA, _ := NewRouter(1, 2, cfg) // 分片 A：节点1 为主
	shardB, _ := NewRouter(2, 1, cfg) // 分片 B：节点2 为主

	mark := func(r *Router, primaryOK, backupOK bool, at int) {
		r.RecordPrimary(primaryOK, sec(at))
		r.RecordBackup(backupOK, sec(at))
	}

	// 稳态。
	for at := 0; at < 3; at++ {
		mark(shardA, true, true, at)
		mark(shardB, true, true, at)
	}
	// 节点1 抖动 3 秒：A 切到节点2，B 的主（节点2）不受影响。
	for at := 3; at <= 5; at++ {
		shardA.RecordPrimary(false, sec(at))
		shardB.RecordBackup(false, sec(at)) // 节点1 是 B 的备
	}
	if shardA.PrimaryState() != StateUnhealthy {
		t.Fatal("分片A 主节点应判不可用")
	}
	// 故障窗口各 2000 请求：全部压到节点2（3:1 倾斜的复现）。
	for i := 0; i < 2000; i++ {
		shardA.Pick()
		shardB.Pick()
	}
	skew := LoadDeviation(nodeLoad(1, shardA, shardB), nodeLoad(2, shardA, shardB))
	if skew <= wantDeviation {
		t.Fatalf("故障窗口应复现负载倾斜，偏差仅 %.2f", skew)
	}

	// 节点1 恢复。
	shardA.RecordPrimary(true, sec(6))
	shardA.RecordPrimary(true, sec(7))
	shardB.RecordBackup(true, sec(6))
	shardB.RecordBackup(true, sec(7))
	resetCounters(shardA)
	resetCounters(shardB)

	// 恢复后窗口各 5000 请求。
	for i := 0; i < 5000; i++ {
		shardA.Pick()
		shardB.Pick()
	}
	load1 := nodeLoad(1, shardA, shardB)
	load2 := nodeLoad(2, shardA, shardB)
	dev := LoadDeviation(load1, load2)
	if dev >= wantDeviation {
		t.Fatalf("恢复后负载偏差 %.2f 超过验收线 %.2f（节点1=%d 节点2=%d）",
			dev, wantDeviation, load1, load2)
	}
}

// 并发请求观测到的亲和结果一致：稳态/故障/恢复三个检查点，所有 goroutine 结论相同。
func TestConcurrentAffinityConsistency(t *testing.T) {
	r := newTestRouter(t)
	const goroutines, perG = 32, 2000

	runCheckpoint := func(want int) {
		t.Helper()
		var wg sync.WaitGroup
		var bad int64
		start := make(chan struct{})
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < perG; i++ {
					if r.Pick() != want {
						atomic.StoreInt64(&bad, 1)
					}
				}
			}()
		}
		close(start)
		wg.Wait()
		if atomic.LoadInt64(&bad) != 0 {
			t.Fatalf("检查点期望统一选路到节点 %d，但观测到不一致结果", want)
		}
	}

	runCheckpoint(1) // 稳态：全部主
	for i := 0; i < 3; i++ {
		r.RecordPrimary(false, sec(10+i))
	}
	runCheckpoint(2) // 故障：全部备
	r.RecordPrimary(true, sec(20))
	r.RecordPrimary(true, sec(21))
	runCheckpoint(1) // 恢复：全部主，无粘性滞留
}

// 并发录入探测与选路混合压力：仅验证不发生数据竞争（需 -race 运行）。
func TestConcurrentRecordAndPick(t *testing.T) {
	r := newTestRouter(t)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 8; g++ {
		wg.Add(2)
		go func(g int) {
			defer wg.Done()
			at := 0
			for {
				select {
				case <-stop:
					return
				default:
					at++
					r.RecordPrimary(at%4 != 0, sec(at))
				}
			}
		}(g)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if got := r.Pick(); got != 1 && got != 2 {
						t.Errorf("选路越界: %d", got)
						return
					}
				}
			}
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(stop)
	wg.Wait()
}

// 回退判定时延：单次 Pick（含读锁与 O(1) 状态判定）平均必须在 0.05ms 以内。
func TestPickDecisionLatency(t *testing.T) {
	r := newTestRouter(t)
	const n = 1_000_000
	// 预热。
	for i := 0; i < 10_000; i++ {
		r.Pick()
	}
	start := time.Now()
	for i := 0; i < n; i++ {
		r.Pick()
	}
	avg := time.Since(start).Nanoseconds() / n
	if avg > wantMaxPickNs {
		t.Fatalf("回退判定平均 %dns 超过预算 %dns", avg, wantMaxPickNs)
	}
	t.Logf("无竞争回退判定平均 %d ns/次（预算 %d ns）", avg, wantMaxPickNs)
}

// 竞争场景下的判定时延：8 goroutine 共享同一分片路由器。
func TestPickDecisionLatencyContended(t *testing.T) {
	r := newTestRouter(t)
	const goroutines, perG = 8, 100_000
	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < perG; i++ {
				r.Pick()
			}
		}()
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	avg := time.Since(begin).Nanoseconds() / (goroutines * perG)
	if avg > wantMaxPickNs {
		t.Fatalf("竞争下回退判定平均 %dns 超过预算 %dns", avg, wantMaxPickNs)
	}
	t.Logf("竞争回退判定平均 %d ns/次（预算 %d ns）", avg, wantMaxPickNs)
}

// 常驻内存：一万个分片路由器（两万节点状态机）的堆占用必须在 16MB 以内。
// 用单调不减的 TotalAlloc 差值计量，避免 GC 回收导致 HeapAlloc 差值下溢。
func TestResidentMemory(t *testing.T) {
	const shards = 10_000
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	routers := make([]*Router, shards)
	for i := range routers {
		var err error
		routers[i], err = NewRouter(i*2, i*2+1, DefaultConfig())
		if err != nil {
			t.Fatal(err)
		}
	}
	runtime.KeepAlive(routers)
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	used := after.TotalAlloc - before.TotalAlloc
	if used >= wantMemBytes {
		t.Fatalf("一万分片常驻 %d 字节超过预算 %d 字节（%.2f MB）",
			used, wantMemBytes, float64(used)/(1<<20))
	}
	t.Logf("一万分片分配 %.2f MB（预算 16 MB），单分片约 %d 字节；活跃堆 %.2f MB",
		float64(used)/(1<<20), used/shards, float64(after.HeapAlloc)/(1<<20))
}

// LoadDeviation 的边界口径。
func TestLoadDeviation(t *testing.T) {
	if LoadDeviation(0, 0) != 0 {
		t.Fatal("无流量偏差应为 0")
	}
	if d := LoadDeviation(3, 1); d < 0.49 || d > 0.51 {
		t.Fatalf("3:1 负载偏差应为 0.5，得到 %f", d)
	}
	if d := LoadDeviation(50, 50); d != 0 {
		t.Fatalf("完全均衡偏差应为 0，得到 %f", d)
	}
}

// --- 测试辅助 ---

func resetCounters(r *Router) {
	r.ResetCounters()
}

// nodeLoad 汇总某物理节点在多个分片路由器上承接的请求数。
func nodeLoad(node int, routers ...*Router) int64 {
	var total int64
	for _, r := range routers {
		switch node {
		case r.PrimaryID():
			total += r.PrimaryPicks()
		case r.BackupID():
			total += r.BackupPicks()
		}
	}
	return total
}

func BenchmarkRouterPick(b *testing.B) {
	r, _ := NewRouter(1, 2, DefaultConfig())
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = r.Pick()
	}
}

func BenchmarkRouterPickContended(b *testing.B) {
	r, _ := NewRouter(1, 2, DefaultConfig())
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = r.Pick()
		}
	})
}

func BenchmarkRecordProbe(b *testing.B) {
	r, _ := NewRouter(1, 2, DefaultConfig())
	now := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.RecordPrimary(i%4 != 0, now)
	}
}
