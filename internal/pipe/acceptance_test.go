package pipe

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"
	"unsafe"
)

// 本文件把题面验收口径固化为可重复执行的 Go 测试：
//  1. 批大小受上限约束（8000 积压在多个上限下都被切分，且不超上限）；
//  2. 下游超时为 0（固定管道 20 万条、下游容量模型下零超时；
//     同时复现旧形态 300 轮 × 8000 一次全取 = 300 次超时）；
//  3. 吞吐不低于 5 万条/秒；
//  4. 常驻内存有确定上界（真实进程 RSS 硬门由 cmd/pipeverify 实测）；
//  5. 并发提交观测到的批大小一致（5 轮、每轮 16 生产者，批批等于上限且序列可复现）；
//  6. 积压小于批上限的边界不退化（255/256、单条、Linger 自动尾批、8000÷256 余数）。

const acceptanceThroughputGate = 50_000.0 // 条/秒
const acceptanceMemoryGateMiB = 32

// TestAcceptance_Gate1_BatchSizeCapped 验证 8000 积压下批大小永远受上限约束，
// 且切分结果是确定的“若干整批 + 一个尾批”。
func TestAcceptance_Gate1_BatchSizeCapped(t *testing.T) {
	for _, max := range []int{64, 256, 1000} {
		max := max
		t.Run("max="+itoa(max), func(t *testing.T) {
			rec := newSizeRecorder(0, false)
			p := mustNewPipeline(t, Config{MaxBatch: max, QueueCap: 4096, Linger: time.Hour}, rec)

			// 8 个并发生产者各提交 1000 条，合计恰好 8000（事故积压量）。
			submitConcurrent(t, p, 8, 1000, 0)
			if err := p.Close(); err != nil {
				t.Fatal(err)
			}

			sizes := rec.Sizes()
			want := canonicalSizes(8000, max)
			if !reflect.DeepEqual(sizes, want) {
				t.Fatalf("8000/max=%d 批大小序列=%v want %v", max, sizes, want)
			}
			for _, s := range sizes {
				if s > max {
					t.Fatalf("批大小 %d 突破上限 %d", s, max)
				}
			}
			if rec.items.Load() != 8000 {
				t.Fatalf("下游实收 %d，want 8000", rec.items.Load())
			}
		})
	}
}

// TestAcceptance_Gate2_ZeroDownstreamTimeouts 验证修复后零超时，
// 并精确复现事故基线：300 轮、每轮 8000 条一次全取 → 300 次超时。
func TestAcceptance_Gate2_ZeroDownstreamTimeouts(t *testing.T) {
	const incidentBacklog, incidentEpisodes, downstreamBudget = 8000, 300, 1024

	// —— 事故基线复现：旧形态“一次全取”，直接把 8000 条作为单批交给下游 ——
	baseline := newSizeRecorder(downstreamBudget, false)
	bigBatch := make([]Item, incidentBacklog)
	for i := range bigBatch {
		bigBatch[i] = Item{ID: uint64(i)}
	}
	for e := 0; e < incidentEpisodes; e++ {
		if err := baseline.Process(context.Background(), bigBatch); !IsTimeout(err) {
			t.Fatalf("基线第 %d 轮应超时，got %v", e, err)
		}
	}
	if got := baseline.timeouts.Load(); got != incidentEpisodes {
		t.Fatalf("事故基线应复现 %d 次超时，got %d", incidentEpisodes, got)
	}

	// —— 修复后：同样 20 万条（> 300×8000 中的量级）经有上限管道 ——
	rec := newSizeRecorder(downstreamBudget, false)
	p := mustNewPipeline(t, Config{
		MaxBatch:     DefaultMaxBatch, // 256 ≪ 下游超时容量 1024
		QueueCap:     DefaultQueueCap,
		Linger:       DefaultLinger,
		BatchTimeout: DefaultBatchTimeout,
	}, rec)
	submitConcurrent(t, p, 16, 12500, 0) // 16×12500 = 200000
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	if got := rec.timeouts.Load(); got != 0 {
		t.Fatalf("修复后下游超时 %d 次，要求 0", got)
	}
	if st := p.Stats(); st.Timeouts != 0 || st.Errors != 0 {
		t.Fatalf("管道计数超时=%d 错误=%d，要求全 0（stats=%+v）", st.Timeouts, st.Errors, st)
	}
	for _, s := range rec.Sizes() {
		if s > DefaultMaxBatch {
			t.Fatalf("出现超上限批 %d", s)
		}
	}
	if rec.items.Load() != 200000 {
		t.Fatalf("实收 %d want 200000", rec.items.Load())
	}
}

// TestAcceptance_Gate3_ThroughputAtLeast50k 端到端测量并发提交下的吞吐。
func TestAcceptance_Gate3_ThroughputAtLeast50k(t *testing.T) {
	const n, producers = 200_000, 8
	down := &countDownstream{}
	p := mustNewPipeline(t, Config{
		MaxBatch: DefaultMaxBatch, QueueCap: DefaultQueueCap, Linger: DefaultLinger,
	}, down)

	var wg sync.WaitGroup
	start := time.Now()
	for g := 0; g < producers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < n/producers; i++ {
				id := uint64(g*(n/producers) + i)
				if err := p.Submit(context.Background(), Item{ID: id}); err != nil {
					t.Errorf("Submit: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	rate := float64(n) / elapsed.Seconds()
	t.Logf("吞吐 %.0f 条/秒（%d 条 / %s，下游批次 %d）", rate, n, elapsed, down.batches.Load())
	if rate < acceptanceThroughputGate {
		t.Fatalf("吞吐 %.0f 条/秒低于门槛 %.0f", rate, acceptanceThroughputGate)
	}
}

// TestAcceptance_Gate4_MemoryBoundByConstruction 验证管道内存上界由配置确定且
// 远低于 32MiB；真实进程常驻 RSS 的硬门在 cmd/pipeverify 中用 /proc 实测。
func TestAcceptance_Gate4_MemoryBoundByConstruction(t *testing.T) {
	cfg, err := Config{MaxBatch: DefaultMaxBatch, QueueCap: DefaultQueueCap}.withDefaults()
	if err != nil {
		t.Fatal(err)
	}
	p := mustNewPipeline(t, cfg, newSizeRecorder(0, false))
	if cap(p.queue) != cfg.QueueCap {
		t.Fatalf("队列容量=%d want %d（必须有界）", cap(p.queue), cfg.QueueCap)
	}

	itemHeader := int64(unsafe.Sizeof(Item{}))
	const conservativePayload = 256 // 即便每条负载按 256B 保守计
	perItem := itemHeader + conservativePayload
	// 队列满 + 一个复用批的确定性缓冲上界。
	boundBytes := int64(cfg.QueueCap+cfg.MaxBatch) * perItem
	gateBytes := int64(acceptanceMemoryGateMiB) << 20
	t.Logf("管道确定性缓冲上界 ≈ %.2f MiB（按每条 %dB 保守计），门槛 %d MiB",
		float64(boundBytes)/(1<<20), perItem, acceptanceMemoryGateMiB)
	if boundBytes >= gateBytes {
		t.Fatalf("管道缓冲上界 %d B 超过 %d MiB", boundBytes, acceptanceMemoryGateMiB)
	}
}

// TestAcceptance_Gate5_ConcurrentBatchSizesConsistent 验证并发提交下
// 观测到的批大小一致：每一轮所有批次都恰好等于上限，且 5 轮序列完全可复现。
func TestAcceptance_Gate5_ConcurrentBatchSizesConsistent(t *testing.T) {
	const rounds, producers, perProducer, maxBatch = 5, 16, 1024, DefaultMaxBatch
	const perRound = producers * perProducer // 16384 = 64 × 256，整除

	var canonical []int
	for r := 0; r < rounds; r++ {
		rec := newSizeRecorder(0, false)
		p := mustNewPipeline(t, Config{MaxBatch: maxBatch, QueueCap: 4096, Linger: time.Hour}, rec)
		submitConcurrent(t, p, producers, perProducer, uint64(r*perRound))
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		sizes := rec.Sizes()
		if len(sizes) != perRound/maxBatch {
			t.Fatalf("第 %d 轮批次数=%d want %d；sizes=%v", r, len(sizes), perRound/maxBatch, sizes)
		}
		for i, s := range sizes {
			if s != maxBatch {
				t.Fatalf("第 %d 轮第 %d 批大小=%d：并发饱和下批大小应一致为 %d（sizes=%v）", r, i, s, maxBatch, sizes)
			}
		}
		if r == 0 {
			canonical = sizes
			continue
		}
		if !reflect.DeepEqual(sizes, canonical) {
			t.Fatalf("第 %d 轮批大小序列与首轮不一致：%v vs %v", r, sizes, canonical)
		}
	}
}

// TestAcceptance_Gate6_SubCapBoundaryNoDegrade 覆盖“积压小于批上限”的边界：
// 255/256 尾批精确成批、单条即时送达、Linger 自动冲刷、8000 不整除时余数尾批不丢。
func TestAcceptance_Gate6_SubCapBoundaryNoDegrade(t *testing.T) {
	// (a) 255 < 256：全部入队后 Flush，下游只观测到唯一一批 255。
	rec := newSizeRecorder(0, false)
	p := mustNewPipeline(t, Config{MaxBatch: 256, QueueCap: 4096, Linger: time.Hour}, rec)
	for i := 0; i < 255; i++ {
		if err := p.Submit(context.Background(), Item{ID: uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	p.Flush()
	waitForCondition(t, 2*time.Second, func() bool { return rec.items.Load() == 255 }, "255 尾批送达")
	if sizes := rec.Sizes(); !reflect.DeepEqual(sizes, []int{255}) {
		t.Fatalf("255 条应精确组成唯一一批 [255]，got %v", sizes)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	// (b) 单条边界：观测到 [1]，不等待凑批。
	rec1 := newSizeRecorder(0, false)
	p1 := mustNewPipeline(t, Config{MaxBatch: 256, QueueCap: 64, Linger: time.Hour}, rec1)
	if err := p1.Submit(context.Background(), Item{ID: 1}); err != nil {
		t.Fatal(err)
	}
	p1.Flush()
	waitForCondition(t, 2*time.Second, func() bool { return rec1.items.Load() == 1 }, "单条送达")
	if sizes := rec1.Sizes(); !reflect.DeepEqual(sizes, []int{1}) {
		t.Fatalf("单条应成为 [1] 批，got %v", sizes)
	}
	if err := p1.Close(); err != nil {
		t.Fatal(err)
	}

	// (c) 不调用 Flush：默认 Linger 必须自动把 255 条尾批冲刷出去，且很快。
	recL := newSizeRecorder(0, false)
	pL := mustNewPipeline(t, Config{MaxBatch: 256, QueueCap: 4096, Linger: 2 * time.Millisecond}, recL)
	start := time.Now()
	for i := 0; i < 255; i++ {
		if err := pL.Submit(context.Background(), Item{ID: uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	waitForCondition(t, 3*time.Second, func() bool { return recL.items.Load() == 255 }, "Linger 自动尾批")
	if d := time.Since(start); d > time.Second {
		t.Fatalf("子上限尾批自动送达耗时 %v，边界退化", d)
	}
	for _, s := range recL.Sizes() {
		if s > 256 {
			t.Fatalf("尾批场景出现超上限批 %d", s)
		}
	}
	if err := pL.Close(); err != nil {
		t.Fatal(err)
	}

	// (d) 事故量 8000、上限 256（不整除）：确定序列 = 31 个 256 + 1 个 64，
	// 余数 64 必须作为尾批送达，不丢弃、不合并成超批。
	recR := newSizeRecorder(0, false)
	pR := mustNewPipeline(t, Config{MaxBatch: 256, QueueCap: 4096, Linger: time.Hour}, recR)
	submitConcurrent(t, pR, 8, 1000, 0)
	if err := pR.Close(); err != nil {
		t.Fatal(err)
	}
	want := make([]int, 0, 32)
	for i := 0; i < 31; i++ {
		want = append(want, 256)
	}
	want = append(want, 64)
	if sizes := recR.Sizes(); !reflect.DeepEqual(sizes, want) {
		t.Fatalf("8000/256 余数边界序列=%v want %v", sizes, want)
	}
}

// canonicalSizes 给出 pending 条在 max 上限下的确定批大小序列：
// q 个整批 max + 可选尾批 r。
func canonicalSizes(pending, max int) []int {
	q, r := pending/max, pending%max
	out := make([]int, 0, q+1)
	for i := 0; i < q; i++ {
		out = append(out, max)
	}
	if r > 0 {
		out = append(out, r)
	}
	return out
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// BenchmarkPipelineSubmit 测量 Submit+成批+下游（空处理）的端到端吞吐。
func BenchmarkPipelineSubmit(b *testing.B) {
	p, err := NewPipeline[Item](
		Config{MaxBatch: DefaultMaxBatch, QueueCap: DefaultQueueCap, Linger: time.Hour},
		DownstreamFunc[Item](func(context.Context, []Item) error { return nil }),
	)
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Submit(context.Background(), Item{ID: uint64(i)}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if err := p.Close(); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkBatchRules 测量纯批大小判定的开销。
func BenchmarkBatchRules(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = Batch(i%8000+1, DefaultMaxBatch)
	}
}
