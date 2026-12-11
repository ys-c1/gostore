package pipe

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---- 测试用下游与辅助 ----

// sizeRecorder 记录观测到的批大小、条数与 ID 对账，并可模拟下游超时容量。
type sizeRecorder struct {
	mu       sync.Mutex
	sizes    []int
	ids      map[uint64]int
	items    atomic.Int64
	timeouts atomic.Int64
	budget   int // >0 时：单批条数超过 budget 即返回 ErrDownstreamTimeout
}

func newSizeRecorder(budget int, withIDs bool) *sizeRecorder {
	r := &sizeRecorder{budget: budget}
	if withIDs {
		r.ids = make(map[uint64]int)
	}
	return r
}

func (r *sizeRecorder) Process(_ context.Context, batch []Item) error {
	n := len(batch)
	r.items.Add(int64(n))
	r.mu.Lock()
	r.sizes = append(r.sizes, n)
	if r.ids != nil {
		for _, it := range batch {
			r.ids[it.ID]++
		}
	}
	r.mu.Unlock()
	if r.budget > 0 && n > r.budget {
		r.timeouts.Add(1)
		return ErrDownstreamTimeout
	}
	return nil
}

func (r *sizeRecorder) Sizes() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int(nil), r.sizes...)
}

func (r *sizeRecorder) IDCount(id uint64) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ids[id]
}

func (r *sizeRecorder) BatchCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.sizes)
}

// countDownstream 只做原子计数，用于吞吐测量（热路径无锁）。
type countDownstream struct {
	items   atomic.Int64
	batches atomic.Int64
}

func (d *countDownstream) Process(_ context.Context, batch []Item) error {
	d.batches.Add(1)
	d.items.Add(int64(len(batch)))
	return nil
}

// blockDownstream 在进入后阻塞，直到 release 关闭或 ctx 取消，
// 用于制造“下游正在处理、队列已满”的背压场景。
type blockDownstream struct {
	entered     chan struct{}
	enteredOnce sync.Once
	release     chan struct{}
}

func newBlockDownstream() *blockDownstream {
	return &blockDownstream{entered: make(chan struct{}), release: make(chan struct{})}
}

func (d *blockDownstream) Process(ctx context.Context, _ []Item) error {
	d.enteredOnce.Do(func() { close(d.entered) })
	select {
	case <-d.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("等待条件超时（%s）", msg)
}

func mustNewPipeline(t *testing.T, cfg Config, d Downstream[Item]) *Pipeline[Item] {
	t.Helper()
	p, err := NewPipeline(cfg, d)
	if err != nil {
		t.Fatalf("NewPipeline: %v", err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func submitConcurrent(t *testing.T, p *Pipeline[Item], producers, perProducer int, idBase uint64) {
	t.Helper()
	var wg sync.WaitGroup
	for g := 0; g < producers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perProducer; i++ {
				id := idBase + uint64(g*perProducer+i)
				if err := p.Submit(context.Background(), Item{ID: id}); err != nil {
					t.Errorf("Submit id=%d: %v", id, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

// ---- 纯函数规则（与事故口径对齐）----

func TestBatch_IncidentShapes(t *testing.T) {
	cases := []struct {
		pending, max, want int
	}{
		{8000, 256, 256},   // 事故积压 + 默认上限：必须封顶
		{8000, 1000, 1000}, // 上限 1000：8000 = 8 整批
		{8000, 8000, 8000}, // 恰好等于上限：整批可取
		{7999, 8000, 7999}, // 积压小于上限：全取，不凑批不丢弃
		{1, 256, 1},        // 单条边界
		{10, 100, 10},
		{500, 100, 100},
		{0, 100, 0},
		{-1, 100, 0},
		{10, 0, 0},
		{10, -3, 0},
	}
	for _, c := range cases {
		if got := Batch(c.pending, c.max); got != c.want {
			t.Errorf("Batch(%d,%d)=%d want %d", c.pending, c.max, got, c.want)
		}
	}
}

func TestBackpressure_Boundary(t *testing.T) {
	if !Backpressure(100, 100) {
		t.Fatal("达上限应背压（>=）")
	}
	if Backpressure(99, 100) {
		t.Fatal("差一条未达上限不应背压")
	}
	if Backpressure(1, 0) {
		t.Fatal("limit<=0 不应背压")
	}
}

// ---- Pipeline 成批行为 ----

func TestPipeline_NeverExceedsMaxAndAccountsAll(t *testing.T) {
	rec := newSizeRecorder(0, false)
	p := mustNewPipeline(t, Config{MaxBatch: 8, QueueCap: 64, Linger: time.Hour}, rec)

	for i := 0; i < 30; i++ {
		if err := p.Submit(context.Background(), Item{ID: uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	sizes := rec.Sizes()
	want := []int{8, 8, 8, 6}
	if len(sizes) != len(want) {
		t.Fatalf("批次数=%d sizes=%v want %v", len(sizes), sizes, want)
	}
	for i, s := range sizes {
		if s > 8 {
			t.Fatalf("批大小 %d 超过硬上限 8（sizes=%v）", s, sizes)
		}
		if s != want[i] {
			t.Fatalf("第 %d 批大小=%d want %d（sizes=%v）", i, s, want[i], sizes)
		}
	}
	if rec.items.Load() != 30 {
		t.Fatalf("下游实收 %d 条，want 30", rec.items.Load())
	}
	st := p.Stats()
	if st.Items != 30 || st.Batches != 4 {
		t.Fatalf("stats=%+v", st)
	}
}

func TestPipeline_FlushDeliversPartialImmediately(t *testing.T) {
	rec := newSizeRecorder(0, false)
	p := mustNewPipeline(t, Config{MaxBatch: 100, QueueCap: 64, Linger: time.Hour}, rec)

	for i := 0; i < 7; i++ {
		if err := p.Submit(context.Background(), Item{ID: uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	p.Flush()
	waitForCondition(t, 2*time.Second, func() bool { return rec.items.Load() == 7 }, "Flush 后尾批送达")

	if sizes := rec.Sizes(); len(sizes) != 1 || sizes[0] != 7 {
		t.Fatalf("Flush 应立即发出唯一一批 7 条，got %v", sizes)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPipeline_LingerFlushesSubCapTail(t *testing.T) {
	rec := newSizeRecorder(0, false)
	const cap, pending = 100, 55 // 积压小于批上限：尾批必须由 Linger 自动冲刷
	p := mustNewPipeline(t, Config{MaxBatch: cap, QueueCap: 64, Linger: 5 * time.Millisecond}, rec)

	start := time.Now()
	for i := 0; i < pending; i++ {
		if err := p.Submit(context.Background(), Item{ID: uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	waitForCondition(t, 2*time.Second, func() bool { return rec.items.Load() == pending }, "Linger 尾批自动送达")
	elapsed := time.Since(start)
	if elapsed > 500*time.Millisecond {
		t.Fatalf("尾批送达耗时 %v 过长，边界可能退化", elapsed)
	}
	sizes := rec.Sizes()
	for _, s := range sizes {
		if s > cap {
			t.Fatalf("出现超上限批 %d: %v", s, sizes)
		}
	}
	if rec.items.Load() != pending {
		t.Fatalf("丢失/多出条目: %d", rec.items.Load())
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPipeline_ConcurrentSubmitNoLossNoDup(t *testing.T) {
	rec := newSizeRecorder(0, true)
	p := mustNewPipeline(t, Config{MaxBatch: 256, QueueCap: 4096, Linger: 2 * time.Millisecond}, rec)

	const producers, perProducer = 16, 5000
	submitConcurrent(t, p, producers, perProducer, 0)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}

	const total = producers * perProducer
	if rec.items.Load() != total {
		t.Fatalf("实收 %d want %d", rec.items.Load(), total)
	}
	if len(rec.ids) != total {
		t.Fatalf("唯一 ID 数=%d want %d", len(rec.ids), total)
	}
	for id := uint64(0); id < total; id++ {
		if c := rec.IDCount(id); c != 1 {
			t.Fatalf("ID %d 出现 %d 次（应恰好 1 次）", id, c)
		}
	}
	for _, s := range rec.Sizes() {
		if s > 256 {
			t.Fatalf("并发下出现超上限批大小 %d", s)
		}
	}
}

func TestPipeline_CloseRejectsSubmit(t *testing.T) {
	rec := newSizeRecorder(0, false)
	p, err := NewPipeline[Item](Config{MaxBatch: 16}, rec)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if err := p.Submit(context.Background(), Item{ID: 1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Close 后 Submit 应返回 ErrClosed，got %v", err)
	}
	// 重复 Close 幂等。
	if err := p.Close(); err != nil {
		t.Fatalf("重复 Close: %v", err)
	}
}

func TestPipeline_SubmitBackpressureAndCancel(t *testing.T) {
	down := newBlockDownstream()
	p, err := NewPipeline[Item](Config{
		MaxBatch:     16,
		QueueCap:     1,
		Linger:       time.Hour,
		BatchTimeout: time.Hour, // 下游自行感知 ctx；这里不让批超时干扰
	}, down)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	ctx := context.Background()
	if err := p.Submit(ctx, Item{ID: 1}); err != nil {
		t.Fatal(err)
	}
	// 只有一条且 Linger=1h：显式 Flush 让首批立即下发，下游进入阻塞处理，
	// 从而使后续队列填满、形成真实背压。
	p.Flush()
	select {
	case <-down.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("下游未进入处理")
	}

	if err := p.Submit(ctx, Item{ID: 2}); err != nil {
		t.Fatal(err) // 队列容量 1，这条进入缓冲
	}
	waitForCondition(t, time.Second, func() bool { return p.Stats().Queued == 1 }, "有界队列应被填满")

	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	err = p.Submit(cctx, Item{ID: 3})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("队列满且 ctx 取消时应返回 context.Canceled，got %v", err)
	}

	close(down.release)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Items != 2 {
		t.Fatalf("背压释放后应处理 2 条，stats=%+v", st)
	}
}

func TestPipeline_DownstreamTimeoutCounted(t *testing.T) {
	down := DownstreamFunc[Item](func(ctx context.Context, _ []Item) error {
		<-ctx.Done()
		return ctx.Err() // DeadlineExceeded
	})
	p, err := NewPipeline[Item](Config{
		MaxBatch:     16,
		QueueCap:     64,
		Linger:       5 * time.Millisecond,
		BatchTimeout: 5 * time.Millisecond,
	}, down)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	if err := p.Submit(context.Background(), Item{ID: 1}); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 2*time.Second, func() bool { return p.Stats().Timeouts == 1 }, "应观测到 1 次下游超时")
	st := p.Stats()
	if st.Errors != 1 {
		t.Fatalf("Errors=%d want 1", st.Errors)
	}
	if !IsTimeout(context.DeadlineExceeded) || !IsTimeout(ErrDownstreamTimeout) {
		t.Fatal("IsTimeout 识别失败")
	}
	if IsTimeout(nil) {
		t.Fatal("nil 不应判定为超时")
	}
}

func TestNewPipeline_InvalidConfig(t *testing.T) {
	if _, err := NewPipeline[Item](Config{MaxBatch: -1}, newSizeRecorder(0, false)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("负 MaxBatch 应 ErrInvalidConfig, got %v", err)
	}
	if _, err := NewPipeline[Item](Config{}, nil); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("nil downstream 应 ErrInvalidConfig, got %v", err)
	}
}
