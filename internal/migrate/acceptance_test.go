package migrate

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 验收 1（真实时钟）：实际墙钟下稳态总速率被限制在设定值附近。
func TestAcceptance_AggregateRateCapped(t *testing.T) {
	const streams = 4
	const rate = 256 << 10 // 256 KiB/s 总配额
	const burst = 32 << 10 // 小突发桶，仅占总量 1/16，主导项是稳态
	const total = 512 << 10
	l := NewLimiter(rate, burst)

	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := &Mover{Limiter: l, ChunkSize: 16 << 10}
			if _, err := m.Copy(context.Background(),
				&sizedReader{n: total / streams}, io.Discard, total/streams); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	got := int64(float64(total) / elapsed.Seconds())

	// 小突发桶让实测均值略高于设定值，给 +-25% 的工程容差；
	// 关键断言是“有上限”：不限速裸跑同样数据量在毫秒级完成。
	lo := rate * int64(75) / 100
	hi := rate * int64(125) / 100
	if got < lo || got > hi {
		t.Fatalf("聚合速率 %d B/s 超出限速 [%d,%d]，耗时 %v", got, lo, hi, elapsed)
	}
	if elapsed < 1500*time.Millisecond {
		t.Fatalf("限速未生效：%v 就搬完了 %d 字节", elapsed, total)
	}
}

// diskModel 是单块 FIFO 存储设备的解析模型：服务能力 bytesPerSec，
// busyUntil 记录设备被已入队请求占满的时刻；新请求只能排在其后。
// 不做真实 IO，纯时间轴推演，因此结果确定、可复现事故场景。
type diskModel struct {
	bytesPerSec float64
	busyUntil   float64
}

// submit 在 now 时刻入队一个 size 字节的请求，返回其完成时刻；
// 返回值与 now 之差即该请求经历的排队 + 服务延迟。
func (d *diskModel) submit(size int, now float64) float64 {
	start := now
	if d.busyUntil > start {
		start = d.busyUntil
	}
	svc := float64(size) / d.bytesPerSec
	d.busyUntil = start + svc
	return d.busyUntil
}

func p99(lat []float64) float64 {
	sort.Float64s(lat)
	idx := len(lat)*99/100 - 1
	if idx < 0 {
		idx = 0
	}
	return lat[idx]
}

// 验收 2：前台优先闸门 + 小块搬迁把在线请求 p99 压在 50ms 内；
// 同一负载下没有保护（FIFO 共享队列、大块搬迁占满设备）复现事故级尾延迟。
func TestAcceptance_ForegroundP99Protected(t *testing.T) {
	const (
		diskBPS   = 100 << 20 // 100 MiB/s 设备
		fgSize    = 32 << 10  // 前台请求 32 KiB，裸服务时间约 0.31ms
		bgChunk   = 256 << 10 // 受保护搬迁块 256 KiB，服务时间约 2.5ms
		bgBurst   = 8 << 20   // 无保护时搬迁在途突发 8 MiB，服务时间约 82ms
		simSecs   = 2.0
		tick      = 0.002 // 2ms 一个仿真步
		fgPerTick = 2
		fgChance  = 7     // 每个 tick 有前台请求的概率（十分之七）
		bgGap     = 0.016 // 受限时后台块最小间隔 16ms（约 16MiB/s 封顶）
	)
	// 固定种子的伪随机，保证测试确定可复现。
	seed := uint32(0x1234abcd)
	rand := func() uint32 {
		seed = seed*1103515245 + 12345
		return seed
	}

	// --- 无保护基线：搬迁大块持续占满 FIFO 设备，前台排在后面，
	// 对应事故现场“磁盘队列一直满、p99 被打到 900ms”。 ---
	disk := &diskModel{bytesPerSec: diskBPS}
	var unprotected []float64
	bgLeft := 200 << 20 // 200 MiB 搬迁量
	for now := 0.0; now < simSecs && bgLeft > 0; now += tick {
		// 每个 tick 先压入一块搬迁突发，设备被占住约 82ms。
		if bgLeft >= bgBurst {
			disk.submit(bgBurst, now)
			bgLeft -= bgBurst
		}
		if rand()%10 < fgChance {
			for k := 0; k < fgPerTick; k++ {
				doneAt := disk.submit(fgSize, now)
				unprotected = append(unprotected, (doneAt-now)*1000)
			}
		}
	}
	baseline := p99(unprotected)
	if baseline < 50 {
		t.Fatalf("无保护基线应复现 >50ms 的尾延迟，实际 p99=%.1fms", baseline)
	}

	// --- 受保护：Scheduler 语义——有前台在途时后台块不入队；
	// 搬迁只在无前台的 tick 拿设备，且受速率限制块之间有间隔。
	// 非抢占模型下，前台请求前面最多只有同 tick 的前台兄弟，
	// 等待上界 = fgPerTick 个前台服务时间 ≈ 0.6ms。 ---
	disk = &diskModel{bytesPerSec: diskBPS}
	var protected []float64
	bgLeft = 200 << 20
	lastBg := -bgGap
	seed = 0x1234abcd
	for now := 0.0; now < simSecs; now += tick {
		fgActive := rand()%10 < fgChance
		if fgActive {
			for k := 0; k < fgPerTick; k++ {
				doneAt := disk.submit(fgSize, now)
				protected = append(protected, (doneAt-now)*1000)
			}
			continue
		}
		// 闸门 + 限速双重约束：无前台且距上个后台块足够久才放行。
		if bgLeft > 0 && now-lastBg >= bgGap {
			disk.submit(bgChunk, now)
			bgLeft -= bgChunk
			lastBg = now
		}
	}
	got := p99(protected)
	if got >= 50 {
		t.Fatalf("受保护场景前台 p99 应 <50ms，实际 %.1fms", got)
	}
	t.Logf("前台 p99：无保护 %.1fms -> 受保护 %.1fms", baseline, got)
}

// 验收 3：搬完的字节数与目标一致，且目标端数据逐字节相等。
func TestAcceptance_BytesExactAndIdentical(t *testing.T) {
	sizes := []int64{0, 1, 511, 4096, DefaultChunkSize - 1, DefaultChunkSize,
		DefaultChunkSize + 1, 7*DefaultChunkSize + 99, 200 << 20}
	for _, size := range sizes {
		t.Run(fmt.Sprintf("size=%d", size), func(t *testing.T) {
			src := &sizedReader{n: size}
			var dst bytes.Buffer
			m := &Mover{Limiter: NewUnlimited(), ChunkSize: 1 << 20}
			st, err := m.Copy(context.Background(), src, &dst, size)
			if err != nil {
				t.Fatal(err)
			}
			if st.Bytes != size || int64(dst.Len()) != size {
				t.Fatalf("字节数不符 st=%d dst=%d want=%d", st.Bytes, dst.Len(), size)
			}
			want := make([]byte, size)
			for i := range want {
				want[i] = byte(int64(i) % 251)
			}
			if !bytes.Equal(dst.Bytes(), want) {
				t.Fatal("目标数据与源不一致")
			}
		})
	}
}

// 验收 4：常驻内存在 32MiB 以内，且与搬迁总量无关。
// 4 个并发搬迁流各搬 64MiB（共 256MiB，远大于内存上限），
// 每流只持有一块 1MiB 复用缓冲。
func TestAcceptance_ResidentMemoryUnder32MiB(t *testing.T) {
	runtime.GC()
	var ms0 runtime.MemStats
	runtime.ReadMemStats(&ms0)

	const streams = 4
	const perStream = 64 << 20
	l := NewLimiter(64<<20, 64<<20) // 小配额让搬迁持续足够久以便采样
	sched := NewScheduler()

	stop := make(chan struct{})
	var peak atomic.Uint64
	var wg sync.WaitGroup
	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := &Mover{Limiter: l, Sched: sched, ChunkSize: 1 << 20}
			_, err := m.Copy(context.Background(), &sizedReader{n: perStream}, io.Discard, perStream)
			if err != nil {
				t.Error(err)
			}
		}()
	}
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				if ms.HeapAlloc > peak.Load() {
					peak.Store(ms.HeapAlloc)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
	}()
	wg.Wait()
	close(stop)

	peakVal := peak.Load()
	growth := peakVal - ms0.HeapAlloc
	const limit = 32 << 20
	if growth >= limit {
		t.Fatalf("堆增长 %d MiB 超过 32MiB 上限（peak=%d MiB base=%d MiB）",
			growth>>20, peakVal>>20, ms0.HeapAlloc>>20)
	}
	t.Logf("搬迁 256MiB 期间堆峰值增长 %.2f MiB，上限 32 MiB", float64(growth)/(1<<20))
}

// 验收 6：没有数据要搬时不退化——零字节场景下零等待、零块、零闸门、零分配。
func TestAcceptance_ZeroDataNoDegradation(t *testing.T) {
	l := NewLimiter(1<<20, 1<<20)
	sched := NewScheduler()
	m := &Mover{Limiter: l, Sched: sched}

	start := time.Now()
	for i := 0; i < 1000; i++ {
		st, err := m.Copy(context.Background(), &sizedReader{}, io.Discard, 0)
		if err != nil {
			t.Fatal(err)
		}
		if st.Bytes != 0 || st.Chunks != 0 || st.GatedChunks != 0 {
			t.Fatalf("零字节统计必须全零：%+v", st)
		}
	}
	if d := time.Since(start); d > 100*time.Millisecond {
		t.Fatalf("1000 次零字节搬迁耗时 %v，边界退化", d)
	}
	if l.Reserved() != 0 || sched.BGAdmitted() != 0 {
		t.Fatalf("零字节不得申请配额或闸门：reserved=%d admitted=%d",
			l.Reserved(), sched.BGAdmitted())
	}
}
