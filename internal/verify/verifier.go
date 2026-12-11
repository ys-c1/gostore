package verify

import (
	"sync"
	"sync/atomic"
)

// Reporter 接收每一个被检出的损坏块。实现方需要自身并发安全；
// 若回调本身不是并发安全的，可把它包成 ReporterFunc 交给 Verifier，
// Verifier 会用内部锁把上报串行化。
type Reporter interface {
	ReportCorruption(Corruption)
}

// ReporterFunc 把普通函数适配成 Reporter。
type ReporterFunc func(Corruption)

// ReportCorruption 实现 Reporter。
func (f ReporterFunc) ReportCorruption(c Corruption) { f(c) }

// SliceReporter 是并发安全的损坏事件收集器，供测试与验收程序核对上报口径。
type SliceReporter struct {
	mu sync.Mutex
	cs []Corruption
}

// NewSliceReporter 创建空收集器。
func NewSliceReporter() *SliceReporter { return &SliceReporter{} }

// ReportCorruption 追加一条事件。
func (s *SliceReporter) ReportCorruption(c Corruption) {
	s.mu.Lock()
	s.cs = append(s.cs, c)
	s.mu.Unlock()
}

// Snapshot 返回事件的有序副本。
func (s *SliceReporter) Snapshot() []Corruption {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Corruption, len(s.cs))
	copy(out, s.cs)
	return out
}

// Len 返回已收集事件数。
func (s *SliceReporter) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.cs)
}

// Stats 是一次校验器的计数快照，所有恒等式由原子计数维护。
type Stats struct {
	Blocks  int64 // 校验过的块总数
	Healthy int64 // 校验通过的块数
	Corrupt int64 // 检出的损坏块数（按块计，不按上报次数）
	Reports int64 // 实际上报事件数
}

// Verifier 是并发安全的批量校验器：
//   - 校验内核 VerifyBlocks 是纯函数，多个 goroutine 可直接并发调用；
//   - 计数使用原子操作，Stats 随时可取一致快照；
//   - 上报回调在内部锁内串行执行，任意并发下每个损坏恰好上报一次。
type Verifier struct {
	reporter Reporter

	reportMu sync.Mutex

	blocks  atomic.Int64
	healthy atomic.Int64
	corrupt atomic.Int64
	reports atomic.Int64
}

// NewVerifier 创建校验器；reporter 可为 nil（只计数不上报）。
func NewVerifier(reporter Reporter) *Verifier {
	return &Verifier{reporter: reporter}
}

// Verify 校验整批块，更新计数并把每个损坏上报一次，返回按输入顺序的损坏列表。
func (v *Verifier) Verify(bs []DataBlock) []Corruption {
	cs := VerifyBlocks(bs)
	n := int64(len(bs))
	k := int64(len(cs))
	v.blocks.Add(n)
	v.corrupt.Add(k)
	v.healthy.Add(n - k)
	v.reports.Add(k)

	if v.reporter != nil && k > 0 {
		// 串行化回调：即便传入的是不加锁的 ReporterFunc，也不会有并发写竞争。
		v.reportMu.Lock()
		for _, c := range cs {
			v.reporter.ReportCorruption(c)
		}
		v.reportMu.Unlock()
	}
	return cs
}

// Stats 返回当前计数快照。
func (v *Verifier) Stats() Stats {
	return Stats{
		Blocks:  v.blocks.Load(),
		Healthy: v.healthy.Load(),
		Corrupt: v.corrupt.Load(),
		Reports: v.reports.Load(),
	}
}

// Reset 把计数清零（不影响 reporter 自身的内容）。
func (v *Verifier) Reset() {
	v.blocks.Store(0)
	v.healthy.Store(0)
	v.corrupt.Store(0)
	v.reports.Store(0)
}
