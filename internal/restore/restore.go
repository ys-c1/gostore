// Package restore 做恢复点选择与校验。
//
// 事故背景：恢复时选中了 6 小时前的那个恢复点，而且那份数据本身不完整，
// 恢复后有 300 个键读不到。两个根因：
//   - 选点只比较序号/时间，没有检查“这份数据到底能不能读全”；
//   - “完整”只信一个 Intact 标记，没有拿清单（manifest）逐键核对。
//
// 本模块的约定：
//   - 可用（Usable）= 封存完整（Intact）且清单里每个键都能从实际数据中读出、
//     内容校验和与封存时一致。缺一个键或坏一个值，这个点就不可用；
//   - Pick / Select / Recover / Stream 用同一个判据从新到旧选点，选中的点
//     就是实际恢复的点，不存在“选点说可用、恢复时才发现读不出”的错位；
//   - 成功恢复时读不到的键恒为 0；回放中若发现键缺失或校验和不符，
//     立即返回 ErrIncompletePoint 并丢弃整份结果，绝不静默跳过坏键；
//   - 没有可用点时（包括只剩唯一一份且它不可用）明确返回 ErrNoUsablePoint，
//     不退化成从不可用点恢复；
//   - 选点不复制数据，也不分配与数据量相关的缓冲；
//   - Catalog 在发布快照时把可用性判定一次并冻结，之后选点是 O(点数) 的
//     标志位扫描；并发恢复在同一快照上选出的点完全一致，读取路径不加锁。
package restore

import (
	"errors"
	"hash/fnv"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// 错误。
var (
	// ErrNoUsablePoint 表示没有任何同时满足封存完整与键全可读的恢复点。
	ErrNoUsablePoint = errors.New("restore: 没有可用的恢复点")
	// ErrIncompletePoint 表示回放时出现了缺键或校验和不符，本次恢复结果
	// 整体作废，调用方必须丢弃，不能保留部分数据。
	ErrIncompletePoint = errors.New("restore: 恢复点存在不可读的键")
)

// KeyRef 是清单中的一条：键名、长度与封存时算出的内容校验和（FNV-1a 64）。
type KeyRef struct {
	Key  string
	Size int
	Sum  uint64
}

// Point 是一个恢复点。
//
// Seq 单调递增，越大越新；At 是落盘时刻，仅用于展示，并在 Seq 相同时决定先后。
// Manifest 是封存时登记的键清单，Data 是实际可读的数据。
// 清单里有、Data 里没有的键，就是事故中“读不到”的键——这种点不可用。
//
// Manifest 为空表示旧格式点：没有清单可核对，退化为只看 Intact（保持兼容）。
// Point 发布到 Catalog 后应视为不可变，读者不持有任何写锁。
type Point struct {
	Seq      int
	At       time.Time
	Bytes    int64
	Intact   bool
	Manifest []KeyRef
	Data     map[string][]byte
}

// Checksum 返回内容校验和（FNV-1a 64）。
func Checksum(v []byte) uint64 {
	h := fnv.New64a()
	_, _ = h.Write(v)
	return h.Sum64()
}

// Seal 用给定数据封存一个恢复点：按确定的键序登记清单并计算逐键校验和。
// 返回的点 Intact 为 true；调用方已有外部校验结论时可自行调整。
func Seal(seq int, at time.Time, data map[string][]byte) Point {
	keys := make([]string, 0, len(data))
	var total int64
	for k, v := range data {
		keys = append(keys, k)
		total += int64(len(v))
	}
	sort.Strings(keys) // 清单顺序确定，回放摘要才可复现
	m := make([]KeyRef, 0, len(keys))
	for _, k := range keys {
		m = append(m, KeyRef{Key: k, Size: len(data[k]), Sum: Checksum(data[k])})
	}
	return Point{Seq: seq, At: at, Bytes: total, Intact: true, Manifest: m, Data: data}
}

// MissingKeys 返回清单中在实际数据里找不到的键，顺序与清单一致。
func MissingKeys(p Point) []string {
	var bad []string
	for _, ref := range p.Manifest {
		if _, ok := p.Data[ref.Key]; !ok {
			bad = append(bad, ref.Key)
		}
	}
	return bad
}

// missing 判断清单里是否有索引中不存在的键，找到第一个即返回。
// 事故现场（300 个键读不到）会在这里以 O(1)~O(清单) 的代价被抓出来。
func missing(p Point) bool {
	for _, ref := range p.Manifest {
		if _, ok := p.Data[ref.Key]; !ok {
			return true
		}
	}
	return false
}

// Unreadable 返回清单中读不出的键数：缺键、或内容与封存校验和不符都算。
// 返回 0 表示清单内所有键都能读出且内容一致。
func Unreadable(p Point) int {
	n := 0
	for _, ref := range p.Manifest {
		v, ok := p.Data[ref.Key]
		if !ok {
			n++
			continue
		}
		if ref.Sum != 0 && Checksum(v) != ref.Sum {
			n++
		}
	}
	return n
}

// Verify 对点做完整校验：缺键或任何一条内容与清单校验和不符都返回
// ErrIncompletePoint，并给出不可读键数。
func Verify(p Point) (int, error) {
	if n := Unreadable(p); n > 0 {
		return n, ErrIncompletePoint
	}
	return 0, nil
}

// badContent 逐条比对内容与封存校验和，发现第一条不一致即返回 true。
func badContent(p Point) bool {
	for _, ref := range p.Manifest {
		v, ok := p.Data[ref.Key]
		if !ok || (ref.Sum != 0 && Checksum(v) != ref.Sum) {
			return true
		}
	}
	return false
}

// Usable 是选点与恢复共用的唯一判据：封存完整，清单里的每个键都能读出，
// 且内容与封存校验和一致。先做 O(清单) 的缺键快速判断（事故现场 300 个键
// 读不到会立即命中），再做逐键校验和比对。
// 旧格式点没有清单，按 Intact 判定，保持原有行为。
func Usable(p Point) bool {
	return p.Intact && !missing(p) && !badContent(p)
}

// newer 判断 a 是否比 b 新：先比 Seq，序号相同再比落盘时刻。
func newer(a, b Point) bool {
	if a.Seq != b.Seq {
		return a.Seq > b.Seq
	}
	return a.At.After(b.At)
}

// newestFirst 返回按新到旧排列的下标序列，不修改入参。
// 排序稳定，因而 Seq 与 At 都相同时结果确定。
func newestFirst(ps []Point) []int {
	order := make([]int, len(ps))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool {
		return newer(ps[order[a]], ps[order[b]])
	})
	return order
}

// selectIndex 在新到旧的下标序列中按 ok 判据找第一个点。
func selectIndex(ps []Point, order []int, ok func(Point) bool) (int, Selection, bool) {
	skipped := 0
	for pos, i := range order {
		p := ps[i]
		if !ok(p) {
			skipped++
			continue
		}
		return i, Selection{Seq: p.Seq, At: p.At, Index: pos, Skipped: skipped}, true
	}
	return -1, Selection{Skipped: skipped}, false
}

// Pick 返回最新可用点的下标，无则 -1。
func Pick(ps []Point) int {
	i, _, ok := selectIndex(ps, newestFirst(ps), Usable)
	if !ok {
		return -1
	}
	return i
}

// Latest 返回最新可用点及其在输入中的下标；无可用点返回 false。
func Latest(ps []Point) (Point, int, bool) {
	i := Pick(ps)
	if i < 0 {
		return Point{}, -1, false
	}
	return ps[i], i, true
}

// Selection 是一次选点的观测结果。
type Selection struct {
	Version int64     // 目录快照版本；包级函数为 0
	Seq     int       // 选中点的序号
	At      time.Time // 选中点的落盘时刻
	Index   int       // 选中点在新到旧序列中的位置（0 表示最新）
	Skipped int       // 比它新、但因不可用被跳过的点数
}

// Select 在给定点中选最新可用点；无可用点返回 ErrNoUsablePoint。
// 与 Pick 同一判据：选中的点就是 Recover/Stream 会恢复的点。
func Select(ps []Point) (Selection, error) {
	_, sel, ok := selectIndex(ps, newestFirst(ps), Usable)
	if !ok {
		return Selection{Skipped: sel.Skipped}, ErrNoUsablePoint
	}
	return sel, nil
}

// Result 是一次恢复的结果。
type Result struct {
	Version    int64
	Seq        int
	At         time.Time
	State      map[string][]byte // Recover 填充；Stream 为 nil
	Keys       int               // 成功读出的键数
	Unreadable int               // 不可读键数；成功恢复恒为 0
	Bytes      int64             // 点的逻辑字节数（来自 Point.Bytes）
	Digest     uint64            // 按清单顺序对键与内容计算的校验和
	Skipped    int               // 被跳过的更新但不可用的点数
	Elapsed    time.Duration
}

// Sink 接收流式恢复出的记录。value 只在 Put 调用期间有效，需要保留请自行复制。
type Sink interface {
	Put(key string, value []byte) error
}

// SinkFunc 把普通函数适配成 Sink。
type SinkFunc func(key string, value []byte) error

// Put 实现 Sink。
func (f SinkFunc) Put(key string, value []byte) error { return f(key, value) }

// Stream 选出最新可用点，把清单内的记录逐条写给 sink。
// 不保留整份状态，缓冲大小与数据量无关；回放时再次校验，遇到缺键或
// 校验和不符返回 ErrIncompletePoint（选点后数据被并发改坏的防御），
// 绝不跳过坏键继续输出。
func Stream(ps []Point, sink Sink) (Result, error) {
	return streamOrdered(ps, newestFirst(ps), sink)
}

// streamOrdered 在已排序序列上选点并流式回放。
func streamOrdered(ps []Point, order []int, sink Sink) (Result, error) {
	i, sel, ok := selectIndex(ps, order, Usable)
	if !ok {
		return Result{}, ErrNoUsablePoint
	}
	return emit(ps[i], sel, 0, sink)
}

// Recover 选出最新可用点并返回完整状态。
// 没有可用点返回 ErrNoUsablePoint，且不返回任何部分状态。
func Recover(ps []Point) (Result, error) {
	order := newestFirst(ps)
	i, sel, ok := selectIndex(ps, order, Usable)
	if !ok {
		return Result{}, ErrNoUsablePoint
	}
	return recoverPoint(ps[i], sel, 0)
}

// emit 把点按清单顺序写给 sink，同时计算结果摘要。
func emit(p Point, sel Selection, version int64, sink Sink) (Result, error) {
	start := time.Now()
	h := fnv.New64a()
	read := 0
	for _, ref := range p.Manifest {
		v, ok := p.Data[ref.Key]
		if !ok {
			return Result{}, ErrIncompletePoint
		}
		if ref.Sum != 0 && Checksum(v) != ref.Sum {
			return Result{}, ErrIncompletePoint
		}
		if sink != nil {
			if err := sink.Put(ref.Key, v); err != nil {
				return Result{}, err
			}
		}
		_, _ = h.Write([]byte(ref.Key))
		_, _ = h.Write(v)
		read++
	}
	return Result{
		Version:    version,
		Seq:        p.Seq,
		At:         p.At,
		Keys:       read,
		Unreadable: 0,
		Bytes:      p.Bytes,
		Digest:     h.Sum64(),
		Skipped:    sel.Skipped,
		Elapsed:    time.Since(start),
	}, nil
}

func recoverPoint(p Point, sel Selection, version int64) (Result, error) {
	state := make(map[string][]byte, len(p.Manifest))
	res, err := emit(p, sel, version, SinkFunc(func(k string, v []byte) error {
		cp := make([]byte, len(v))
		copy(cp, v)
		state[k] = cp
		return nil
	}))
	if err != nil {
		return Result{}, err
	}
	res.State = state
	return res, nil
}

// NeedsFull 判断是否缺少全量基线。
func NeedsFull(ps []Point, full bool) bool { return !full }

// ---- 并发目录 ----

// Catalog 是并发安全的恢复点目录。
// 每次 Add 都构造一份新的不可变快照并原子替换；可用性在发布时判定一次，
// 之后只读。读者永远在同一个版本上完成选点与回放，不会看到半份更新；
// 同一快照内所有并发恢复选出的点相同，读取路径不加锁、不复制数据。
type Catalog struct {
	mu   sync.Mutex
	snap atomic.Pointer[catalogSnapshot]
	mtc  counters
}

type catalogEntry struct {
	p      Point
	usable bool
}

type catalogSnapshot struct {
	version int64
	entries []catalogEntry // 新到旧，发布后只读
}

// NewCatalog 用初始点创建目录。点按 Seq 去重（后加入者为准）并按新到旧排序，
// 可用性在此时判定一次。
func NewCatalog(ps ...Point) *Catalog {
	c := &Catalog{}
	c.snap.Store(&catalogSnapshot{version: 1, entries: freeze(ps)})
	return c
}

// Add 追加恢复点并发布新快照，返回新版本号。
// 序号相同的点以本次加入的为准；不可用点不会被丢弃，选点时自会跳过。
func (c *Catalog) Add(ps ...Point) int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	old := c.snap.Load()
	merged := make([]Point, 0, len(old.entries)+len(ps))
	for _, e := range old.entries {
		merged = append(merged, e.p)
	}
	merged = append(merged, ps...)
	next := &catalogSnapshot{version: old.version + 1, entries: freeze(merged)}
	c.snap.Store(next)
	return next.version
}

// Version 返回当前快照版本。
func (c *Catalog) Version() int64 { return c.snap.Load().version }

// Len 返回目录中的恢复点数。
func (c *Catalog) Len() int { return len(c.snap.Load().entries) }

// Points 返回当前快照中按新到旧排列的点的副本（浅拷贝，值本身仍不可变）。
func (c *Catalog) Points() []Point {
	snap := c.snap.Load()
	out := make([]Point, 0, len(snap.entries))
	for _, e := range snap.entries {
		out = append(out, e.p)
	}
	return out
}

// selectEntry 在当前快照上找第一个可用条目。
// 可用性已在发布时冻结，这里只扫描标志位，不触碰数据。
func selectEntry(snap *catalogSnapshot) (catalogEntry, Selection, bool) {
	skipped := 0
	for i, e := range snap.entries {
		if !e.usable {
			skipped++
			continue
		}
		sel := Selection{Version: snap.version, Seq: e.p.Seq, At: e.p.At, Index: i, Skipped: skipped}
		return e, sel, true
	}
	return catalogEntry{}, Selection{Version: snap.version, Skipped: skipped}, false
}

// Select 返回当前快照上的选点结果，无可用点时返回 ErrNoUsablePoint。
func (c *Catalog) Select() (Selection, error) {
	snap := c.snap.Load()
	c.mtc.picks.Add(1)
	_, sel, ok := selectEntry(snap)
	if !ok {
		c.mtc.rejected.Add(1)
		return sel, ErrNoUsablePoint
	}
	c.mtc.skipped.Add(int64(sel.Skipped))
	return sel, nil
}

// Pick 返回当前快照上最新可用点；无可用点返回 false。
func (c *Catalog) Pick() (Point, bool) {
	snap := c.snap.Load()
	c.mtc.picks.Add(1)
	e, sel, ok := selectEntry(snap)
	if !ok {
		c.mtc.rejected.Add(1)
		return Point{}, false
	}
	c.mtc.skipped.Add(int64(sel.Skipped))
	return e.p, true
}

// Stream 在当前快照上选点并流式回放。
func (c *Catalog) Stream(sink Sink) (Result, error) {
	snap := c.snap.Load()
	c.mtc.recoveries.Add(1)
	e, sel, ok := selectEntry(snap)
	if !ok {
		c.mtc.rejected.Add(1)
		return Result{}, ErrNoUsablePoint
	}
	res, err := emit(e.p, sel, snap.version, sink)
	if err != nil {
		c.mtc.rejected.Add(1)
		return Result{}, err
	}
	c.mtc.skipped.Add(int64(res.Skipped))
	c.mtc.keys.Add(int64(res.Keys))
	c.mtc.bytes.Add(res.Bytes)
	return res, nil
}

// Recover 在当前快照上选点并返回完整状态。
func (c *Catalog) Recover() (Result, error) {
	snap := c.snap.Load()
	c.mtc.recoveries.Add(1)
	e, sel, ok := selectEntry(snap)
	if !ok {
		c.mtc.rejected.Add(1)
		return Result{}, ErrNoUsablePoint
	}
	res, err := recoverPoint(e.p, sel, snap.version)
	if err != nil {
		c.mtc.rejected.Add(1)
		return Result{}, err
	}
	c.mtc.skipped.Add(int64(res.Skipped))
	c.mtc.keys.Add(int64(res.Keys))
	c.mtc.bytes.Add(res.Bytes)
	return res, nil
}

// Metrics 是目录的累计观测值。
type Metrics struct {
	Picks      int64 // 选点次数
	Recoveries int64 // 恢复次数（含失败的）
	Rejected   int64 // 无可用点的次数
	Skipped    int64 // 被跳过的更新但不可用的点数
	Keys       int64 // 成功读出的键数
	Bytes      int64 // 成功恢复点的逻辑字节数
}

type counters struct {
	picks      atomic.Int64
	recoveries atomic.Int64
	rejected   atomic.Int64
	skipped    atomic.Int64
	keys       atomic.Int64
	bytes      atomic.Int64
}

// Stats 返回当前累计观测值。
func (c *Catalog) Stats() Metrics {
	return Metrics{
		Picks:      c.mtc.picks.Load(),
		Recoveries: c.mtc.recoveries.Load(),
		Rejected:   c.mtc.rejected.Load(),
		Skipped:    c.mtc.skipped.Load(),
		Keys:       c.mtc.keys.Load(),
		Bytes:      c.mtc.bytes.Load(),
	}
}

// freeze 复制输入，按 Seq 去重（后出现者为准），按新到旧排序，
// 并为每个点判定一次可用性。返回值不再引用输入切片，发布后只读。
func freeze(ps []Point) []catalogEntry {
	if len(ps) == 0 {
		return nil
	}
	last := make(map[int]int, len(ps))
	for i, p := range ps {
		last[p.Seq] = i
	}
	out := make([]catalogEntry, 0, len(last))
	for i, p := range ps {
		if last[p.Seq] == i {
			out = append(out, catalogEntry{p: p, usable: Usable(p)})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return newer(out[i].p, out[j].p) })
	return out
}
