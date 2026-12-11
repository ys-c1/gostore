package leaseread

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// 默认有效期与本地墓碑保留期。验收场景使用显式截止时刻，不依赖这两个默认值。
const (
	defaultTTL       = time.Second
	defaultTombTTL   = 60 * time.Second
	tombVersionFloor = int64(0)
)

// ErrNoSource 表示缓存未配置权威源却发生了回源读。
var ErrNoSource = errors.New("leaseread: 未配置 Source，无法回源读取")

// Clock 提供当前时刻（Unix 纳秒）。生产用 SystemClock；
// 边界与并发验收用 NewFixedClock 把时刻钉死在“正好剩 0”的位置。
type Clock interface {
	NowNS() int64
}

// SystemClock 读取系统墙上时钟。
type SystemClock struct{}

// NowNS 返回 time.Now 的 Unix 纳秒。
func (SystemClock) NowNS() int64 { return time.Now().UnixNano() }

// FixedClock 是线程安全的可控时钟，可被多个 goroutine 同时读取。
type FixedClock struct {
	now atomic.Int64
}

// NewFixedClock 以 nowNS 作为初始时刻。
func NewFixedClock(nowNS int64) *FixedClock {
	c := &FixedClock{}
	c.now.Store(nowNS)
	return c
}

// NowNS 返回当前固定时刻。
func (c *FixedClock) NowNS() int64 { return c.now.Load() }

// SetNow 直接设置时刻。
func (c *FixedClock) SetNow(nowNS int64) { c.now.Store(nowNS) }

// Advance 把时钟向前推进 delta（可为负），返回推进后的时刻。
func (c *FixedClock) Advance(delta int64) int64 { return c.now.Add(delta) }

// Source 是本地缓存背后的权威存储（已经应用删除/墓碑的状态机）。
type Source interface {
	// Load 返回键的权威值与版本。deleted=true 表示权威侧确认该键
	// 已删除或不存在；err 非 nil 时调用方不得用缓存旧值冒充结果。
	Load(key string) (value string, version int64, deleted bool, err error)
}

// LoadFunc 把普通函数适配成 Source，便于测试与接线。
type LoadFunc func(key string) (value string, version int64, deleted bool, err error)

// Load 实现 Source。
func (f LoadFunc) Load(key string) (string, int64, bool, error) { return f(key) }

// slot 是一个缓存槽位。untilNS 是严格上界：
// live 槽位仅在 now < untilNS 时可走本地读；
// deleted 槽位是本地墓碑，untilNS 表示墓碑保留截止。
type slot struct {
	value   string
	version int64
	untilNS int64
	deleted bool
}

// Stats 是缓存的只读观测计数，全部原子维护。
type Stats struct {
	LocalHits     int64 // 有效期内 live 槽位直接返回，未访问 Source
	TombstoneHits int64 // 命中未过期的本地墓碑，直接返回已删除
	SourceReads   int64 // 实际发起的回源次数
	Invalidations int64 // Delete/Invalidate 次数
	Swept         int64 // Sweep 清理的槽位数
}

// Option 配置 LocalCache。
type Option func(*LocalCache)

// WithClock 注入时钟（默认 SystemClock）。
func WithClock(clock Clock) Option {
	return func(c *LocalCache) {
		if clock != nil {
			c.clock = clock
		}
	}
}

// WithTTL 设置新写入/回源刷新槽位的默认有效期（必须为正）。
func WithTTL(ttl time.Duration) Option {
	return func(c *LocalCache) {
		if ttl > 0 {
			c.ttlNS = ttl.Nanoseconds()
		}
	}
}

// WithTombstoneTTL 设置本地墓碑保留期（必须为正）。
func WithTombstoneTTL(ttl time.Duration) Option {
	return func(c *LocalCache) {
		if ttl > 0 {
			c.tombTTLNS = ttl.Nanoseconds()
		}
	}
}

// LocalCache 是带严格有效期与删除感知的本地读缓存，可被多个
// goroutine 并发使用。其核心不变量：
//
//  1. 只有 !deleted 且 now < untilNS 的槽位能作为本地旧值返回；
//     now == untilNS（正好剩 0）即过期，本地闸门关闭并回源；
//  2. Delete/Invalidate 立即让键不可返回旧值；权威源回报删除或
//     更高版本墓碑后，滞后的旧值不能覆盖墓碑，已删数据不会复活；
//  3. 槽位 map 由同一把 RWMutex 保护，截止时刻在槽位生命周期内
//     不可变，并发读在同一 now 下得到的有效期判定完全一致。
type LocalCache struct {
	clock     Clock
	source    Source
	ttlNS     int64
	tombTTLNS int64

	mu    sync.RWMutex
	slots map[string]*slot

	localHits     atomic.Int64
	tombHits      atomic.Int64
	sourceReads   atomic.Int64
	invalidations atomic.Int64
	swept         atomic.Int64
}

// NewLocalCache 创建本地缓存。source 可为 nil（此时只能用 Put/LocalReadAt
// 做纯本地闸门；Read 回源会返回 ErrNoSource）。
func NewLocalCache(source Source, opts ...Option) *LocalCache {
	c := &LocalCache{
		clock:     SystemClock{},
		source:    source,
		ttlNS:     defaultTTL.Nanoseconds(),
		tombTTLNS: defaultTombTTL.Nanoseconds(),
		slots:     make(map[string]*slot),
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// Len 返回当前槽位总数（含墓碑）。
func (c *LocalCache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.slots)
}

// Stats 返回计数快照。
func (c *LocalCache) Stats() Stats {
	return Stats{
		LocalHits:     c.localHits.Load(),
		TombstoneHits: c.tombHits.Load(),
		SourceReads:   c.sourceReads.Load(),
		Invalidations: c.invalidations.Load(),
		Swept:         c.swept.Load(),
	}
}

// PutAt 写入一个有效期到 untilNS 的 live 槽位（租约截止时刻由调用方
// 按租约给定）。若已有版本不更低的墓碑，则本次写入被拒绝以防止旧值
// 复活，返回 false；否则写入成功返回 true。
func (c *LocalCache) PutAt(key, value string, version, untilNS int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur := c.slots[key]; cur != nil && cur.deleted && version <= cur.version {
		return false
	}
	c.slots[key] = &slot{value: value, version: version, untilNS: untilNS}
	return true
}

// Put 以默认 TTL（基于注入时钟）写入 live 槽位。
func (c *LocalCache) Put(key, value string, version int64) bool {
	return c.PutAt(key, value, version, c.clock.NowNS()+c.ttlNS)
}

// LocalReadAt 是“这一次能不能走本地读”的唯一闸门：仅当存在未删除
// 槽位且 nowNS 严格小于其截止时刻时，返回缓存值、版本与 ok=true。
// 恰好等于截止（剩余 0 毫秒）、已过期、缺失或为墓碑时 ok=false，
// 调用方必须改走权威源。该路径只有一次 map 查找和一次整数比较，
// 不分配内存、不访问 Source，单次判断为纳秒量级。
func (c *LocalCache) LocalReadAt(key string, nowNS int64) (value string, version int64, ok bool) {
	c.mu.RLock()
	s := c.slots[key]
	if s != nil && !s.deleted && ValidAtNS(s.untilNS, nowNS) {
		value, version = s.value, s.version
		c.mu.RUnlock()
		return value, version, true
	}
	c.mu.RUnlock()
	return "", 0, false
}

// DeleteAt 在指定时刻应用一次版本化删除：安装本地墓碑，此后本地读
// 永远不会再返回该键的旧值。version<=0 时继承现有槽位版本；同版本
// 下删除优先（与 internal/tomb.Merge 的规则一致），墓碑版本只增不减。
// 墓碑保留到 nowNS+tombTTLNS，过期后可由 Sweep 回收或在回源时重裁。
func (c *LocalCache) DeleteAt(key string, version, nowNS int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ver := version
	if cur := c.slots[key]; cur != nil {
		if ver <= tombVersionFloor {
			ver = cur.version
		}
		if cur.deleted && ver < cur.version {
			ver = cur.version
		}
	}
	c.slots[key] = &slot{deleted: true, version: ver, untilNS: nowNS + c.tombTTLNS}
	c.invalidations.Add(1)
}

// Delete 是 DeleteAt 的当前时钟入口；可选参数指定删除版本，
// 不传则继承现有槽位版本。
func (c *LocalCache) Delete(key string, versions ...int64) {
	var version int64
	if len(versions) > 0 {
		version = versions[0]
	}
	c.DeleteAt(key, version, c.clock.NowNS())
}

// Invalidate 直接淘汰槽位（不保留墓碑）。之后的 Read 必然回源，
// 由权威存储的当前状态决定结果。
func (c *LocalCache) Invalidate(key string) {
	c.mu.Lock()
	delete(c.slots, key)
	c.mu.Unlock()
	c.invalidations.Add(1)
}

// Sweep 回收所有已过截止的槽位（过期 live 槽位与过保留期的墓碑），
// 返回清理数量。过期 live 槽位在下次 Read 时本就会回源，Sweep 的
// 作用是把 map 内存归还，保证长跑下常驻内存有界。
func (c *LocalCache) Sweep(nowNS int64) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for key, s := range c.slots {
		if nowNS >= s.untilNS {
			delete(c.slots, key)
			n++
		}
	}
	c.swept.Add(int64(n))
	return n
}

// ReadResult 是一次本地缓存读的结果。
type ReadResult struct {
	Key     string
	Value   string
	Version int64
	Local   bool // true：由有效期内本地槽位直接返回，本次未访问 Source
	Deleted bool // 键已删除：来自本地墓碑或权威源的删除确认
}

// Read 以注入时钟的当前时刻执行读。
func (c *LocalCache) Read(key string) (ReadResult, error) {
	return c.ReadAt(key, c.clock.NowNS())
}

// ReadAt 在给定时刻执行“本地闸门 → 回源 → 版本裁决”的完整读路径，
// 是边界与并发验收的确定性入口。
//
// 闸门命中（有效期内的 live 槽位）时直接返回 Local=true，不触碰 Source；
// 否则回源：权威确认删除则安装/合并墓碑并返回 Deleted=true；权威返回
// live 值时刷新槽位有效期。若本地已有版本不更低的墓碑，旧值一律不得
// 覆盖，保证已删除数据的读取结果为 0。
func (c *LocalCache) ReadAt(key string, nowNS int64) (ReadResult, error) {
	c.mu.RLock()
	s := c.slots[key]
	if s != nil {
		if s.deleted {
			if nowNS < s.untilNS {
				// 本地墓碑仍在保留期：删除状态对所有读者一致。
				version := s.version
				c.mu.RUnlock()
				c.tombHits.Add(1)
				return ReadResult{Key: key, Version: version, Deleted: true}, nil
			}
			// 墓碑保留期已过：落到权威源重新裁决。
		} else if ValidAtNS(s.untilNS, nowNS) {
			value, version := s.value, s.version
			c.mu.RUnlock()
			c.localHits.Add(1)
			return ReadResult{Key: key, Value: value, Version: version, Local: true}, nil
		}
		// live 槽位已过期（含正好剩 0）：本地读路径关闭，必须回源。
	}
	c.mu.RUnlock()

	if c.source == nil {
		return ReadResult{Key: key}, ErrNoSource
	}
	c.sourceReads.Add(1)
	value, version, deleted, err := c.source.Load(key)
	if err != nil {
		// 回源失败时绝不拿过期缓存旧值冒充结果。
		return ReadResult{Key: key}, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	cur := c.slots[key]

	if deleted {
		ver := version
		if cur != nil && cur.version > ver {
			ver = cur.version
		}
		c.slots[key] = &slot{deleted: true, version: ver, untilNS: nowNS + c.tombTTLNS}
		return ReadResult{Key: key, Version: ver, Deleted: true}, nil
	}

	// 权威源返回 live 值，但本地墓碑版本不更低（含同版本删除优先）：
	// 这是滞后源试图让已删键复活的情形，坚持删除态。
	if cur != nil && cur.deleted && version <= cur.version {
		return ReadResult{Key: key, Version: cur.version, Deleted: true}, nil
	}

	c.slots[key] = &slot{value: value, version: version, untilNS: nowNS + c.ttlNS}
	return ReadResult{Key: key, Value: value, Version: version}, nil
}
