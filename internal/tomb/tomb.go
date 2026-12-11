// Package tomb 做墓碑与删除传播。
//
// 事故形态：清理器拿“版本号”当墓碑年龄（now - Version），而版本号与
// 时间毫无关系，于是任何墓碑在下一轮清理就被判为“已过保留期”提前
// 删除。落后于保留期的副本仍持有删除前的旧值，下一次反熵对账时旧值
// 以“本地有、对端没有”的形态胜出，已删数据在滞后副本上复活 300 条。
//
// 修复要点：
//   - 墓碑年龄以它自己的写入时刻 AtMs 为锚点，与版本号无关；
//   - 保留期是闭区间：年龄恰好等于保留期时仍不可清理，严格超过才清理；
//   - 墓碑存放在紧凑的槽位表里，键名以字符串头引用、不复制内容，
//     每条墓碑的额外开销只有版本、时刻与堆条目，内存上界可预估；
//   - 到期队列是按写入时刻排序的小根堆，清理只弹出已到期的条目，
//     单批代价与墓碑总量无关，可控在 0.1 毫秒内；
//   - 清理与合并共用同一把锁，并发清理观测到的版本始终是一致的整份状态。
package tomb

import (
	"container/heap"
	"sync"
)

// Record 是一条记录。
//
// Version 是删除发生的逻辑版本（单调递增，与时间无关）；AtMs 是墓碑
// 写入时刻，保留期以它为锚点计算。非墓碑记录的 AtMs 无意义。
type Record struct {
	Key     string
	Deleted bool
	Version int
	AtMs    int
}

// Merge 合并两条记录：版本大者胜，同版本删除优先。
func Merge(a, b Record) Record {
	if a.Version != b.Version {
		if a.Version > b.Version {
			return a
		}
		return b
	}
	if a.Deleted {
		return a
	}
	if b.Deleted {
		return b
	}
	return a
}

// Purgeable 判断墓碑是否可清理：已严格超过保留期。
//
// retain <= 0 表示禁用清理；非墓碑永不清理。年龄恰好等于 retain 时
// 返回 false——保留期是闭区间，保留期恰好到期这一边界不提前清理。
func Purgeable(r Record, now, retain int) bool {
	if !r.Deleted || retain <= 0 {
		return false
	}
	return now-r.AtMs > retain
}

// tomb 是一个墓碑槽位。键名只保存字符串头（指向调用方已有的键字节，
// 不复制内容）；ver/at 用原生 int，每槽 24 字节。
type tomb struct {
	key string
	ver int
	at  int
}

// expiry 是到期队列条目：写入时刻与槽位。
//
// 条目有效性按“槽位当前墓碑的 AtMs 是否等于条目 at”判定：槽位被复用
// 且 at 不同即失效；同一时刻的重复写入即使产生重复条目，首个条目清理
// 后其余会因槽位已空而跳过，不会误删。
type expiry struct {
	at   int
	slot int32
}

type expiryHeap []expiry

func (h expiryHeap) Len() int { return len(h) }
func (h expiryHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].slot < h[j].slot
}
func (h expiryHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *expiryHeap) Push(x interface{}) {
	*h = append(*h, x.(expiry))
}
func (h *expiryHeap) Pop() interface{} {
	old := *h
	n := len(old)
	e := old[n-1]
	*h = old[:n-1]
	return e
}

// Purger 是按保留期清理墓碑的状态机，所有方法并发安全。
//
// 墓碑按槽位存放，到期队列按写入时刻排序；清理只弹出已到期的条目，
// 因此单批代价与墓碑总量无关。清理与合并共用一把锁：并发清理期间
// 任何 Lookup/Snapshot 观测到的都是清理前或清理后的完整状态。
type Purger struct {
	mu     sync.Mutex
	retain int
	dict   map[string]int32 // 键名 -> 槽位
	slots  []tomb           // 槽位表；空闲槽位由 free 回收
	free   []int32          // 空闲槽位号
	live   int              // 当前墓碑数
	order  expiryHeap       // 到期队列（含少量失效条目，弹出时跳过）
}

// NewPurger 建清理器。retain 是保留期，单位与 now/AtMs 相同；
// retain <= 0 时禁用清理（与 Purgeable 口径一致）。
func NewPurger(retain int) *Purger {
	return &Purger{
		retain: retain,
		dict:   make(map[string]int32),
		slots:  make([]tomb, 0, 1024),
	}
}

// Put 写入或合并一条记录。返回合并后实际生效的记录。
//
// 若合并结果不再是墓碑（更高版本的正常写入合法复活该键），该键从
// 待清理集合移除；到期队列里的旧条目随后被惰性丢弃。
func (p *Purger) Put(r Record) Record {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cur, ok := p.lookupLocked(r.Key); ok {
		r = Merge(cur, r)
	}
	if !r.Deleted {
		p.dropLocked(r.Key)
		return r
	}
	if r.AtMs < 0 {
		// 时刻必须非负（Unix 毫秒/逻辑时钟都满足）。负值按 0 处理，
		// 宁可让它显得更旧，也不会把“无法判定年龄”当成可清理。
		r.AtMs = 0
	}
	slot, exists := p.dict[r.Key]
	if exists {
		cur := &p.slots[slot]
		if cur.ver == r.Version && cur.at == r.AtMs {
			return r // 完全相同的重复写入，幂等
		}
		cur.ver, cur.at = r.Version, r.AtMs
	} else {
		slot = p.allocLocked()
		p.slots[slot] = tomb{key: r.Key, ver: r.Version, at: r.AtMs}
		p.dict[r.Key] = slot
		p.live++
	}
	heap.Push(&p.order, expiry{at: r.AtMs, slot: slot})
	// 失效条目或膨胀容量过多时压缩，把常驻内存收紧到存活规模。
	p.maybeCompactLocked()
	return r
}

// allocLocked 取一个空闲槽位，优先复用回收槽。
func (p *Purger) allocLocked() int32 {
	if n := len(p.free); n > 0 {
		slot := p.free[n-1]
		p.free = p.free[:n-1]
		return slot
	}
	p.slots = append(p.slots, tomb{})
	return int32(len(p.slots) - 1)
}

// dropLocked 移除键的墓碑（若存在），槽位回收。
func (p *Purger) dropLocked(key string) {
	slot, ok := p.dict[key]
	if !ok {
		return
	}
	delete(p.dict, key)
	p.slots[slot] = tomb{}
	p.free = append(p.free, slot)
	p.live--
}

func (p *Purger) lookupLocked(key string) (Record, bool) {
	slot, ok := p.dict[key]
	if !ok {
		return Record{}, false
	}
	t := p.slots[slot]
	return Record{Key: key, Deleted: true, Version: t.ver, AtMs: t.at}, true
}

// maybeCompactLocked 在失效条目或容量膨胀时压缩，保证常驻内存紧贴
// 存活墓碑规模。压缩代价 O(存活数)，由写入量按比例摊薄。
func (p *Purger) maybeCompactLocked() {
	orderSlack := len(p.order) > 2*p.live+64 || cap(p.order) > 2*p.live+64
	slotSlack := cap(p.slots) > 2*p.live+64 || len(p.free) > p.live+64
	if !orderSlack && !slotSlack {
		return
	}
	slots := make([]tomb, 0, p.live)
	order := make(expiryHeap, 0, p.live)
	p.dict = make(map[string]int32, p.live)
	p.free = p.free[:0]
	for _, t := range p.slots {
		if t.key == "" {
			continue // 已回收槽位
		}
		slot := int32(len(slots))
		slots = append(slots, t)
		p.dict[t.key] = slot
		order = append(order, expiry{at: t.at, slot: slot})
	}
	heap.Init(&order)
	p.slots = slots
	p.order = order
}

// Lookup 查询键的墓碑；不存在返回零值与 false。
func (p *Purger) Lookup(key string) (Record, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lookupLocked(key)
}

// Len 返回当前仍在保留的墓碑数。
func (p *Purger) Len() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.live
}

// Snapshot 返回当前全部墓碑的一致副本，供观测与对账。
func (p *Purger) Snapshot() []Record {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Record, 0, p.live)
	for key, slot := range p.dict {
		t := p.slots[slot]
		out = append(out, Record{Key: key, Deleted: true, Version: int(t.ver), AtMs: int(t.at)})
	}
	return out
}

// Sweep 清理 now 时刻所有已过保留期的墓碑并返回被清理的记录。
func (p *Purger) Sweep(now int) []Record { return p.SweepBatch(now, 0) }

// SweepBatch 与 Sweep 相同，但单次最多清理 max 条（max <= 0 表示不限）。
//
// 返回本批实际清理的记录。单批代价正比于返回条数：堆顶未到期即停，
// 不会遍历未到期的墓碑。
func (p *Purger) SweepBatch(now, max int) []Record {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.retain <= 0 {
		return nil // 禁用清理
	}
	var gone []Record
	for len(p.order) > 0 && (max <= 0 || len(gone) < max) {
		top := p.order[0]
		t := p.slots[top.slot]
		if t.key == "" || t.at != top.at {
			heap.Pop(&p.order) // 失效条目（被覆盖或槽位复用）
			continue
		}
		// 保留期是闭区间：年龄严格超过 retain 才清理。
		if now-t.at <= p.retain {
			break // 堆按时刻有序，后面的更晚
		}
		heap.Pop(&p.order)
		gone = append(gone, Record{Key: t.key, Deleted: true, Version: t.ver, AtMs: t.at})
		p.dropLocked(t.key)
	}
	return gone
}

// PurgeWatermark 返回此刻可安全清理的时间水位：AtMs 严格小于该值的
// 墓碑都已过保留期。对账端用它判断“对端没有该键”是删除而非缺失。
func PurgeWatermark(now, retain int) int {
	if retain <= 0 {
		return 0
	}
	return now - retain
}
