package tomb

import "testing"

// Replica 是模拟的副本存储：键 -> 记录。
type Replica struct {
	ID   int
	Data map[string]Record
}

func newReplica(id int) *Replica { return &Replica{ID: id, Data: map[string]Record{}} }

// Apply 把一条记录写入副本。
func (r *Replica) Apply(rec Record) {
	if cur, ok := r.Data[rec.Key]; ok && Merge(cur, rec) == cur {
		return
	}
	r.Data[rec.Key] = rec
}

// MergeFrom 用反熵对账吸收对端：对端有的键按 Merge 取更新的版本；
// 对端没有的键不做任何推断。

// 反熵只比较双方都可能有值的区间，本模型按“对端有该键才比较”简化；
// 事故的关键正是：领导清掉墓碑后，滞后副本的旧值成了对端唯一的一份。
func (r *Replica) MergeFrom(other *Replica) int {
	changed := 0
	for k, o := range other.Data {
		cur, ok := r.Data[k]
		if !ok || Merge(cur, o) != cur {
			r.Data[k] = Merge(cur, o)
			changed++
		}
	}
	return changed
}

// 事故原样复现：旧口径 now-Version 把墓碑提前清掉，滞后副本上的旧值
// 在对账后复活。本测试固定事故规模 300 条，用于证明验收有检出能力。
func TestIncidentBaselineResurrects300(t *testing.T) {
	const n = 300
	leader, lagging := newReplica(1), newReplica(2)

	// 两个副本先都持有 300 条旧值。
	for i := 0; i < n; i++ {
		key := keyOf(i)
		leader.Data[key] = Record{Key: key, Version: 1}
		lagging.Data[key] = Record{Key: key, Version: 1}
	}
	// 领导删除全部键：墓碑版本号 10、写入时刻 1000。
	oldPurge := func(r Record, now, retain int) bool {
		if !r.Deleted || retain <= 0 {
			return false
		}
		return now-r.Version >= retain // 事故口径：拿版本号当年龄
	}
	for i := 0; i < n; i++ {
		key := keyOf(i)
		leader.Data[key] = Record{Key: key, Version: 10, Deleted: true, AtMs: 1000}
	}
	for k, r := range leader.Data {
		if oldPurge(r, 1001, 10) {
			delete(leader.Data, k)
		}
	}
	// 领导侧墓碑被提前清掉，对账时滞后副本的旧值成为唯一的一份，
	// 反向把已删除的数据“复活”回两侧。
	before := countLive(leader)
	leader.MergeFrom(lagging)
	lagging.MergeFrom(leader)
	resurrected := countLive(leader) - before
	if resurrected != n {
		t.Fatalf("事故基线应复活 %d 条，实际 %d", n, resurrected)
	}
	if got := countLive(lagging); got != n {
		t.Fatalf("滞后副本也应复活 %d 条，实际 %d", n, got)
	}
}

// 修复后：保留期锚定 AtMs，滞后副本完成同步前墓碑一律保留，复活为 0。
func TestNoResurrectionWithPurgeByWriteTime(t *testing.T) {
	const n = 300
	leader, lagging := newReplica(1), newReplica(2)
	p := NewPurger(10)

	for i := 0; i < n; i++ {
		key := keyOf(i)
		leader.Data[key] = Record{Key: key, Version: 1}
		lagging.Data[key] = Record{Key: key, Version: 1}
	}
	// 领导在 t=1000 删除全部键，墓碑进清理器。
	now := 1000
	for i := 0; i < n; i++ {
		key := keyOf(i)
		rec := p.Put(Record{Key: key, Deleted: true, Version: 10, AtMs: now})
		leader.Apply(rec)
	}
	// 滞后副本落后：只完成一半同步（150 条），另一半仍是旧值。
	for i := 0; i < n/2; i++ {
		lagging.Apply(leader.Data[keyOf(i)])
	}
	// 保留期内（含恰好到期的 1010）每一刻都清理：一条都不能删。
	for now = 1000; now <= 1010; now++ {
		if got := p.Sweep(now); len(got) != 0 {
			t.Fatalf("now=%d 保留了 %d 条，却有 %d 条被提前清理", now, p.Len(), len(got))
		}
	}
	// 滞后副本在保留期内恢复同步，吸收全部墓碑。
	lagging.MergeFrom(&Replica{Data: leader.Data})
	for i := 0; i < n; i++ {
		lagging.Apply(leader.Data[keyOf(i)])
	}
	// 严格超过保留期（1011）才清理；双方都已是墓碑，不会复活。
	got := p.Sweep(1011)
	if len(got) != n {
		t.Fatalf("到 1011 应清理 %d 条墓碑，实际 %d（保留 %d）", n, len(got), p.Len())
	}
	resurrected := 0
	for i := 0; i < n; i++ {
		key := keyOf(i)
		if r, ok := leader.Data[key]; ok && !r.Deleted {
			resurrected++
		}
		if r, ok := lagging.Data[key]; ok && !r.Deleted {
			resurrected++
		}
	}
	if resurrected != 0 {
		t.Fatalf("复活应为 0，实际 %d", resurrected)
	}
}

func keyOf(i int) string { return "k" + itoa(i) }

// countLive 返回副本中未删除的键数。
func countLive(r *Replica) int {
	n := 0
	for _, rec := range r.Data {
		if !rec.Deleted {
			n++
		}
	}
	return n
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}
