package leaseread

import (
	"testing"
	"time"
)

// incidentN 是事故规模：300 次读到已删除键。
const incidentN = 300

// incidentDeadlineNS 是事故租约的截止时刻（纳秒刻度，仅用于确定性推演）。
const incidentDeadlineNS int64 = 1_000_000_000

// buggyGate 原样复现事故代码的有效期口径：在严格截止之外再给
// “最后 1 毫秒”宽限——now 不晚于 until+1ms 都算本地可读。
// 这类 now <= until + 1ms / nowMS+1 < UntilMS 的余量写法，
// 会让业务在截止边界窗口继续拿到缓存旧值。
func buggyGate(untilNS, nowNS int64) bool {
	const slackNS = int64(time.Millisecond)
	return nowNS <= untilNS+slackNS
}

// buggyCache 是事故版本的最小本地缓存：只认宽松闸门，
// 没有删除失效，也没有版本裁决；闸门放行就直接返回缓存值。
type buggyCache struct {
	until map[string]int64
	value map[string]string
}

func newBuggyCache() *buggyCache {
	return &buggyCache{until: make(map[string]int64), value: make(map[string]string)}
}

func (b *buggyCache) put(key, value string, untilNS int64) {
	b.until[key] = untilNS
	b.value[key] = value
}

// get 返回宽松闸门下的本地值；闸门关闭时模拟事故版本“过期才回源”，
// 本基线只统计本地路径返回的旧值。
func (b *buggyCache) get(key string, nowNS int64) (string, bool) {
	if buggyGate(b.until[key], nowNS) {
		return b.value[key], true
	}
	return "", false
}

// TestIncidentBaselineBuggyGateResurrects300 先证明事故口径本身有检出能力：
// 300 个键在截止前 1ms 被权威侧删除，而 300 次读恰好打在“正好截止”
// （剩 0）的边界上，宽松 +1ms 闸门全部放行，300 次都返回已删旧值。
func TestIncidentBaselineBuggyGateResurrects300(t *testing.T) {
	bc := newBuggyCache()
	src := newMemSource()
	for i := 0; i < incidentN; i++ {
		key := lrKey(i)
		bc.put(key, "old-"+key, incidentDeadlineNS)
		src.Put(key, "old-"+key, 1)
	}

	// 删除在有效期最后 1 毫秒窗口内到达权威侧（时间轴 D-1ms）。
	for i := 0; i < incidentN; i++ {
		src.Delete(lrKey(i), 10)
	}

	// 300 次事故读发生在精确截止点 D（严格口径下剩余 0、必须过期）。
	readAt := incidentDeadlineNS
	resurrected := 0
	for i := 0; i < incidentN; i++ {
		key := lrKey(i)
		v, local := bc.get(key, readAt)
		if !local || v == "" {
			continue
		}
		_, _, deleted, err := src.Load(key)
		if err != nil {
			t.Fatal(err)
		}
		if deleted {
			resurrected++
		}
	}
	if resurrected != incidentN {
		t.Fatalf("事故基线应复现 %d 次已删数据读取，实际 %d", incidentN, resurrected)
	}
	t.Logf("事故基线复现：宽松 +1ms 闸门在剩 0 边界放行 %d/%d 次，已删数据复活", resurrected, incidentN)
}

// TestAcceptance300DeletedReadsZero 是修复后的主验收：
// 同一时间轴、同一 300 键规模，精确边界上本地闸门全部关闭、
// 全部回源，权威删除被裁决为墓碑；读到已删数据为 0，且没有一次
// 走本地读路径。第二轮经本地墓碑读取仍然为 0。
func TestAcceptance300DeletedReadsZero(t *testing.T) {
	src := newMemSource()
	fc := NewFixedClock(incidentDeadlineNS) // 时钟钉在精确边界
	c := NewLocalCache(src, WithClock(fc))

	for i := 0; i < incidentN; i++ {
		key := lrKey(i)
		if !c.PutAt(key, "old-"+key, 1, incidentDeadlineNS) {
			t.Fatalf("seed %s 被拒绝", key)
		}
		src.Put(key, "old-"+key, 1)
	}
	for i := 0; i < incidentN; i++ {
		src.Delete(lrKey(i), 10)
	}

	stale := 0
	localPath := 0
	deletedSeen := 0
	for i := 0; i < incidentN; i++ {
		key := lrKey(i)
		// 闸门层：剩 0 必须关闭。
		if _, _, ok := c.LocalReadAt(key, incidentDeadlineNS); ok {
			t.Fatalf("键 %s 在有效期剩 0 的边界仍走本地读", key)
		}
		r, err := c.ReadAt(key, incidentDeadlineNS)
		if err != nil {
			t.Fatalf("ReadAt(%s): %v", key, err)
		}
		if r.Local {
			localPath++
		}
		if r.Deleted {
			deletedSeen++
		}
		if r.Value != "" {
			stale++
		}
	}

	if stale != 0 {
		t.Fatalf("读到已删数据 %d 次，验收要求为 0", stale)
	}
	if localPath != 0 {
		t.Fatalf("有效期一过仍有 %d 次走本地读，验收要求为 0", localPath)
	}
	if deletedSeen != incidentN {
		t.Fatalf("删除态观测数 %d/%d", deletedSeen, incidentN)
	}
	if got := c.Stats().SourceReads; got != incidentN {
		t.Fatalf("回源次数 %d，want %d", got, incidentN)
	}
	t.Logf("验收主场景：300 次边界读 -> 本地路径 %d、回源 %d、删除态 %d、已删旧值 %d",
		localPath, c.Stats().SourceReads, deletedSeen, stale)

	// 第二轮（边界之后 1ns）：本地墓碑生效，依旧零复活。
	secondStale := 0
	for i := 0; i < incidentN; i++ {
		r, err := c.ReadAt(lrKey(i), incidentDeadlineNS+1)
		if err != nil {
			t.Fatal(err)
		}
		if r.Value != "" || !r.Deleted {
			secondStale++
		}
	}
	if secondStale != 0 {
		t.Fatalf("墓碑后第二轮出现 %d 次已删数据", secondStale)
	}
}

// TestAcceptanceDeleteInvalidationInsideLastMillisecond 覆盖删除通知
// 提前到达的路径：即使读时刻仍在严格有效期内（最后 1ms 窗口），
// 只要本地应用了删除失效/墓碑，就绝不返回旧值。
func TestAcceptanceDeleteInvalidationInsideLastMillisecond(t *testing.T) {
	src := newMemSource()
	fc := NewFixedClock(0)
	c := NewLocalCache(src, WithClock(fc))
	const D = incidentDeadlineNS
	lastMS := D - int64(time.Millisecond)

	for i := 0; i < incidentN; i++ {
		c.PutAt(lrKey(i), "old-"+lrKey(i), 1, D)
	}
	// 删除失效在最后 1ms 窗口内逐键到达（版本 10）。
	for i := 0; i < incidentN; i++ {
		c.DeleteAt(lrKey(i), 10, lastMS)
	}

	bad := 0
	probeNow := []int64{lastMS, D - int64(time.Millisecond)/2, D - 1}
	for i := 0; i < incidentN; i++ {
		key := lrKey(i)
		for _, now := range probeNow {
			r, err := c.ReadAt(key, now)
			if err != nil {
				t.Fatal(err)
			}
			if r.Value != "" || !r.Deleted {
				bad++
			}
		}
	}
	if bad != 0 {
		t.Fatalf("最后 1ms 窗口内 %d 次读到已删旧值，要求为 0", bad)
	}
	t.Logf("删除失效路径：%d 键 × %d 个窗口时刻全部返回删除态，0 次旧值", incidentN, len(probeNow))
}

// TestTombstoneVersionGateBlocksStaleSource 验证版本闸：墓碑保留期过期后
// 回源，若滞后源返回同版本或更旧的 live 值，不得覆盖更高版本墓碑。
func TestTombstoneVersionGateBlocksStaleSource(t *testing.T) {
	src := newMemSource() // 源侧是滞后副本：仍持有 v1 旧值
	src.Put("k", "stale-v1", 1)

	c := NewLocalCache(src, WithTombstoneTTL(100))
	c.PutAt("k", "cached-v1", 1, 1000)
	c.DeleteAt("k", 2, 900) // 墓碑 v2，保留到 1000

	if r, err := c.ReadAt("k", 950); err != nil || !r.Deleted || r.Value != "" {
		t.Fatalf("墓碑保留期内应直接返回删除态，got %+v err=%v", r, err)
	}
	// now=1000 墓碑恰好过保留期；回源拿到滞后的 v1。
	r, err := c.ReadAt("k", 1000)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Deleted || r.Value != "" || r.Version != 2 {
		t.Fatalf("滞后源旧值不得覆盖 v2 墓碑，got %+v", r)
	}

	// 权威源随后确认删除（v2 墓碑），再次读取仍为删除态。
	src.Delete("k", 2)
	r, err = c.ReadAt("k", 1001)
	if err != nil || !r.Deleted || r.Value != "" {
		t.Fatalf("权威删除后应稳定删除态，got %+v err=%v", r, err)
	}
}

// TestNewerWriteCanReplaceTombstone 验证删除后键以更高版本重建可以正常
// 重新缓存（删除不是永久拒绝，版本规则保持单调）。
func TestNewerWriteCanReplaceTombstone(t *testing.T) {
	c := NewLocalCache(newMemSource())
	c.DeleteAt("k", 5, 0)
	if c.PutAt("k", "reborn-v6", 6, 10_000) != true {
		t.Fatal("更高版本的重建写入应被接受")
	}
	if v, _, ok := c.LocalReadAt("k", 1); !ok || v != "reborn-v6" {
		t.Fatalf("重建后应读到新值，got %q ok=%v", v, ok)
	}
	// 同版本/低版本 live 写入不能覆盖墓碑。
	c.DeleteAt("k", 6, 20_000)
	if c.PutAt("k", "old-v6", 6, 30_000) {
		t.Fatal("同版本 live 写入在删除优先规则下应被拒绝")
	}
	if _, _, ok := c.LocalReadAt("k", 21_000); ok {
		t.Fatal("同版本删除后不应命中 live 槽位")
	}
}

// TestInvalidateEvictsSlot 验证 Invalidate 硬淘汰后下一次读必然回源。
func TestInvalidateEvictsSlot(t *testing.T) {
	src := newMemSource()
	src.Put("k", "from-source", 3)
	c := NewLocalCache(src)
	c.PutAt("k", "cached", 1, 10_000_000_000)
	c.Invalidate("k")
	if c.Len() != 0 {
		t.Fatalf("Invalidate 后槽位应清空，Len=%d", c.Len())
	}
	r, err := c.ReadAt("k", 1) // now 远小于原截止，但槽位已不存在
	if err != nil {
		t.Fatal(err)
	}
	if r.Local || r.Value != "from-source" || r.Version != 3 {
		t.Fatalf("淘汰后应回源取权威值，got %+v", r)
	}
}
