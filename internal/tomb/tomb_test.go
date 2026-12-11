package tomb

import "testing"

func TestTomb(t *testing.T) {
	a := Record{Key: "k", Version: 2}
	b := Record{Key: "k", Version: 3, Deleted: true}
	if !Merge(a, b).Deleted {
		t.Fatal("版本大者应胜")
	}
	c := Record{Key: "k", Version: 3}
	if !Merge(c, b).Deleted {
		t.Fatal("同版本删除应优先")
	}
	if !Purgeable(b, 13, 10) {
		t.Fatal("过保留期应可清理")
	}
	if Purgeable(c, 13, 10) {
		t.Fatal("非墓碑不应清理")
	}
}

// 保留期锚点是 AtMs 而不是 Version：高版本号的墓碑同样要等满保留期。
func TestPurgeableAnchorsAtWriteTimeNotVersion(t *testing.T) {
	r := Record{Key: "k", Deleted: true, Version: 1_000_000, AtMs: 500}
	if Purgeable(r, 505, 10) {
		t.Fatal("版本号大不代表墓碑已到期")
	}
	if !Purgeable(r, 511, 10) {
		t.Fatal("超过保留期应可清理")
	}
}

// 保留期恰好到期这一边界：年龄 == retain 仍不可清理，严格超过才清理。
func TestPurgeableBoundaryExact(t *testing.T) {
	r := Record{Key: "k", Deleted: true, Version: 1, AtMs: 100}
	for _, now := range []int{100, 101, 109, 110} {
		if Purgeable(r, now, 10) {
			t.Fatalf("now=%d 年龄=%d 未严格超过保留期 10，不应清理", now, now-r.AtMs)
		}
	}
	if !Purgeable(r, 111, 10) {
		t.Fatal("now=111 年龄=11 已超过保留期，应可清理")
	}
	// 保留期非正时禁用清理，任何年龄都不清。
	for _, retain := range []int{0, -1} {
		if Purgeable(r, 1_000_000, retain) {
			t.Fatalf("retain=%d 应禁用清理", retain)
		}
	}
}

func TestPurgeWatermark(t *testing.T) {
	if PurgeWatermark(100, 10) != 90 {
		t.Fatalf("水位应为 90：%d", PurgeWatermark(100, 10))
	}
	if PurgeWatermark(100, 0) != 0 || PurgeWatermark(100, -1) != 0 {
		t.Fatal("禁用清理时水位应为 0")
	}
	if PurgeWatermark(5, 10) != -5 {
		t.Fatalf("now 小于保留期时水位为负：%d", PurgeWatermark(5, 10))
	}
}

func TestPurgerKeepsUntilExpiry(t *testing.T) {
	p := NewPurger(10)
	p.Put(Record{Key: "a", Deleted: true, Version: 1, AtMs: 100})
	p.Put(Record{Key: "b", Deleted: true, Version: 1, AtMs: 105})

	if got := p.SweepBatch(110, 0); len(got) != 0 {
		t.Fatalf("恰到期不应清理：%+v", got)
	}
	if p.Len() != 2 {
		t.Fatalf("应保留 2 条：%d", p.Len())
	}
	// a 到期于 110，严格超过后（111）才清；b 还在保留期内。
	got := p.SweepBatch(111, 0)
	if len(got) != 1 || got[0].Key != "a" {
		t.Fatalf("只应清理 a：%+v", got)
	}
	if _, ok := p.Lookup("b"); !ok {
		t.Fatal("b 应仍在保留")
	}
	if got := p.SweepBatch(116, 0); len(got) != 1 || got[0].Key != "b" {
		t.Fatalf("b 到 116 才过保留期：%+v", got)
	}
	if p.Len() != 0 {
		t.Fatalf("应已清空：%d", p.Len())
	}
}

// 更高版本的非墓碑写入合法复活键，并从待清理集合移除。
func TestPurgerOverwriteWithLiveValue(t *testing.T) {
	p := NewPurger(10)
	p.Put(Record{Key: "k", Deleted: true, Version: 5, AtMs: 100})
	p.Put(Record{Key: "k", Version: 6})
	if p.Len() != 0 {
		t.Fatal("活值覆盖后不应再是墓碑")
	}
	if got := p.SweepBatch(1000, 0); len(got) != 0 {
		t.Fatalf("活值不应被清理：%+v", got)
	}
}

// 旧墓碑被新墓碑覆盖后，旧到期条目必须失效，不能提前清掉新墓碑。
func TestPurgerStaleExpiryEntry(t *testing.T) {
	p := NewPurger(10)
	p.Put(Record{Key: "k", Deleted: true, Version: 1, AtMs: 0})
	p.Put(Record{Key: "k", Deleted: true, Version: 2, AtMs: 100})
	if got := p.SweepBatch(5, 0); len(got) != 0 {
		t.Fatalf("旧条目不应清掉新墓碑：%+v", got)
	}
	if got := p.SweepBatch(111, 0); len(got) != 1 || got[0].Version != 2 {
		t.Fatalf("应清理新墓碑：%+v", got)
	}
}
