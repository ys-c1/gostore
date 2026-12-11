package conflict

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

// TestResolveIncident 复现事故：两个地域时钟相同、节点号也相同（都从 1 开始）。
// 旧实现下胜者取决于参数顺序，两个副本收敛到不同值；修复后必须唯一确定。
func TestResolveIncident(t *testing.T) {
	a := Version{Key: "k", Value: "region-a-0", Clock: 42, Node: 1}
	b := Version{Key: "k", Value: "region-b-0", Clock: 42, Node: 1}
	if got := Resolve(a, b); got != Resolve(b, a) {
		t.Fatalf("相同时钟+相同节点号时胜者必须与顺序无关：%q vs %q", got.Value, Resolve(b, a).Value)
	}
	if got := Resolve(a, b); got.Value != "region-a-0" {
		t.Fatalf("内容兜底应取字典序小者：%q", got.Value)
	}
	// 时钟不同仍是时钟大者胜。
	c := Version{Key: "k", Value: "z", Clock: 43, Node: 1}
	if Resolve(a, c).Value != "z" || Resolve(c, a).Value != "z" {
		t.Fatal("时钟大者应胜且与顺序无关")
	}
	// 时钟相同、节点号不同仍是节点号小者胜。
	d := Version{Key: "k", Value: "y", Clock: 42, Node: 0}
	if Resolve(a, d).Value != "y" || Resolve(d, a).Value != "y" {
		t.Fatal("同时钟节点号小者应胜且与顺序无关")
	}
}

func TestCompareTotalOrder(t *testing.T) {
	vs := []Version{
		{Key: "k", Value: "a", Clock: 1, Node: 1},
		{Key: "k", Value: "b", Clock: 1, Node: 1},
		{Key: "k", Value: "a", Clock: 1, Node: 2},
		{Key: "k", Value: "a", Clock: 2, Node: 999},
		{Key: "k", Value: "a", Clock: 0, Node: 1},
	}
	for _, a := range vs {
		for _, b := range vs {
			if Compare(a, b) != -Compare(b, a) {
				t.Fatalf("反对称性被破坏：%+v %+v", a, b)
			}
			if Compare(a, b) == 0 && a != b {
				t.Fatalf("不同版本不应比较为相等：%+v %+v", a, b)
			}
		}
	}
	// 传递性（抽样全组合）。
	for _, a := range vs {
		for _, b := range vs {
			for _, c := range vs {
				if Compare(a, b) >= 0 && Compare(b, c) >= 0 && Compare(a, c) < 0 {
					t.Fatalf("传递性被破坏：%+v %+v %+v", a, b, c)
				}
			}
		}
	}
}

func TestResolveAllOrderIndependence(t *testing.T) {
	base := []Version{
		{"k", "v0", 7, 1},
		{"k", "v1", 7, 1},
		{"k", "v2", 7, 2},
		{"k", "v3", 6, 0},
		{"k", "v4", 8, 3},
	}
	want, ok := ResolveAll(base)
	if !ok || want.Value != "v4" {
		t.Fatalf("时钟最大者应胜：%+v", want)
	}
	orders := [][]int{
		{4, 3, 2, 1, 0},
		{2, 0, 4, 1, 3},
		{1, 4, 3, 0, 2},
		{0, 1, 2, 3, 4},
	}
	for _, perm := range orders {
		got, ok := ResolveAll(permute(base, perm))
		if !ok || got != want {
			t.Fatalf("到达顺序 %v 得到不同胜者：%+v", perm, got)
		}
	}
	if _, ok := ResolveAll(nil); ok {
		t.Fatal("空输入应返回 false")
	}
}

func permute(vs []Version, order []int) []Version {
	out := make([]Version, len(order))
	for i, idx := range order {
		out[i] = vs[idx]
	}
	return out
}

func TestConflictedExact(t *testing.T) {
	a := Version{Key: "k", Value: "a", Clock: 5, Node: 1}
	if !Conflicted(a, Version{Key: "k", Value: "b", Clock: 5, Node: 1}) {
		t.Fatal("同键同时钟不同值应冲突")
	}
	if !Conflicted(a, Version{Key: "k", Value: "b", Clock: 5, Node: 9}) {
		t.Fatal("冲突判定不应依赖节点号")
	}
	if Conflicted(a, Version{Key: "k", Value: "a", Clock: 5, Node: 9}) {
		t.Fatal("同值不应冲突")
	}
	if Conflicted(a, Version{Key: "k", Value: "b", Clock: 6, Node: 1}) {
		t.Fatal("不同时钟不应冲突")
	}
	if Conflicted(a, Version{Key: "x", Value: "b", Clock: 5, Node: 1}) {
		t.Fatal("不同键不应冲突")
	}
	if !Conflicted(a, Version{Key: "k", Value: "b", Clock: 5, Node: 1}) {
		t.Fatal("参数顺序不应影响冲突判定")
	}
	if !Conflicted(Version{Key: "k", Value: "b", Clock: 5, Node: 1}, a) {
		t.Fatal("交换参数顺序不应影响冲突判定")
	}
}

func TestStoreConvergesUnderConcurrency(t *testing.T) {
	const writers = 16
	const per = 400
	const replicas = 3

	// 同一批 6400 次写入（相同时钟、相同节点号），三个副本以不同到达顺序并发接收。
	total := writers * per
	items := make([]Version, total)
	for i := range items {
		items[i] = Version{
			Key:   "k",
			Value: fmt.Sprintf("w%02d-%04d", i/per, i%per),
			Clock: 10,
			Node:  1,
		}
	}

	stores := []*Store{NewStore(), NewStore(), NewStore()}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for r, s := range stores {
		perm := rand.New(rand.NewSource(int64(r) + 1)).Perm(total)
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(s *Store, perm []int, w int) {
				defer wg.Done()
				<-start
				for idx := w; idx < total; idx += writers {
					s.Put(items[perm[idx]])
				}
			}(s, perm, w)
		}
	}
	close(start)
	wg.Wait()

	want, ok := stores[0].Get("k")
	if !ok {
		t.Fatal("应有值")
	}
	for i, s := range stores[1:] {
		if got, ok := s.Get("k"); !ok || got != want {
			t.Fatalf("副本 %d 未收敛：%+v vs %+v", i+1, got, want)
		}
	}
	// 再以反序重放同样的版本集合，结果必须一致。
	replay := NewStore()
	for i := total - 1; i >= 0; i-- {
		replay.Put(items[i])
	}
	if got, _ := replay.Get("k"); got != want {
		t.Fatalf("反序重放收敛到不同值：%+v vs %+v", got, want)
	}
}

func TestStoreBoundedRejectsNewKeys(t *testing.T) {
	s := NewBoundedStore(4)
	for i := 0; i < 4; i++ {
		if _, ok := s.Put(Version{Key: fmt.Sprintf("k%d", i), Value: "v", Clock: i}); !ok {
			t.Fatalf("容量内应接纳键 k%d", i)
		}
	}
	if _, ok := s.Put(Version{Key: "k-extra", Value: "v", Clock: 99}); ok {
		t.Fatal("容量满时新键应被拒绝")
	}
	// 已有键仍可归并。
	if w, ok := s.Put(Version{Key: "k0", Value: "v2", Clock: 100}); !ok || w.Clock != 100 {
		t.Fatal("已有键应继续接纳归并")
	}
	if s.Len() != 4 || s.Rejected() != 1 {
		t.Fatalf("容量统计不对：len=%d rejected=%d", s.Len(), s.Rejected())
	}
}

func TestAcceptanceCriteria(t *testing.T) {
	cfg := DefaultAcceptanceConfig()
	cfg.CheckMemory = false
	cfg.BoundaryRounds = 8
	cfg.Orders = 6
	rep := RunAcceptance(cfg)
	for _, c := range rep.Checks {
		t.Logf("[%s] %s :: %s", mark(c.OK), c.Name, c.Detail)
		if !c.OK {
			t.Errorf("验收项失败：%s -> %s", c.Name, c.Detail)
		}
	}
	if !rep.Pass {
		t.Fatal("验收编排报告未全部通过")
	}
}

func TestBaselineReproducesIncident(t *testing.T) {
	cfg := DefaultAcceptanceConfig()
	vers := incidentVersions(cfg)
	b := RunBaselineIncident(vers, cfg.Reads)
	if !b.Diverged {
		t.Fatal("旧规则应按到达顺序收敛到不同值")
	}
	if b.ReadMismatches != cfg.Reads {
		t.Fatalf("旧规则下 %d 次读应全部不一致，实际 %d", cfg.Reads, b.ReadMismatches)
	}
}

func mark(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}
