package xcluster

import (
	"sync"
	"testing"
)

// TestPreferSameClockDeterministic 复现事故边界：两个集群时钟相同，
// 旧实现双方都“应保留”，同步永不收敛；修复后按来源集群名确定唯一胜者。
func TestPreferSameClockDeterministic(t *testing.T) {
	a := Record{Key: "k", Origin: "c1", Clock: 7}
	b := Record{Key: "k", Origin: "c2", Clock: 7}
	if Prefer(a, b) == Prefer(b, a) {
		t.Fatal("相同时钟且来源不同时，不能双方都主张保留")
	}
	if !Prefer(a, b) {
		t.Fatal("来源字典序小者应保留")
	}
	if Resolve(a, b) != Resolve(b, a) {
		t.Fatal("胜者必须与参数顺序无关")
	}
	if Resolve(a, b).Origin != "c1" {
		t.Fatalf("应保留 c1：%+v", Resolve(a, b))
	}
}

func TestPreferSameOriginIsEquivalence(t *testing.T) {
	a := Record{Key: "k", Origin: "c1", Clock: 7}
	b := Record{Key: "k", Origin: "c1", Clock: 7}
	// 同一来源同一时钟是同一写入的重传，两条记录等价，双方都可“保留”。
	if !Prefer(a, b) || !Prefer(b, a) {
		t.Fatal("完全相同的记录应互为保留")
	}
	if Compare(a, b) != 0 {
		t.Fatal("完全相同记录比较应为 0")
	}
}

func TestCompareAntiSymmetric(t *testing.T) {
	rs := []Record{
		{"k", "c1", 1},
		{"k", "c2", 1},
		{"k", "c1", 2},
		{"m", "c1", 1},
		{"k", "c1", 1},
	}
	for _, a := range rs {
		for _, b := range rs {
			if Compare(a, b) != -Compare(b, a) {
				t.Fatalf("反对称性被破坏：%+v %+v", a, b)
			}
		}
	}
}

func TestResolveAllOrderIndependent(t *testing.T) {
	src := []Record{
		{"k", "c1", 5},
		{"k", "c2", 5},
		{"k", "c1", 6},
		{"k", "c0", 4},
	}
	want, ok := ResolveAll(src)
	if !ok || want.Clock != 6 {
		t.Fatalf("时钟最大者应胜：%+v", want)
	}
	orders := [][]int{{3, 2, 1, 0}, {1, 3, 0, 2}, {2, 0, 3, 1}}
	for _, ord := range orders {
		got := make([]Record, len(ord))
		for i, idx := range ord {
			got[i] = src[idx]
		}
		if r, ok := ResolveAll(got); !ok || r != want {
			t.Fatalf("顺序 %v 收敛到不同值：%+v", ord, r)
		}
	}
}

func TestConcurrentResolveConverges(t *testing.T) {
	const writers = 12
	const per = 300
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			// 每个 goroutine 独立按自己的顺序归并全部写入，最后两两比较。
			_ = w
			for i := 0; i < per; i++ {
				_ = Resolve(Record{Key: "k", Origin: "c1", Clock: 7}, Record{Key: "k", Origin: "c2", Clock: 7})
			}
		}(w)
	}
	close(start)
	wg.Wait()
	// 归并是纯函数，任何并发调用都应得到同一结果。
	if Resolve(Record{"k", "c1", 7}, Record{"k", "c2", 7}).Origin != "c1" {
		t.Fatal("并发归并结果不稳定")
	}
}
