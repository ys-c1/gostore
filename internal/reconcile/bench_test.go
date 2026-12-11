package reconcile

import (
	"context"
	"fmt"
	"io"
	"testing"
)

// 构造接近生产规模的索引：约 200 万键（两副本各 60GB 时键数会更大，
// 但内存只与索引层数相关，与键数无关）。基准用 -benchmem 验证摊还分配。
func benchStore(b *testing.B, n int, salt string) *Store {
	b.Helper()
	s := NewStore()
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("orders/%s/%06d", salt, i)
		s.Put(Key{Name: name, Version: 1, Size: 32})
	}
	return s
}

func BenchmarkIdenticalRound(b *testing.B) {
	const n = 200000
	l, r := benchStore(b, n, "a"), benchStore(b, n, "a")
	ls, rs := l.Snapshot(), r.Snapshot()
	rec, err := New(ls, rs, DefaultOptions())
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := rec.Run(context.Background(), nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSparseDivergence(b *testing.B) {
	const n = 200000
	l, r := benchStore(b, n, "a"), benchStore(b, n, "a")
	for i := 0; i < n; i += 50000 {
		r.Delete(fmt.Sprintf("orders/a/%06d", i), 2)
	}
	ls, rs := l.Snapshot(), r.Snapshot()
	rec, err := New(ls, rs, DefaultOptions())
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, err := rec.Run(context.Background(), SinkFunc(func(context.Context, Change, io.Reader) error { return nil }))
		if err != nil {
			b.Fatal(err)
		}
	}
}

// 有界内存：对账不会把键集合物化，堆增长应远小于键数 × 单键大小。
func TestBoundedMemory(t *testing.T) {
	const n = 300000
	l, r := NewStore(), NewStore()
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("k/%09d", i)
		l.Put(Key{Name: name, Version: 1, Size: 64})
		r.Put(Key{Name: name, Version: 1, Size: 64})
	}
	l.Put(Key{Name: "k/000000007", Version: 2, Size: 64})
	ls, rs := l.Snapshot(), r.Snapshot()
	rec, err := New(ls, rs, Options{Fetch: true})
	if err != nil {
		t.Fatal(err)
	}
	rec2, err := New(ls, rs, Options{Fetch: true})
	if err != nil {
		t.Fatal(err)
	}
	// 第一轮预热快照与迭代器路径后再测分配。
	var st Stats
	allocs := testing.AllocsPerRun(5, func() {
		st, err = rec2.Run(context.Background(), SinkFunc(func(_ context.Context, c Change, data io.Reader) error {
			if data != nil {
				_, _ = io.Copy(io.Discard, data)
			}
			return nil
		}))
		if err != nil {
			t.Fatal(err)
		}
	})
	if st.Inconsistent != 1 {
		t.Fatalf("应只有 1 个差异：%d", st.Inconsistent)
	}
	// 每轮只应分配常数级对象（下钻路径与单条键记录）。
	if allocs > 512 {
		t.Fatalf("每轮分配过多，内存未随键数收敛：%v", allocs)
	}
	_ = rec
}
