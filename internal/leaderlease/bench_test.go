package leaderlease

import (
	"fmt"
	"testing"
)

func BenchmarkAdmitValid(b *testing.B) {
	g := NewGate(1, NewFakeClock(0))
	g.Grant(1, 0, 1_000_000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := g.Admit(500_000); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAdmitExpired(b *testing.B) {
	g := NewGate(1, NewFakeClock(0))
	g.Grant(1, 0, 1000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = g.Admit(10_000)
	}
}

func BenchmarkStoreWriteContended(b *testing.B) {
	log := NewLog()
	g := NewGate(1, NewFakeClock(0))
	g.Grant(1, 0, 1_000_000_000)
	st := NewStore(g, log)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			key := fmt.Sprintf("k-%d", i)
			i++
			if _, err := st.Write(key, []byte("v")); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkSnapshot(b *testing.B) {
	g := NewGate(1, NewFakeClock(0))
	g.Grant(1, 0, 1_000_000)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = g.Snapshot()
	}
}
