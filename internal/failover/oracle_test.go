package failover

import (
	"math/rand"
	"testing"
)

// TestCanPromoteRandomOracle 对拍 CanPromote 与独立参考条件，
// 覆盖随机序号差与布尔闸门组合。
func TestCanPromoteRandomOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(2026))
	for i := 0; i < 10000; i++ {
		applied := uint64(rng.Intn(5000))
		committed := uint64(rng.Intn(5000))
		contiguous := rng.Intn(2) == 0
		checksumMatch := rng.Intn(2) == 0

		d := CanPromote(applied, committed, contiguous, checksumMatch)
		wantAllow := applied >= committed && contiguous && checksumMatch
		if d.Allow != wantAllow {
			t.Fatalf("case %d: CanPromote(%d,%d,%v,%v)=%v want %v reason=%s",
				i, applied, committed, contiguous, checksumMatch, d.Allow, wantAllow, d.Reason)
		}
		var wantMissing uint64
		if committed > applied {
			wantMissing = committed - applied
		}
		if d.Missing != wantMissing {
			t.Fatalf("case %d: Missing=%d want %d", i, d.Missing, wantMissing)
		}
	}
}
