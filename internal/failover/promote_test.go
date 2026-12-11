package failover

import "testing"

func TestCanPromoteZeroLossGate(t *testing.T) {
	cases := []struct {
		name          string
		applied       uint64
		committed     uint64
		contiguous    bool
		checksumMatch bool
		allow         bool
		missing       uint64
	}{
		{"完全追平且校验通过", 12000, 12000, true, true, true, 0},
		{"尾部落后 300（事故情形）", 11700, 12000, true, true, false, 300},
		{"未追平", 9000, 12000, true, true, false, 3000},
		{"序号有空洞", 12000, 12000, false, true, false, 0},
		{"校验和不一致", 12000, 12000, true, false, false, 0},
		{"候选超前（异常）", 13000, 12000, true, true, true, 0}, // applied>=committed 视为可提升，由上游日志约束保证不会发生
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := CanPromote(tc.applied, tc.committed, tc.contiguous, tc.checksumMatch)
			if d.Allow != tc.allow {
				t.Fatalf("Allow=%v want %v reason=%s", d.Allow, tc.allow, d.Reason)
			}
			if d.Missing != tc.missing {
				t.Fatalf("Missing=%d want %d", d.Missing, tc.missing)
			}
		})
	}
}
