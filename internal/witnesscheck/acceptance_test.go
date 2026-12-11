package witnesscheck

import (
	"testing"
	"time"
)

func TestBoundaryMatrixGate(t *testing.T) {
	rows, failures := boundaryMatrix(4)
	// 25 个有效 (n, q 位置) × 旁听 0..4 = 125，外加题面精确边界 1 行。
	if rows != 126 {
		t.Fatalf("矩阵行数=%d，want 126", rows)
	}
	if len(failures) != 0 {
		t.Fatalf("边界矩阵出现失败：%v", failures)
	}
}

func TestPercentile(t *testing.T) {
	// percentile 采用 floor((n-1)*q) 的最近秩取法。
	s := []int64{10, 20, 30, 40, 50, 60, 70, 80, 90, 100}
	if got := percentile(s, 0.5); got != 50 { // idx=4
		t.Fatalf("p50=%d want 50", got)
	}
	if got := percentile(s, 0.99); got != 90 { // idx=floor(9*0.99)=8
		t.Fatalf("p99=%d want 90", got)
	}
	if got := percentile(s, 1.0); got != 100 { // idx=9，即最大值
		t.Fatalf("p100=%d want 100", got)
	}
	if got := percentile(nil, 0.99); got != 0 {
		t.Fatalf("空样本百分位应为 0，实际 %d", got)
	}
}

// 默认配置必须与题面规模一致，防止验收参数被无意改小而放松门禁。
func TestDefaultConfigMatchesAcceptanceSpec(t *testing.T) {
	c := DefaultConfig()
	if c.Writes != 300 || c.MemoryLimitBytes != 8<<20 ||
		LatencyLimit != 50*time.Microsecond || MemoryLimit != 8<<20 {
		t.Fatalf("默认验收参数偏离题面：%+v latency=%v mem=%d", c, LatencyLimit, MemoryLimit)
	}
}
