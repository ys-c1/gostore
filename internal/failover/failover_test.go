package failover

import "testing"

func TestFailover(t *testing.T) {
	h := Health{ID: 1, Failed: true, Since: 0}
	if !Switch(h, 100, 50) {
		t.Fatal("超阈值应切换")
	}
	if Switch(h, 10, 50) {
		t.Fatal("未超阈值不应切换")
	}
	if Failback(h) {
		t.Fatal("故障节点不应切回")
	}
	if !Failback(Health{ID: 1}) {
		t.Fatal("健康节点应可切回")
	}
}
