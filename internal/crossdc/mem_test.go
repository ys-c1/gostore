//go:build linux

package crossdc

import "testing"

// TestReadProcessRSSPositive 证明内存度量路径在本机确实读到了
// /proc/self/status（防止读取失败返回 0 时内存验收静默通过）。
func TestReadProcessRSSPositive(t *testing.T) {
	rss, hwm := ReadProcessRSS()
	if rss <= 0 || hwm <= 0 {
		t.Fatalf("ReadProcessRSS 未读到有效内存：rss=%d hwm=%d", rss, hwm)
	}
	t.Logf("process RSS=%d KiB HWM=%d KiB", rss/1024, hwm/1024)
}
