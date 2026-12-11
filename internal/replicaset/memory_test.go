//go:build linux && !race

package replicaset

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"gostore/internal/quorum"
)

// vmHWM 返回本进程常驻内存峰值（字节），读不到返回 0。
func vmHWM(t *testing.T) int64 {
	t.Helper()
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "VmHWM:") {
			continue
		}
		f := strings.Fields(line)
		if len(f) != 3 {
			return 0
		}
		kb, err := strconv.ParseInt(f[1], 10, 64)
		if err != nil {
			return 0
		}
		return kb * 1024
	}
	return 0
}

// 验收项：常驻内存 8MB 以内。跑满 1200 次写与 1200 次读后检查
// 进程常驻峰值。Go 测试进程自身基线约 2–4MB，本模型只分配
// 每副本一个 8 字节计数器，读数应基本不涨。
func TestResidentMemoryUnder8MB(t *testing.T) {
	const memLimit = 8 << 20
	before := vmHWM(t)

	c, err := New(quorum.Config{Nodes: 5, W: 3, R: 3})
	if err != nil {
		t.Fatal(err)
	}
	for v := uint64(1); v <= 1200; v++ {
		c.Write(v)
		if got := c.Read(); got != v {
			t.Fatalf("写 %d 后读到 %d", v, got)
		}
	}

	after := vmHWM(t)
	if after > memLimit {
		t.Fatalf("常驻峰值 %d 字节超过 8MB", after)
	}
	t.Logf("VmHWM before=%dKB after=%dKB（限额 8192KB）", before/1024, after/1024)
}
