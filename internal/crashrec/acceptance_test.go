package crashrec

import (
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// 本文件把题面验收口径固化为可重复执行的测试（题面：崩溃恢复把未提交的
// 1200 条日志当作已提交保留，重启后读到不存在的数据）：
//
//	Gate1 只保留到最后一个已提交索引（1000 已提交前缀 + 1200 未提交事故尾）
//	Gate2 多余条目为 0（物理截断 + 重启后重扫 + 数据对账）
//	Gate3 恢复耗时 2 秒以内（事故量与 5 万尾的压力量都硬门）
//	Gate4 常驻内存 16MB 以内（流式有界 + 进程 RSS/HWM 证据；硬 RSS 门在 cmd/crashrecverify）
//	Gate5 并发恢复观测到的索引一致（32 路 single-flight + 16 路直接恢复）
//	Gate6 全部未提交边界不退化（1200 全未提交、空日志、5 万全未提交）

const (
	gateCommittedPrefix = 1000
	gateUncommittedTail = 1200 // 题面事故量
	gateRecoveryBudget  = 2 * time.Second
	gateMemoryMiB       = 16
)

// procRSS 返回 /proc/self/status 中的 VmRSS 与 VmHWM（字节）；非 Linux 返回 0。
func procRSS() (rss, hwm int64) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kb := parseInt64(fields[1])
		switch fields[0] {
		case "VmRSS:":
			rss = kb * 1024
		case "VmHWM:":
			hwm = kb * 1024
		}
	}
	return rss, hwm
}

func parseInt64(s string) int64 {
	var v int64
	for _, c := range s {
		if c < '0' || c > '9' {
			break
		}
		v = v*10 + int64(c-'0')
	}
	return v
}

func logRSS(t *testing.T, label string) {
	t.Helper()
	rss, hwm := procRSS()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("%s：VmRSS=%.2f MiB VmHWM=%.2f MiB HeapAlloc=%.2f MiB Sys=%.2f MiB",
		label, float64(rss)/(1<<20), float64(hwm)/(1<<20),
		float64(ms.HeapAlloc)/(1<<20), float64(ms.Sys)/(1<<20))
}

// Gate1+Gate2：事故复现与修复验证。
func TestAcceptance_Gate1_Gate2_OnlyCommittedPrefix_ZeroExcess(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, gateCommittedPrefix, gateUncommittedTail, 64)

	// 先用既有纯函数在完整条目集上复核判定规则（事故形态的内存模型）。
	pre, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	es := entriesOf(pre)
	if got := Keep(es); got != gateCommittedPrefix {
		t.Fatalf("Keep 应定位最后已提交索引 %d，got %d", gateCommittedPrefix, got)
	}
	if got := TruncateTail(es); got != gateUncommittedTail {
		t.Fatalf("TruncateTail 应计出 %d 条多余条目，got %d", gateUncommittedTail, got)
	}

	rep, err := RecoverDir(dir)
	if err != nil {
		t.Fatalf("RecoverDir: %v", err)
	}
	t.Logf("恢复报告：LastCommitted=%d Kept=%d Dropped=%d Torn=%v before=%dB cut=%dB elapsed=%s",
		rep.LastCommitted, rep.KeptFrames, rep.DroppedFrames, rep.TornTail,
		rep.FileBytesBefore, rep.CutBytes, rep.Elapsed)

	if rep.LastCommitted != gateCommittedPrefix {
		t.Fatalf("Gate1 失败：只应保留到最后已提交索引 %d，got %d",
			gateCommittedPrefix, rep.LastCommitted)
	}
	if rep.DroppedFrames != gateUncommittedTail {
		t.Fatalf("Gate2 失败：应丢弃 %d 条未提交，got %d", gateUncommittedTail, rep.DroppedFrames)
	}
	if rep.KeptFrames != gateCommittedPrefix {
		t.Fatalf("保留帧数应为 %d，got %d", gateCommittedPrefix, rep.KeptFrames)
	}

	// “重启”：重新打开目录读取，多余条目必须为 0，且未提交数据不可见。
	post, err := ReadAll(dir)
	if err != nil {
		t.Fatalf("重启后读取: %v", err)
	}
	if len(post) != gateCommittedPrefix {
		t.Fatalf("Gate2 失败：重启后条目数=%d，多余条目=%d（要求 0）",
			len(post), len(post)-gateCommittedPrefix)
	}
	visible := make(map[string][]byte, gateCommittedPrefix)
	for _, r := range post {
		if !r.Entry.Committed {
			t.Fatalf("重启后存在未提交条目 index=%d（事故复发）", r.Entry.Index)
		}
		if r.Entry.Index > gateCommittedPrefix {
			t.Fatalf("重启后存在越界索引 %d", r.Entry.Index)
		}
		visible[r.Key] = r.Value
	}
	for i := 1; i <= gateCommittedPrefix; i++ {
		got, ok := visible[expectedKey(i)]
		if !ok {
			t.Fatalf("已提交数据 index=%d 重启后丢失", i)
		}
		if string(got) != string(deterministicValue(i, 64)) {
			t.Fatalf("已提交数据 index=%d 内容损坏", i)
		}
	}
	for j := 1; j <= gateUncommittedTail; j++ {
		idx := gateCommittedPrefix + j
		if _, ok := visible[expectedKey(idx)]; ok {
			t.Fatalf("事故现象复现：未提交 index=%d 的数据在重启后被读到", idx)
		}
	}

	// 再重启一次并恢复：结果必须稳定幂等。
	rep2, err := RecoverDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.LastCommitted != gateCommittedPrefix || rep2.DroppedFrames != 0 {
		t.Fatalf("二次恢复应稳定在 %d 且无多余条目，got %+v", gateCommittedPrefix, rep2)
	}
	logRSS(t, "事故场景恢复后")
}

// Gate3：恢复耗时硬门 2 秒。事故量与放大压力量都测。
func TestAcceptance_Gate3_RecoveryWithinTwoSeconds(t *testing.T) {
	cases := []struct {
		name        string
		committed   int
		uncommitted int
		pad         int
	}{
		{name: "incident-1200", committed: gateCommittedPrefix, uncommitted: gateUncommittedTail, pad: 64},
		{name: "tail-50000", committed: gateCommittedPrefix, uncommitted: 50_000, pad: 128},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			seedWAL(t, dir, tc.committed, tc.uncommitted, tc.pad)
			rep, err := RecoverDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("%s：恢复耗时 %s（预算 %s），文件 %.2f MiB，丢弃 %d 帧",
				tc.name, rep.Elapsed, gateRecoveryBudget,
				float64(rep.FileBytesBefore)/(1<<20), rep.DroppedFrames)
			if rep.Elapsed > gateRecoveryBudget {
				t.Fatalf("Gate3 失败：恢复耗时 %s 超过 2s", rep.Elapsed)
			}
			if rep.LastCommitted != tc.committed {
				t.Fatalf("边界索引错误：got %d want %d", rep.LastCommitted, tc.committed)
			}
		})
	}
}

// Gate4：内存按构造有界——扫描器只有 32KiB 缓冲与当前帧；
// 这里用 5 万尾的大日志验证恢复后存活堆不膨胀，进程 RSS/HWM 打日志留证；
// 16MiB 进程常驻硬门由 cmd/crashrecverify 用 /proc 实测并退出码把关。
func TestAcceptance_Gate4_MemoryBoundedStreaming(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, gateCommittedPrefix, 50_000, 128)

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	rssBefore, hwmBefore := procRSS()

	rep, err := RecoverDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	rssAfter, hwmAfter := procRSS()

	t.Logf("恢复耗时 %s；HeapAlloc %.2f -> %.2f MiB（GC 后）",
		rep.Elapsed, float64(before.HeapAlloc)/(1<<20), float64(after.HeapAlloc)/(1<<20))
	t.Logf("RSS %.2f -> %.2f MiB；HWM before=%.2f after=%.2f MiB（门槛 %d MiB）",
		float64(rssBefore)/(1<<20), float64(rssAfter)/(1<<20),
		float64(hwmBefore)/(1<<20), float64(hwmAfter)/(1<<20), gateMemoryMiB)

	// 恢复路径不持有全量日志：GC 后存活堆增量必须很小（Report 与少量复用对象）。
	if after.HeapAlloc > before.HeapAlloc+4<<20 {
		t.Fatalf("Gate4 疑似全量载入：恢复后 HeapAlloc 增量 %.2f MiB 超过 4 MiB",
			float64(after.HeapAlloc-before.HeapAlloc)/(1<<20))
	}
	// 测试二进制本身含 testing 框架，HWM 仅供参考；独立验收程序才是 RSS 硬门。
	_ = hwmAfter
}

// Gate5：并发恢复观测到的索引一致。
func TestAcceptance_Gate5_ConcurrentRecoveryIndexConsistent(t *testing.T) {
	// (a) 同一 Coordinator：32 路并发调用必须拿到同一份结果。
	dir := t.TempDir()
	seedWAL(t, dir, gateCommittedPrefix, gateUncommittedTail, 64)
	c := NewCoordinator(dir)

	const n = 32
	var wg sync.WaitGroup
	reps := make([]*Report, n)
	errs := make([]error, n)
	wallStart := time.Now()
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reps[i], errs[i] = c.Recover()
		}(i)
	}
	wg.Wait()
	wall := time.Since(wallStart)
	for i, err := range errs {
		if err != nil {
			t.Fatalf("并发恢复 %d 出错：%v", i, err)
		}
		if reps[i] != reps[0] {
			t.Fatalf("并发观察者 %d 拿到不同 Report（single-flight 失效）", i)
		}
		if reps[i].LastCommitted != gateCommittedPrefix {
			t.Fatalf("并发观察者 %d 看到索引 %d，want %d", i, reps[i].LastCommitted, gateCommittedPrefix)
		}
	}
	t.Logf("32 路并发恢复墙钟 %s，全部观测索引=%d，丢弃=%d（同一 Report 指针）",
		wall, reps[0].LastCommitted, reps[0].DroppedFrames)

	// (b) 不经过 Coordinator，16 路直接 RecoverDir：目录锁串行化，
	// 首轮完成截断，后续轮次看到已截断日志，但索引必须全部相同。
	dir2 := t.TempDir()
	seedWAL(t, dir2, gateCommittedPrefix, gateUncommittedTail, 64)
	var wg2 sync.WaitGroup
	indices := make([]int, 16)
	dropped := make([]int, 16)
	for i := 0; i < 16; i++ {
		wg2.Add(1)
		go func(i int) {
			defer wg2.Done()
			r, err := RecoverDir(dir2)
			if err != nil {
				t.Errorf("直接并发恢复 %d: %v", i, err)
				return
			}
			indices[i] = r.LastCommitted
			dropped[i] = r.DroppedFrames
		}(i)
	}
	wg2.Wait()
	sawFirstDrop := false
	for i := range indices {
		if indices[i] != gateCommittedPrefix {
			t.Fatalf("直接并发恢复 %d 观测索引=%d，want %d", i, indices[i], gateCommittedPrefix)
		}
		if dropped[i] == gateUncommittedTail {
			sawFirstDrop = true
		}
	}
	if !sawFirstDrop {
		t.Fatal("串行化后至少应有一路完成实际截断并报告 1200 条丢弃")
	}
	t.Logf("16 路直接并发恢复索引全部=%d；各轮丢弃数=%v（首轮 1200，其余 0 属正常幂等）",
		gateCommittedPrefix, dropped)
}

// Gate6：全部未提交边界不退化——结果正确、文件截空、耗时与内存不随边界恶化。
func TestAcceptance_Gate6_AllUncommittedBoundaryNoDegrade(t *testing.T) {
	t.Run("exact-1200-all-uncommitted", func(t *testing.T) {
		dir := t.TempDir()
		seedWAL(t, dir, 0, gateUncommittedTail, 64)
		rep, err := RecoverDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if rep.LastCommitted != -1 {
			t.Fatalf("全部未提交时最后已提交索引应为 -1，got %d", rep.LastCommitted)
		}
		if rep.DroppedFrames != gateUncommittedTail || rep.CutBytes != 0 {
			t.Fatalf("应把 1200 条全部截掉且文件归零：%+v", rep)
		}
		if rep.Elapsed > gateRecoveryBudget {
			t.Fatalf("边界场景恢复耗时 %s 退化", rep.Elapsed)
		}
		rs, err := ReadAll(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(rs) != 0 {
			t.Fatalf("边界恢复后应无条目，got %d", len(rs))
		}
		t.Logf("全部未提交 1200 条：恢复 %s，文件截为 0，重启读到 0 条", rep.Elapsed)
	})

	t.Run("empty-log", func(t *testing.T) {
		dir := t.TempDir()
		rep, err := RecoverDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		if rep.LastCommitted != -1 || rep.Elapsed > gateRecoveryBudget {
			t.Fatalf("空日志边界异常：%+v", rep)
		}
	})

	t.Run("50000-all-uncommitted-no-degrade", func(t *testing.T) {
		dir := t.TempDir()
		seedWAL(t, dir, 0, 50_000, 128)
		start := time.Now()
		rep, err := RecoverDir(dir)
		wall := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		if rep.LastCommitted != -1 || rep.DroppedFrames != 50_000 || rep.CutBytes != 0 {
			t.Fatalf("5 万全未提交边界结果错误：%+v", rep)
		}
		if rep.Elapsed > gateRecoveryBudget || wall > gateRecoveryBudget {
			t.Fatalf("5 万全未提交恢复退化：report=%s wall=%s", rep.Elapsed, wall)
		}
		rs, err := ReadAll(dir)
		if err != nil {
			t.Fatal(err)
		}
		if len(rs) != 0 {
			t.Fatalf("截空后应读不到条目，got %d", len(rs))
		}
		logRSS(t, "5 万全未提交恢复后")
	})
}

// TestAcceptance_KeepRecoverConvenience 确认纯函数入口与磁盘恢复口径一致。
func TestAcceptance_KeepRecoverConvenience(t *testing.T) {
	es := []Entry{
		{Index: 1, Committed: true},
		{Index: 2, Committed: true},
		{Index: 3},
		{Index: 4},
	}
	last, dropped := Recover(es)
	if last != 2 || dropped != 2 {
		t.Fatalf("Recover 判定=(%d,%d) want (2,2)", last, dropped)
	}
	var nilEntries []Entry
	if last, dropped := Recover(nilEntries); last != -1 || dropped != 0 {
		t.Fatalf("空边界 Recover=(%d,%d) want (-1,0)", last, dropped)
	}
}
