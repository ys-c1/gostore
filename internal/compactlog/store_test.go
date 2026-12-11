package compactlog

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"
)

const (
	benchKeys = 300
	versions  = 40 // 300 键 × 40 版本 = 12000 条 WAL
	// 常驻内存上限 32MB：索引只保留每键最新一条，旧值不进内存。
	memLimit = uint64(32 * 1024 * 1024)
	// 压缩期间单次读排队上限 1 秒。
	readStallLimit = time.Second
)

func openTestStore(t *testing.T, dir string, opt Options) *Store {
	t.Helper()
	s, err := Open(dir, opt)
	if err != nil {
		t.Fatalf("打开存储失败：%v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func seedVersions(t *testing.T, s *Store) {
	t.Helper()
	for v := 0; v < versions; v++ {
		for k := 0; k < benchKeys; k++ {
			if _, err := s.Put(fmt.Sprintf("k%03d", k), fmt.Sprintf("v%02d", v)); err != nil {
				t.Fatalf("写入失败：%v", err)
			}
		}
	}
}

func wantValue(k, v int) string { return fmt.Sprintf("v%02d", v) }
func wantKey(k int) string      { return fmt.Sprintf("k%03d", k) }

func assertAllLatest(t *testing.T, s *Store, label string) {
	t.Helper()
	if s.Len() != benchKeys {
		t.Fatalf("[%s] 键数应为 %d，实际 %d", label, benchKeys, s.Len())
	}
	for k := 0; k < benchKeys; k++ {
		got, ok := s.Get(wantKey(k))
		if !ok {
			t.Fatalf("[%s] 键 %s 丢失（旧值丢失数非零）", label, wantKey(k))
		}
		if got != wantValue(k, versions-1) {
			t.Fatalf("[%s] 键 %s 值为 %q，应为最新值 %q", label, wantKey(k), got, wantValue(k, versions-1))
		}
	}
}

// 验收 1+2：压缩后每键保留最新一条；重开目录后旧值丢失为 0。
func TestStoreCompactAndRestartZeroLoss(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{Sync: true})
	seedVersions(t, s)
	assertAllLatest(t, s, "压缩前")

	kept, err := s.Compact()
	if err != nil {
		t.Fatalf("压缩失败：%v", err)
	}
	if kept != benchKeys {
		t.Fatalf("压缩应保留 %d 条，实际 %d", benchKeys, kept)
	}
	assertAllLatest(t, s, "压缩后")

	// 重启：模拟进程退出后重新 Open，快照 + 新日志必须完整恢复 300 个键。
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := openTestStore(t, dir, Options{Sync: true})
	assertAllLatest(t, s2, "重启后")
	if s2.Len() != benchKeys {
		t.Fatalf("重启后键数 %d，旧值丢失 %d", s2.Len(), benchKeys-s2.Len())
	}

	// 压缩后再写入再重启：新值走新日志，恢复后同样零丢失。
	for k := 0; k < benchKeys; k++ {
		if _, err := s2.Put(wantKey(k), "post-compact"); err != nil {
			t.Fatal(err)
		}
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	s3 := openTestStore(t, dir, Options{Sync: true})
	for k := 0; k < benchKeys; k++ {
		got, ok := s3.Get(wantKey(k))
		if !ok || got != "post-compact" {
			t.Fatalf("重启后新值丢失：键 %s = %q ok=%v", wantKey(k), got, ok)
		}
	}
}

// 验收 3：压缩期间读请求排队在 1 秒以内。
// 在压缩的每个锁外阶段持续发读请求，记录最大单次读延迟。
func TestStoreReadNotBlockedDuringCompact(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{})
	seedVersions(t, s)

	var (
		mu      sync.Mutex
		maxSeen time.Duration
		wg      sync.WaitGroup
		stop    = make(chan struct{})
	)
	reader := func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				start := time.Now()
				if _, ok := s.Get(wantKey(7)); !ok {
					t.Error("压缩期间读到键丢失")
					return
				}
				d := time.Since(start)
				mu.Lock()
				if d > maxSeen {
					maxSeen = d
				}
				mu.Unlock()
			}
		}
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go reader()
	}

	release := make(chan struct{})
	s.OnPhase = func(string) { <-release } // 让压缩停在锁外阶段，放大观测窗口
	done := make(chan struct{})
	var compactErr error
	go func() {
		_, compactErr = s.Compact()
		close(done)
	}()
	// 依次释放三个阶段（rotated / tempfsynced / swapped），
	// 每个阶段停留期间读 goroutine 都在全速发请求。
	for i := 0; i < 3; i++ {
		time.Sleep(50 * time.Millisecond) // 给读请求积累样本
		release <- struct{}{}
	}
	<-done
	close(stop)
	wg.Wait()
	if compactErr != nil {
		t.Fatalf("压缩失败：%v", compactErr)
	}
	if maxSeen >= readStallLimit {
		t.Fatalf("压缩期间最大读排队 %v，超过上限 %v", maxSeen, readStallLimit)
	}
	t.Logf("压缩期间最大读延迟 %v", maxSeen)
	assertAllLatest(t, s, "压缩完成")
}

// 验收 4：常驻内存 32MB 以内。旧版本只在磁盘 WAL，内存索引每键一条。
func TestStoreResidentMemory(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{})
	seedVersions(t, s)

	runtime.GC()
	var m1 runtime.MemStats
	runtime.ReadMemStats(&m1)

	if b := s.IndexBytes(); b >= memLimit {
		t.Fatalf("索引估算内存 %d 字节超过 32MB", b)
	}
	// 再做一次压缩，确认压缩不抬高常驻内存。
	if _, err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var m2 runtime.MemStats
	runtime.ReadMemStats(&m2)
	heap := m2.HeapAlloc
	if heap >= memLimit {
		t.Fatalf("压缩后堆占用 %d 字节超过 32MB（压缩前 %d）", heap, m1.HeapAlloc)
	}
	t.Logf("索引估算 %d 字节，堆占用 %d 字节，WAL 条数 %d", s.IndexBytes(), heap, benchKeys*versions)
}

// 验收 5：并发压缩观测到的保留条数一致，且只有一个压缩真正执行。
func TestStoreConcurrentCompactConsistent(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{})
	seedVersions(t, s)

	const n = 8
	var wg sync.WaitGroup
	results := make([]int, n)
	errs := make([]error, n)
	barrier := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-barrier
			results[i], errs[i] = s.Compact()
		}(i)
	}
	close(barrier)
	wg.Wait()

	executed, rejected := 0, 0
	kept := -1
	for i := 0; i < n; i++ {
		if errors.Is(errs[i], ErrCompactionInProgress) {
			rejected++
			continue
		}
		if errs[i] != nil {
			t.Fatalf("压缩 %d 意外失败：%v", i, errs[i])
		}
		executed++
		if kept == -1 {
			kept = results[i]
		} else if results[i] != kept {
			t.Fatalf("并发压缩保留条数不一致：%d vs %d", kept, results[i])
		}
	}
	if executed != 1 {
		t.Fatalf("应恰好 1 个压缩执行，实际 %d（拒绝 %d）", executed, rejected)
	}
	if kept != benchKeys {
		t.Fatalf("保留条数应为 %d：%d", benchKeys, kept)
	}
	assertAllLatest(t, s, "并发压缩后")
}

// 验收 6（边界）：单键日志压缩不退化——多条历史压缩后仍有且仅有最新一条。
func TestStoreSingleKeyBoundary(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{Sync: true})
	for v := 0; v < 100; v++ {
		if _, err := s.Put("only", fmt.Sprintf("v%03d", v)); err != nil {
			t.Fatal(err)
		}
	}
	kept, err := s.Compact()
	if err != nil {
		t.Fatal(err)
	}
	if kept != 1 {
		t.Fatalf("单键压缩应保留 1 条，实际 %d", kept)
	}
	if s.Len() != 1 {
		t.Fatalf("单键存储键数应为 1：%d", s.Len())
	}
	if v, ok := s.Get("only"); !ok || v != "v099" {
		t.Fatalf("单键应保留最新值 v099：%q ok=%v", v, ok)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := openTestStore(t, dir, Options{Sync: true})
	if v, ok := s2.Get("only"); !ok || v != "v099" {
		t.Fatalf("重启后单键退化：%q ok=%v", v, ok)
	}
}

// 崩溃恢复：分别模拟压缩三个阶段后的进程崩溃，重启数据必须零丢失。
// 真实崩溃是进程立刻死掉、文件句柄不优雅关闭；这里让压缩停在目标阶段，
// 直接复制该时刻的目录状态，再在副本上重新 Open，等价于崩溃后重开。
func TestStoreCrashDuringCompaction(t *testing.T) {
	cases := []struct {
		name  string
		phase string
	}{
		{"轮转后旧日志仍在", "rotated"},
		{"临时快照已 fsync", "tempfsynced"},
		{"快照已切换", "swapped"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s := openTestStore(t, dir, Options{Sync: true})
			seedVersions(t, s)

			release := make(chan struct{})
			reached := make(chan struct{})
			s.OnPhase = func(p string) {
				if p == tc.phase {
					close(reached)
					<-release // 停在该阶段，保持磁盘中间态稳定
				}
			}
			compDone := make(chan struct{})
			go func() {
				_, _ = s.Compact()
				close(compDone)
			}()
			<-reached

			crashDir := t.TempDir()
			copyDir(t, dir, crashDir) // 崩溃瞬间的目录镜像
			close(release)
			<-compDone

			// 镜像里可能同时存在 compact / compact.tmp / log / log.old 的任意组合，
			// Open 必须重放出完整的 300 个键。
			s2 := openTestStore(t, crashDir, Options{Sync: true})
			assertAllLatest(t, s2, "崩溃恢复后")

			// 恢复后再压缩一次，存储应能正常收敛到每键一条。
			kept, err := s2.Compact()
			if err != nil {
				t.Fatalf("恢复后压缩失败：%v", err)
			}
			if kept != benchKeys {
				t.Fatalf("恢复后压缩保留 %d 条，应为 %d", kept, benchKeys)
			}
			if err := s2.Close(); err != nil {
				t.Fatal(err)
			}
			entries, _ := os.ReadDir(crashDir)
			for _, e := range entries {
				if e.Name() == tmpName || e.Name() == oldLogName {
					t.Fatalf("压缩收敛后残留临时文件：%s", e.Name())
				}
			}
		})
	}
}

func copyDir(t *testing.T, src, dst string) {
	t.Helper()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		b, err := os.ReadFile(filepath.Join(src, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, e.Name()), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// 尾部残缺：模拟崩溃在一条记录写一半，重放截断到最后完整记录，前缀零丢失。
func TestStoreTruncatedTail(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{Sync: true})
	for k := 0; k < 50; k++ {
		if _, err := s.Put(fmt.Sprintf("k%02d", k), "v"); err != nil {
			t.Fatal(err)
		}
	}
	logPath := filepath.Join(dir, logName)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(logPath)
	if err != nil {
		t.Fatal(err)
	}
	// 砍掉最后 7 个字节，制造半条记录。
	if err := os.Truncate(logPath, st.Size()-7); err != nil {
		t.Fatal(err)
	}
	s2 := openTestStore(t, dir, Options{Sync: true})
	if s2.Len() != 49 {
		t.Fatalf("截断尾部后应恢复前 49 个完整键，实际 %d", s2.Len())
	}
	for k := 0; k < 49; k++ {
		if _, ok := s2.Get(fmt.Sprintf("k%02d", k)); !ok {
			t.Fatalf("完整前缀键 %d 丢失", k)
		}
	}
}

// 墓碑：删除在压缩与重启后仍被正确记住。
func TestStoreTombstoneSurvivesCompact(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{Sync: true})
	_, _ = s.Put("a", "1")
	_, _ = s.Delete("a")
	if _, err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := openTestStore(t, dir, Options{Sync: true})
	if _, ok := s2.Get("a"); ok {
		t.Fatal("删除墓碑在压缩+重启后丢失，键复活了")
	}
	if r, ok := s2.Stat("a"); !ok || !r.Del {
		t.Fatalf("墓碑状态未保留：%+v ok=%v", r, ok)
	}
}

// 空存储压缩：不报错，生成零条快照，后续写入与重启正常。
func TestStoreCompactEmpty(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{Sync: true})
	kept, err := s.Compact()
	if err != nil {
		t.Fatal(err)
	}
	if kept != 0 {
		t.Fatalf("空存储压缩应保留 0 条：%d", kept)
	}
	if _, err := s.Put("k", "v"); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := openTestStore(t, dir, Options{Sync: true})
	if v, ok := s2.Get("k"); !ok || v != "v" {
		t.Fatalf("空压缩后写入丢失：%q ok=%v", v, ok)
	}
}

// 多轮压缩：写入 → 压缩 → 再写入 → 再压缩 → 重启，
// 快照水位跨周期推进，每一轮的最新值都不能丢。
func TestStoreMultiCycleCompact(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{Sync: true})

	for cycle := 0; cycle < 4; cycle++ {
		for k := 0; k < benchKeys; k++ {
			if _, err := s.Put(wantKey(k), fmt.Sprintf("c%dv", cycle)); err != nil {
				t.Fatal(err)
			}
		}
		kept, err := s.Compact()
		if err != nil {
			t.Fatalf("第 %d 轮压缩失败：%v", cycle, err)
		}
		if kept != benchKeys {
			t.Fatalf("第 %d 轮压缩应保留 %d 条：%d", cycle, benchKeys, kept)
		}
		// 每轮压缩后目录必须收敛：无临时文件、无旧日志。
		entries, _ := os.ReadDir(dir)
		for _, e := range entries {
			if e.Name() == tmpName || e.Name() == oldLogName {
				t.Fatalf("第 %d 轮压缩后残留 %s", cycle, e.Name())
			}
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := openTestStore(t, dir, Options{Sync: true})
	assertAllLatest := func(want string) {
		t.Helper()
		if s2.Len() != benchKeys {
			t.Fatalf("键数应为 %d：%d", benchKeys, s2.Len())
		}
		for k := 0; k < benchKeys; k++ {
			if got, ok := s2.Get(wantKey(k)); !ok || got != want {
				t.Fatalf("键 %s = %q ok=%v，应为 %q", wantKey(k), got, ok, want)
			}
		}
	}
	assertAllLatest("c3v")

	// 重启后再写一轮并压缩，确认水位在旧快照之上继续推进。
	for k := 0; k < benchKeys; k++ {
		if _, err := s2.Put(wantKey(k), "c4v"); err != nil {
			t.Fatal(err)
		}
	}
	kept, err := s2.Compact()
	if err != nil || kept != benchKeys {
		t.Fatalf("重启后压缩异常：kept=%d err=%v", kept, err)
	}
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	s3 := openTestStore(t, dir, Options{Sync: true})
	for k := 0; k < benchKeys; k++ {
		if got, ok := s3.Get(wantKey(k)); !ok || got != "c4v" {
			t.Fatalf("最终键 %s = %q ok=%v，应为 c4v", wantKey(k), got, ok)
		}
	}
}

// 后台自动压缩：达到阈值触发，写入主路径不返回错误。
func TestStoreAutoCompact(t *testing.T) {
	dir := t.TempDir()
	s := openTestStore(t, dir, Options{CompactThreshold: 4096})
	for v := 0; v < 20; v++ {
		for k := 0; k < 50; k++ {
			if _, err := s.Put(fmt.Sprintf("k%02d", k), fmt.Sprintf("v%02d", v)); err != nil {
				t.Fatal(err)
			}
		}
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if s.LastCompactError() != nil {
			t.Fatalf("后台压缩报错：%v", s.LastCompactError())
		}
		if _, err := os.Stat(filepath.Join(dir, snapName)); err == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := os.Stat(filepath.Join(dir, snapName)); err != nil {
		t.Fatal("阈值触发后未生成快照")
	}
	for k := 0; k < 50; k++ {
		if v, ok := s.Get(fmt.Sprintf("k%02d", k)); !ok || v != "v19" {
			t.Fatalf("自动压缩后键 %d 值异常：%q ok=%v", k, v, ok)
		}
	}
}
