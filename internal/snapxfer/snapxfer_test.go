package snapxfer

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
)

// forget 仅测试使用：把已落盘的块重新标记为缺失，模拟“块已写盘
// 但确认丢失”，下一轮会重传该块（写盘幂等、记账不重复）。
func (s *Session) forget(i int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if i < 0 || i >= s.plan.Chunks || !s.seen.has(i) {
		return
	}
	s.seen[i/64] &^= 1 << uint(i%64)
	s.got--
	s.unique -= int64(s.plan.ChunkSize(i))
}

func mkSourceFile(t *testing.T, dir string, size int64) (string, []byte) {
	t.Helper()
	path := filepath.Join(dir, "src.snap")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	return path, checksumFile(t, path)
}

func checksumFile(t *testing.T, path string) []byte {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	return h.Sum(nil)
}

// faultCtrl 在 unique 达到 [25%,50%,75%] 三个进度点时各制造一次中断；
// breakAtFirst 为 true 时第一轮还模拟一次确认丢失（块重传）。
type faultCtrl struct {
	plan          Plan
	unique        int64
	breaks        []bool
	forgotFirst   bool
	breakAtFirst  bool
	interruptions int
}

func newFaultCtrl(plan Plan, breakAtFirst bool) *faultCtrl {
	return &faultCtrl{
		plan:         plan,
		breaks:       []bool{false, false, false},
		breakAtFirst: breakAtFirst,
	}
}

func (c *faultCtrl) threshold(k int) int64 {
	return int64(k+1) * c.plan.TotalBytes / 4
}

func (c *faultCtrl) after(s *Session, st Stats) bool {
	hit := -1
	for k := range c.breaks {
		if !c.breaks[k] && st.UniqueBytes >= c.threshold(k) {
			hit = k
			break
		}
	}
	if hit < 0 {
		return false
	}
	c.breaks[hit] = true
	c.interruptions++
	if c.breakAtFirst && !c.forgotFirst && hit == 0 {
		// 第一次中断同时模拟确认丢失：块 0 已落盘但确认没到达，
		// 下一轮按缺失块重传，验证写盘幂等、记账不重复。
		s.forget(0)
		c.forgotFirst = true
	}
	return true
}

func runInstall(t *testing.T, srcPath string, plan Plan, workDir, dst string, fc *faultCtrl) TransferStats {
	t.Helper()
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	s, err := NewSession(workDir, plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	write := func(_ context.Context, idx int, data []byte) error {
		if err := s.Receive(idx, data); err != nil {
			return err
		}
		if fc != nil && fc.after(s, s.Stats()) {
			return ErrInterrupted
		}
		return nil
	}

	st, err := Send(context.Background(), src, plan, s, 0, write)
	if err != nil {
		t.Fatalf("续传失败：%v", err)
	}
	if got := s.Want(); len(got) != 0 {
		t.Fatalf("收齐后不应再有缺失块：%v", got)
	}
	if err := s.Install(dst); err != nil {
		t.Fatalf("安装失败：%v", err)
	}
	return st
}

func assertInstalled(t *testing.T, srcPath, dst string, size int64, sum []byte) {
	t.Helper()
	info, err := os.Stat(dst)
	if err != nil {
		t.Fatalf("安装产物不存在：%v", err)
	}
	if info.Size() != size {
		t.Fatalf("安装大小 %d，应为 %d", info.Size(), size)
	}
	if got := checksumFile(t, dst); !equalBytes(got, sum) {
		t.Fatal("安装内容与源快照不一致")
	}
	_ = srcPath
}

func equalBytes(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// 边界：空快照（0 块）在同一条安装路径上不退化——直接收齐并安装为空文件。
func TestEmptySnapshot(t *testing.T) {
	dir := t.TempDir()
	srcPath, sum := mkSourceFile(t, dir, 0)
	plan, err := NewPlan("empty", 0, 1024, sum)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Chunks != 0 {
		t.Fatalf("空快照应切 0 块，得到 %d", plan.Chunks)
	}

	st := runInstall(t, srcPath, plan, filepath.Join(dir, "work"), filepath.Join(dir, "out.snap"), nil)
	if st.Attempts != 0 || st.SentBytes != 0 || st.Rounds != 0 {
		t.Fatalf("空快照不应产生任何传输：%+v", st)
	}
	assertInstalled(t, srcPath, filepath.Join(dir, "out.snap"), 0, sum)

	// 空快照不能接受越界块。
	s, err := NewSession(filepath.Join(dir, "work2"), plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Receive(0, []byte{1}); !errors.Is(err, ErrBadChunk) {
		t.Fatalf("空快照收块应报 ErrBadChunk，得到 %v", err)
	}
	if err := s.Install(filepath.Join(dir, "out2.snap")); err != nil {
		t.Fatalf("空快照应可直接安装：%v", err)
	}
}

// 断点续传：3 次中断 + 1 次确认丢失，仍从断点补齐，重传总量 ≤ 1.1 倍。
func TestResumeAfterInterruptions(t *testing.T) {
	dir := t.TempDir()
	const size = 3 << 20 // 3 MiB，3072 块
	srcPath, sum := mkSourceFile(t, dir, size)
	plan, err := NewPlan("snap-resume", size, 1024, sum)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Chunks != size/1024 {
		t.Fatalf("块数计算错误：%d", plan.Chunks)
	}

	fc := newFaultCtrl(plan, true)
	st := runInstall(t, srcPath, plan, filepath.Join(dir, "work"), filepath.Join(dir, "out.snap"), fc)

	if fc.interruptions != 3 {
		t.Fatalf("应观测到 3 次中断，实际 %d", fc.interruptions)
	}
	if st.Rounds != 4 {
		t.Fatalf("3 次中断应分 4 轮传输，实际 %d 轮", st.Rounds)
	}
	limit := Budget(size, DefaultBudgetRatio)
	if st.SentBytes > limit {
		t.Fatalf("传输字节 %d 超过 1.1 倍预算 %d", st.SentBytes, limit)
	}
	// 唯一块只发送一次；额外字节只来自块 0 的一次确认丢失重传。
	if st.SentBytes != size+1024 {
		t.Fatalf("期望仅重传 1 个块，实际传输 %d（基线 %d）", st.SentBytes, size)
	}
	assertInstalled(t, srcPath, filepath.Join(dir, "out.snap"), size, sum)
}

// 预算硬约束：把预算压到一个块都发不起，必须立即失败而不是偷发。
func TestBudgetHardLimit(t *testing.T) {
	dir := t.TempDir()
	const size = 4096
	srcPath, sum := mkSourceFile(t, dir, size)
	plan, err := NewPlan("snap-budget", size, 1024, sum)
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	s, err := NewSession(filepath.Join(dir, "work"), plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	st, err := Send(context.Background(), src, plan, s, 1023,
		func(context.Context, int, []byte) error {
			t.Fatal("预算不足时不应发送任何块")
			return nil
		})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("应报 ErrBudgetExceeded，得到 %v", err)
	}
	if st.SentBytes != 0 {
		t.Fatalf("预算拒绝前不应有字节上路，实际 %d", st.SentBytes)
	}
}

// 验收口径：120 次安装，每次 3 次中断，成功率 100%，单次均不超预算。
func TestHundredTwentyInstalls(t *testing.T) {
	dir := t.TempDir()
	const size = 1 << 20 // 1 MiB，1024 块
	srcPath, sum := mkSourceFile(t, dir, size)
	plan, err := NewPlan("snap-120", size, 1024, sum)
	if err != nil {
		t.Fatal(err)
	}
	limit := Budget(size, DefaultBudgetRatio)

	for i := 0; i < 120; i++ {
		work := filepath.Join(dir, fmt.Sprintf("work-%d", i))
		dst := filepath.Join(dir, fmt.Sprintf("out-%d.snap", i))
		fc := newFaultCtrl(plan, true)
		st := runInstall(t, srcPath, plan, work, dst, fc)
		if fc.interruptions != 3 {
			t.Fatalf("第 %d 次：中断数 %d 应为 3", i, fc.interruptions)
		}
		if st.SentBytes > limit {
			t.Fatalf("第 %d 次：传输 %d 超预算 %d", i, st.SentBytes, limit)
		}
		assertInstalled(t, srcPath, dst, size, sum)
	}
}

// 并发安装：多个会话并发安装同一快照，观测到的计划块数完全一致。
func TestConcurrentInstalls(t *testing.T) {
	dir := t.TempDir()
	const size = 2 << 20 // 2 MiB，2048 块
	srcPath, sum := mkSourceFile(t, dir, size)
	plan, err := NewPlan("snap-conc", size, 1024, sum)
	if err != nil {
		t.Fatal(err)
	}

	const n = 8
	var wg sync.WaitGroup
	errCh := make(chan error, n)
	chunkObs := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			work := filepath.Join(dir, fmt.Sprintf("work-%d", i))
			dst := filepath.Join(dir, fmt.Sprintf("out-%d.snap", i))
			fc := newFaultCtrl(plan, false)
			st := runInstall(t, srcPath, plan, work, dst, fc)
			if st.SentBytes > Budget(size, DefaultBudgetRatio) {
				errCh <- fmt.Errorf("会话 %d 超预算", i)
				return
			}
			chunkObs[i] = st.Attempts
			assertInstalled(t, srcPath, dst, size, sum)
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	for i := 1; i < n; i++ {
		if chunkObs[i] != chunkObs[0] {
			t.Fatalf("并发会话块数不一致：%v", chunkObs)
		}
	}
	if chunkObs[0] != plan.Chunks {
		t.Fatalf("无确认丢失时每会话应恰好发送 %d 块，实际 %d", plan.Chunks, chunkObs[0])
	}
}

// 同一会话内并发收块：记账与位图必须线程安全，安装结果不重不漏。
func TestConcurrentReceiversOneSession(t *testing.T) {
	dir := t.TempDir()
	const size = 1 << 20
	srcPath, sum := mkSourceFile(t, dir, size)
	plan, err := NewPlan("snap-race", size, 1024, sum)
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	s, err := NewSession(filepath.Join(dir, "work"), plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	buf := make([]byte, 1024)
	var wg sync.WaitGroup
	// 每个块由两个 goroutine 各发一次，制造重复投递。
	for r := 0; r < 2; r++ {
		for idx := 0; idx < plan.Chunks; idx++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				if _, err := src.ReadAt(buf, plan.Offset(idx)); err != nil {
					t.Error(err)
					return
				}
				if err := s.Receive(idx, buf); err != nil {
					t.Error(err)
				}
			}(idx)
		}
	}
	wg.Wait()

	st := s.Stats()
	if st.Got != plan.Chunks || st.UniqueBytes != size {
		t.Fatalf("重复投递后记账错误：%+v", st)
	}
	if err := s.Install(filepath.Join(dir, "out.snap")); err != nil {
		t.Fatalf("安装失败：%v", err)
	}
	assertInstalled(t, srcPath, filepath.Join(dir, "out.snap"), size, sum)
}

// 不完整快照不得安装；坏块（越界/错长）必须拒绝。
func TestRejectIncompleteAndBadChunks(t *testing.T) {
	dir := t.TempDir()
	plan, err := NewPlan("snap-bad", 4096, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewSession(filepath.Join(dir, "work"), plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if err := s.Receive(4, make([]byte, 1024)); !errors.Is(err, ErrBadChunk) {
		t.Fatalf("越界块应拒绝：%v", err)
	}
	if err := s.Receive(0, make([]byte, 10)); !errors.Is(err, ErrBadChunk) {
		t.Fatalf("错长块应拒绝：%v", err)
	}
	if err := s.Receive(0, make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	if err := s.Install(filepath.Join(dir, "out.snap")); !errors.Is(err, ErrIncomplete) {
		t.Fatalf("不完整应报 ErrIncomplete，得到 %v", err)
	}

	// 校验和不匹配必须拦截。
	plan.Checksum = make([]byte, 32)
	s2, err := NewSession(filepath.Join(dir, "work2"), plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	for i := 0; i < plan.Chunks; i++ {
		if err := s2.Receive(i, make([]byte, plan.ChunkSize(i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := s2.Install(filepath.Join(dir, "out2.snap")); !errors.Is(err, ErrChecksum) {
		t.Fatalf("坏校验和应报 ErrChecksum，得到 %v", err)
	}
}

// 临时文件保持稀疏：500MB 快照的未写部分不占实际磁盘块。
func TestSparseTempFile(t *testing.T) {
	dir := t.TempDir()
	const size = 8 << 20
	plan, err := NewPlan("snap-sparse", size, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewSession(filepath.Join(dir, "work"), plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Receive(0, make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	var st syscall.Stat_t
	if err := syscall.Stat(s.tempPath(), &st); err != nil {
		t.Skipf("无法 stat 临时文件：%v", err)
	}
	if st.Blocks*512 >= size/2 {
		t.Fatalf("临时文件未保持稀疏：实际占用 %d 块", st.Blocks)
	}
}
