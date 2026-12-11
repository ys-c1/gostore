package snapxfer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestNewPlanValidation(t *testing.T) {
	if _, err := NewPlan("x", -1, 1024, nil); err == nil {
		t.Fatal("负大小应报错")
	}
	if _, err := NewPlan("x", 100, 0, nil); err == nil {
		t.Fatal("块大小为 0 应报错")
	}
	p, err := NewPlan("x", 1025, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	if p.Chunks != 2 || p.ChunkSize(0) != 1024 || p.ChunkSize(1) != 1 {
		t.Fatalf("末块长度计算错误：%+v", p)
	}
	if p.ChunkSize(2) != 0 || p.Offset(1) != 1024 {
		t.Fatal("越界块长度应为 0")
	}
	if Budget(1000, 0) != 1100 || Budget(0, 1.1) != 0 {
		t.Fatal("预算计算错误")
	}
}

func TestCloseIdempotentAndInstallAfterClose(t *testing.T) {
	dir := t.TempDir()
	plan, err := NewPlan("snap-close", 1024, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewSession(filepath.Join(dir, "work"), plan)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Receive(0, make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("重复 Close 应幂等：%v", err)
	}
	// Close 后安装必须失败而不是 panic（底层文件句柄已释放）。
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("关闭后安装不应 panic：%v", r)
			}
		}()
		if err := s.Install(filepath.Join(dir, "out.snap")); err == nil {
			t.Fatal("关闭后安装应失败")
		}
	}()

	// 对照：未关闭的完整会话可正常安装。
	s2, err := NewSession(filepath.Join(dir, "work2"), plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if err := s2.Receive(0, make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	if err := s2.Install(filepath.Join(dir, "out2.snap")); err != nil {
		t.Fatalf("正常安装失败：%v", err)
	}
}

// 上下文取消后 Send 返回，新上下文可在断点继续。
func TestContextCancelResume(t *testing.T) {
	dir := t.TempDir()
	const size = 4096
	srcPath, sum := mkSourceFile(t, dir, size)
	plan, err := NewPlan("snap-cancel", size, 1024, sum)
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

	ctx, cancel := context.WithCancel(context.Background())
	write := func(ctx context.Context, idx int, data []byte) error {
		if err := s.Receive(idx, data); err != nil {
			return err
		}
		if idx == 1 {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	if _, err := Send(ctx, src, plan, s, 0, write); !errors.Is(err, context.Canceled) {
		t.Fatalf("应返回 context.Canceled，得到 %v", err)
	}
	if got := s.Want(); len(got) != 2 || got[0] != 2 {
		t.Fatalf("断点记账错误：%v", got)
	}

	// 换上下文续传，预算只覆盖剩余 2 块（默认 1.1 倍预算是全量，
	// 这里显式给紧预算验证“续传字节按剩余量计算”）。
	st, err := Send(context.Background(), src, plan, s, 2048,
		func(_ context.Context, idx int, data []byte) error {
			return s.Receive(idx, data)
		})
	if err != nil {
		t.Fatalf("续传失败：%v", err)
	}
	if st.SentBytes != 2048 || st.Attempts != 2 {
		t.Fatalf("续传应只发剩余 2 块：%+v", st)
	}
	if err := s.Install(filepath.Join(dir, "out.snap")); err != nil {
		t.Fatal(err)
	}
	assertInstalled(t, srcPath, filepath.Join(dir, "out.snap"), size, sum)
}

// 回调返回非中断错误时 Send 必须原样上抛，不能误判为可重试。
func TestPermanentWriteError(t *testing.T) {
	dir := t.TempDir()
	plan, err := NewPlan("snap-perm", 2048, 1024, nil)
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(mustTruncate(t, filepath.Join(dir, "src"), 2048))
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	s, err := NewSession(filepath.Join(dir, "work"), plan)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	perm := errors.New("磁盘只读")
	_, err = Send(context.Background(), src, plan, s, 0,
		func(context.Context, int, []byte) error { return perm })
	if !errors.Is(err, perm) {
		t.Fatalf("永久错误应原样上抛，得到 %v", err)
	}
}

// 发布到不存在的多级目录应自动创建；重复安装覆盖旧产物。
func TestInstallCreatesDirAndReinstall(t *testing.T) {
	dir := t.TempDir()
	srcPath, sum := mkSourceFile(t, dir, 1024)
	plan, err := NewPlan("snap-pub", 1024, 1024, sum)
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(dir, "nested", "deep", "out.snap")
	st := runInstall(t, srcPath, plan, filepath.Join(dir, "work1"), dst, nil)
	if st.Attempts != 1 {
		t.Fatalf("无中断应 1 块完成：%+v", st)
	}
	assertInstalled(t, srcPath, dst, 1024, sum)

	// 同计划新会话重装到同一路径，覆盖旧文件（不同工作目录，临时文件互不干扰）。
	st = runInstall(t, srcPath, plan, filepath.Join(dir, "work2"), dst, nil)
	assertInstalled(t, srcPath, dst, 1024, sum)
}

func mustTruncate(t *testing.T, path string, size int64) string {
	t.Helper()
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
	return path
}
