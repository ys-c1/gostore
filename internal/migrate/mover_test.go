package migrate

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"
)

// sizedReader 返回确定性数据：字节值随下标循环。
type sizedReader struct{ n, pos int64 }

func (r *sizedReader) Read(p []byte) (int, error) {
	if r.pos >= r.n {
		return 0, io.EOF
	}
	end := r.pos + int64(len(p))
	if end > r.n {
		end = r.n
	}
	for i := r.pos; i < end; i++ {
		p[i-r.pos] = byte(i % 251)
	}
	got := int(end - r.pos)
	r.pos = end
	return got, nil
}

func TestCopyExactBytes(t *testing.T) {
	const size = 3*DefaultChunkSize + 123 // 跨多个块且尾部不对齐
	src := &sizedReader{n: size}
	var dst bytes.Buffer
	m := &Mover{Limiter: NewUnlimited()}
	st, err := m.Copy(context.Background(), src, &dst, size)
	if err != nil {
		t.Fatal(err)
	}
	if st.Bytes != size {
		t.Fatalf("搬运字节数应为 %d，实际 %d", size, st.Bytes)
	}
	if int64(dst.Len()) != size {
		t.Fatalf("目标字节数应为 %d，实际 %d", size, dst.Len())
	}
	// 数据内容逐字节核对。
	want := make([]byte, size)
	for i := range want {
		want[i] = byte(int64(i) % 251)
	}
	if !bytes.Equal(dst.Bytes(), want) {
		t.Fatal("搬迁后数据与源不一致")
	}
}

func TestCopyChecksum(t *testing.T) {
	const size = 256 * 1024
	src := &sizedReader{n: size}
	var dst bytes.Buffer
	h := sha256.New()
	m := &Mover{Limiter: NewUnlimited(), Hash: h}
	st, err := m.Copy(context.Background(), src, &dst, size)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Checksum) != sha256.Size {
		t.Fatalf("应产出 sha256 校验和，长度=%d", len(st.Checksum))
	}
	want := sha256.Sum256(dst.Bytes())
	if !bytes.Equal(st.Checksum, want[:]) {
		t.Fatal("校验和与目标数据不匹配")
	}
}

func TestCopyUnexpectedEOF(t *testing.T) {
	src := &sizedReader{n: 100}
	var dst bytes.Buffer
	m := &Mover{}
	if _, err := m.Copy(context.Background(), src, &dst, 200); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("源提前 EOF 应报 ErrSizeMismatch：%v", err)
	}
}

func TestCopyExtraBytes(t *testing.T) {
	src := &sizedReader{n: 300}
	var dst bytes.Buffer
	m := &Mover{}
	if _, err := m.Copy(context.Background(), src, &dst, 100); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("源多出数据应报 ErrSizeMismatch：%v", err)
	}
}

func TestCopyUnknownSizeReadsToEOF(t *testing.T) {
	src := &sizedReader{n: 777}
	var dst bytes.Buffer
	m := &Mover{ChunkSize: 64}
	st, err := m.Copy(context.Background(), src, &dst, -1)
	if err != nil {
		t.Fatal(err)
	}
	if st.Bytes != 777 || dst.Len() != 777 {
		t.Fatalf("未知大小应读到 EOF：bytes=%d dst=%d", st.Bytes, dst.Len())
	}
}

func TestCopyZeroBytesNoCost(t *testing.T) {
	// 没有数据要搬：不申请配额、不碰闸门、立即返回。
	l, _ := newFakeLimiter(0, 0) // 阻塞型限速器
	s := NewScheduler()
	m := &Mover{Limiter: l, Sched: s, ChunkSize: 64}

	done := make(chan struct{})
	go func() {
		st, err := m.Copy(context.Background(), &sizedReader{}, io.Discard, 0)
		if err != nil {
			t.Errorf("零字节搬迁不应报错：%v", err)
		}
		if st.Bytes != 0 || st.Chunks != 0 || st.GatedChunks != 0 {
			t.Errorf("零字节搬迁统计应全零：%+v", st)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("零字节搬迁被限速器阻塞，边界退化")
	}
	if l.Reserved() != 0 {
		t.Fatalf("零字节不应申请配额：%d", l.Reserved())
	}
	if s.BGAdmitted() != 0 {
		t.Fatalf("零字节不应走闸门：%d", s.BGAdmitted())
	}
}

func TestCopyHonorsLimiterAndScheduler(t *testing.T) {
	l := NewLimiter(128<<10, 128<<10) // 128 KiB/s
	s := NewScheduler()
	m := &Mover{Limiter: l, Sched: s, ChunkSize: 16 << 10}

	const size = 128 << 10 // 128 KiB：首批突发 + 后续等待
	start := time.Now()
	st, err := m.Copy(context.Background(), &sizedReader{n: size}, io.Discard, size)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if st.Bytes != size {
		t.Fatalf("字节数不符：%d", st.Bytes)
	}
	if st.GatedChunks != st.Chunks {
		t.Fatalf("每个块都应走闸门：gated=%d chunks=%d", st.GatedChunks, st.Chunks)
	}
	// 突发 128KiB 恰好覆盖总量，耗时应很短；再补一个受限速的场景。
	if elapsed > time.Second {
		t.Fatalf("突发桶应覆盖首批，耗时异常 %v", elapsed)
	}
}

func TestCopyThrottledElapsed(t *testing.T) {
	// 小桶 + 256KiB 数据，稳态速率 64KiB/s，至少应等待约 3 个补令牌周期。
	l := NewLimiter(64<<10, 16<<10)
	m := &Mover{Limiter: l, ChunkSize: 16 << 10}
	const size = 256 << 10
	start := time.Now()
	st, err := m.Copy(context.Background(), &sizedReader{n: size}, io.Discard, size)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if st.Bytes != size {
		t.Fatalf("字节数不符：%d", st.Bytes)
	}
	if elapsed < 2*time.Second || elapsed > 6*time.Second {
		t.Fatalf("64KiB/s 搬 256KiB 耗时应在 2~6s，实际 %v", elapsed)
	}
}

func TestCopyContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	m := &Mover{Limiter: NewUnlimited()}
	if _, err := m.Copy(ctx, &sizedReader{n: 1000}, io.Discard, 1000); !errors.Is(err, context.Canceled) {
		t.Fatalf("取消应透传：%v", err)
	}
}

// 验证按 ChunkSize 切块且尾部小块正确处理。
func TestCopyChunking(t *testing.T) {
	m := &Mover{Limiter: NewUnlimited(), ChunkSize: 4096}
	const size = 4096*3 + 7
	st, err := m.Copy(context.Background(), &sizedReader{n: size}, io.Discard, size)
	if err != nil {
		t.Fatal(err)
	}
	if st.Chunks != 4 {
		t.Fatalf("应分 4 块（3 整块 + 7 字节尾块）：%d", st.Chunks)
	}
	if st.Bytes != size {
		t.Fatalf("字节数不符：%d", st.Bytes)
	}
}
