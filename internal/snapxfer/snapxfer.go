// Package snapxfer 做快照的分块断点续传与原子安装。
//
// 接收端把每个块按偏移写入稀疏临时文件，并用位图记账；连接中断后
// 发送端只重传接收端尚未确认的块。累计传输字节受预算约束，默认不
// 超过快照大小的 1.1 倍。整个传输同一时刻只在内存持有一个块，常驻
// 内存与快照大小无关。空快照（块数为 0）走同一套流程，不做特殊分支。
package snapxfer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// DefaultBudgetRatio 是默认重传预算系数：传输总量 ≤ 快照大小 × 1.1。
const DefaultBudgetRatio = 1.1

var (
	// ErrInterrupted 表示连接中断，可在当前断点上重试。
	ErrInterrupted = errors.New("snapxfer: 传输中断")
	// ErrBudgetExceeded 表示累计传输字节超过重传预算。
	ErrBudgetExceeded = errors.New("snapxfer: 超出重传预算")
	// ErrIncomplete 表示块未到齐，不能安装。
	ErrIncomplete = errors.New("snapxfer: 快照不完整")
	// ErrBadChunk 表示块编号越界或长度与计划不符。
	ErrBadChunk = errors.New("snapxfer: 非法块")
	// ErrChecksum 表示整快照校验和不符。
	ErrChecksum = errors.New("snapxfer: 校验和不符")
)

// Plan 是快照的切分计划。
type Plan struct {
	ID         string
	TotalBytes int64
	ChunkBytes int
	// Chunks 是总块数；空快照为 0。
	Chunks   int
	Checksum []byte // 整快照 SHA-256；nil 表示安装时不校验
}

// NewPlan 按块大小生成切分计划。
func NewPlan(id string, totalBytes int64, chunkBytes int, checksum []byte) (Plan, error) {
	if totalBytes < 0 {
		return Plan{}, fmt.Errorf("snapxfer: 快照大小不能为负：%d", totalBytes)
	}
	if chunkBytes <= 0 {
		return Plan{}, fmt.Errorf("snapxfer: 块大小必须为正：%d", chunkBytes)
	}
	n := int((totalBytes + int64(chunkBytes) - 1) / int64(chunkBytes))
	return Plan{
		ID:         id,
		TotalBytes: totalBytes,
		ChunkBytes: chunkBytes,
		Chunks:     n,
		Checksum:   append([]byte(nil), checksum...),
	}, nil
}

// Offset 返回第 i 块在快照中的字节偏移。
func (p Plan) Offset(i int) int64 { return int64(i) * int64(p.ChunkBytes) }

// ChunkSize 返回第 i 块的实际长度（最后一块可能较短）。
func (p Plan) ChunkSize(i int) int {
	if i < 0 || i >= p.Chunks {
		return 0
	}
	if i == p.Chunks-1 {
		if r := int(p.TotalBytes % int64(p.ChunkBytes)); r != 0 {
			return r
		}
	}
	return p.ChunkBytes
}

// Budget 按系数给出允许的最大传输字节数；ratio<=0 时取默认 1.1。
func Budget(totalBytes int64, ratio float64) int64 {
	if ratio <= 0 {
		ratio = DefaultBudgetRatio
	}
	return int64(float64(totalBytes)*ratio + 0.5)
}

// bitmap 是接收位图，每个位对应一个块，约 1 字节记 8 个块。
type bitmap []uint64

func newBitmap(n int) bitmap { return make(bitmap, (n+63)/64) }

func (b bitmap) set(i int) bool {
	word, bit := i/64, uint(i%64)
	if b[word]&(1<<bit) != 0 {
		return false
	}
	b[word] |= 1 << bit
	return true
}

func (b bitmap) has(i int) bool {
	return b[i/64]&(1<<uint(i%64)) != 0
}

// Stats 是接收侧记账。
type Stats struct {
	Chunks      int   // 计划块数
	Got         int   // 已落盘的去重块数
	UniqueBytes int64 // 已落盘的去重字节
}

// Session 是一次快照接收的断点状态，支持并发接收与跨中断续传。
type Session struct {
	plan Plan
	dir  string
	f    *os.File // 稀疏临时文件；空快照为 nil

	mu     sync.Mutex
	seen   bitmap
	got    int
	unique int64
	closed bool
}

// NewSession 在 dir 下创建带稀疏临时文件的接收会话。
// 临时文件按快照大小 Truncate，未写入部分不占磁盘块。
func NewSession(dir string, plan Plan) (*Session, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Session{plan: plan, dir: dir, seen: newBitmap(plan.Chunks)}
	if plan.TotalBytes > 0 {
		path := s.tempPath()
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return nil, err
		}
		if err := f.Truncate(plan.TotalBytes); err != nil {
			f.Close()
			os.Remove(path)
			return nil, err
		}
		s.f = f
	}
	return s, nil
}

// Plan 返回会话的切分计划。
func (s *Session) Plan() Plan { return s.plan }

// Stats 返回当前接收记账的快照。
func (s *Session) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return Stats{Chunks: s.plan.Chunks, Got: s.got, UniqueBytes: s.unique}
}

// Want 返回尚未收齐的块编号，供发送端续传；顺序稳定便于测试观测。
func (s *Session) Want() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]int, 0, s.plan.Chunks-s.got)
	for i := 0; i < s.plan.Chunks; i++ {
		if !s.seen.has(i) {
			out = append(out, i)
		}
	}
	return out
}

// Receive 落盘一个块。重复块（重传到达但已记账）幂等忽略，不重复计数。
func (s *Session) Receive(index int, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("snapxfer: 会话已关闭，不能收块")
	}
	if index < 0 || index >= s.plan.Chunks {
		return fmt.Errorf("%w: 块编号 %d 超出 [0,%d)", ErrBadChunk, index, s.plan.Chunks)
	}
	if len(data) != s.plan.ChunkSize(index) {
		return fmt.Errorf("%w: 块 %d 长度 %d，应为 %d", ErrBadChunk, index, len(data), s.plan.ChunkSize(index))
	}
	if s.seen.has(index) {
		return nil
	}
	if s.f != nil {
		if _, err := s.f.WriteAt(data, s.plan.Offset(index)); err != nil {
			return fmt.Errorf("snapxfer: 落盘块 %d: %w", index, err)
		}
	}
	s.seen.set(index)
	s.got++
	s.unique += int64(len(data))
	return nil
}

// Install 校验完整性与整快照校验和，然后原子发布到 dst。
func (s *Session) Install(dst string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return fmt.Errorf("snapxfer: 会话已关闭，不能安装")
	}
	if s.got != s.plan.Chunks {
		return fmt.Errorf("%w: 已收 %d/%d 块", ErrIncomplete, s.got, s.plan.Chunks)
	}
	if s.plan.Checksum != nil {
		h := sha256.New()
		if s.f != nil {
			if _, err := io.Copy(h, io.NewSectionReader(s.f, 0, s.plan.TotalBytes)); err != nil {
				return err
			}
		}
		if !bytes.Equal(h.Sum(nil), s.plan.Checksum) {
			return ErrChecksum
		}
	}
	return s.publish(dst)
}

// Close 释放临时文件句柄；可重复调用。
func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.f != nil {
		err := s.f.Close()
		s.f = nil
		return err
	}
	return nil
}

func (s *Session) tempPath() string {
	sum := sha256.Sum256([]byte(s.plan.ID))
	return filepath.Join(s.dir, fmt.Sprintf(".snapxfer-%x.tmp", sum[:8]))
}

// publish 先 fsync 再改名；跨设备时回退为“同目录临时文件 + 改名”。
func (s *Session) publish(dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	// Rename 不覆盖非空目标，先移除旧产物，保持“安装即发布最新版”。
	if err := os.Remove(dst); err != nil && !os.IsNotExist(err) {
		return err
	}
	if s.f == nil { // 空快照：发布一个空文件
		return writeEmpty(dst)
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	if err := os.Rename(s.tempPath(), dst); err != nil {
		if !errors.Is(err, syscall.EXDEV) {
			return err
		}
		if err := copyAcross(s.tempPath(), dst); err != nil {
			return err
		}
	}
	if d, err := os.Open(filepath.Dir(dst)); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func writeEmpty(dst string) (err error) {
	tmp := dst + ".snapxfer-tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err = f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, dst)
}

func copyAcross(src, dst string) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := dst + ".snapxfer-tmp"
	out, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			os.Remove(tmp)
		}
	}()
	if _, err = io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	if err = out.Sync(); err != nil {
		out.Close()
		return err
	}
	if err = out.Close(); err != nil {
		return err
	}
	if err = os.Remove(dst); err != nil && !os.IsNotExist(err) {
		return err
	}
	return os.Rename(tmp, dst)
}

// WriteChunk 把一块交给接收端。返回 ErrInterrupted 表示连接中断、
// 该块是否落盘以接收端位图为准，续传时会自动补齐。data 仅在回调
// 返回前有效，回调不得留存底层切片。
type WriteChunk func(ctx context.Context, index int, data []byte) error

// TransferStats 是发送侧的传输记账。
type TransferStats struct {
	Attempts  int   // 块发送尝试次数（含重传）
	SentBytes int64 // 累计尝试发送的字节（含重传）
	Rounds    int   // 续传轮数，首轮为 1
}

// Send 把 src 中的快照按接收端缺失块续传到 s，直到收齐、超预算或遇到
// 永久错误。每次中断后重新查询缺失集合，已确认的块绝不重发。
// limit<=0 时取 Budget(TotalBytes, 1.1)。
func Send(ctx context.Context, src io.ReaderAt, plan Plan, s *Session, limit int64, write WriteChunk) (TransferStats, error) {
	if limit <= 0 {
		limit = Budget(plan.TotalBytes, DefaultBudgetRatio)
	}
	var st TransferStats
	buf := make([]byte, plan.ChunkBytes) // 整次传输只持有一个块的缓冲
	for {
		missing := s.Want()
		if len(missing) == 0 {
			return st, nil
		}
		st.Rounds++
		err := sendRound(ctx, src, plan, missing, buf, write, &st, limit)
		if errors.Is(err, ErrInterrupted) {
			continue
		}
		if err != nil {
			return st, err
		}
	}
}

func sendRound(ctx context.Context, src io.ReaderAt, plan Plan, indexes []int,
	buf []byte, write WriteChunk, st *TransferStats, limit int64) error {
	for _, idx := range indexes {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		size := plan.ChunkSize(idx)
		// 预算在发送前判定：任何情况下累计尝试字节都不会越过 limit。
		if st.SentBytes+int64(size) > limit {
			return fmt.Errorf("%w: 已发 %d + 本块 %d > 预算 %d",
				ErrBudgetExceeded, st.SentBytes, size, limit)
		}
		if _, err := src.ReadAt(buf[:size], plan.Offset(idx)); err != nil {
			return fmt.Errorf("snapxfer: 读取块 %d: %w", idx, err)
		}
		err := write(ctx, idx, buf[:size])
		st.Attempts++
		st.SentBytes += int64(size) // 中断的块也已走上线路，计入预算
		if err != nil {
			if errors.Is(err, ErrInterrupted) {
				return ErrInterrupted
			}
			return fmt.Errorf("snapxfer: 发送块 %d: %w", idx, err)
		}
	}
	return nil
}
