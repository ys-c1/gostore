package duracluster

// WAL 是单个副本的 append-only 落盘日志。
//
// 每条记录以定长帧头 + 载荷写入，写入后立即 Sync（fsync）；只有 Sync
// 成功，调用方才把该副本的落盘水位向前推进。这样“已落盘”在本模型里是
// 真实的文件持久化语义，而不是内存标志位。
//
// 帧布局（大端）：
//
//	[0:4]   uint32  payload 长度 n
//	[4:12]  uint64  日志索引（从 1 开始）
//	[12:20] uint64  任期
//	[20:20+n]       载荷
//
// 读取时若尾部帧不完整（模拟写入中途副本崩溃），返回已完整读出的记录与
// ErrTornTail，由恢复方决定截断/忽略。

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// FrameHeaderSize 是帧头字节数。
const FrameHeaderSize = 4 + 8 + 8

// MaxPayloadSize 限制单帧载荷，防止损坏长度导致越界。
const MaxPayloadSize = 1 << 20 // 1 MiB

// WALFileName 是每个副本目录下的日志文件名。
const WALFileName = "wal.log"

var (
	// ErrWALClosed 表示 WAL 已关闭，不能再写入。
	ErrWALClosed = errors.New("duracluster: WAL 已关闭")
	// ErrTornTail 表示日志尾部存在不完整帧。
	ErrTornTail = errors.New("duracluster: WAL 尾部存在不完整帧")
)

// WAL 是一个副本的持久化日志句柄。
type WAL struct {
	mu   sync.Mutex
	f    *os.File
	path string
}

// OpenWAL 打开（不存在则创建）dir/wal.log。
func OpenWAL(dir string) (*WAL, error) {
	if dir == "" {
		return nil, errors.New("duracluster: WAL 目录为空")
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("创建 WAL 目录 %s: %w", dir, err)
	}
	path := filepath.Join(dir, WALFileName)
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("打开 WAL %s: %w", path, err)
	}
	return &WAL{f: f, path: path}, nil
}

// Path 返回 WAL 文件路径。
func (w *WAL) Path() string { return w.path }

// Append 追加一帧并 fsync；返回 nil 时记录已经落盘。
func (w *WAL) Append(r Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return ErrWALClosed
	}
	if len(r.Data) > MaxPayloadSize {
		return fmt.Errorf("duracluster: 载荷 %d 超过上限 %d", len(r.Data), MaxPayloadSize)
	}
	frame := make([]byte, FrameHeaderSize+len(r.Data))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(r.Data)))
	binary.BigEndian.PutUint64(frame[4:12], uint64(r.Index))
	binary.BigEndian.PutUint64(frame[12:20], uint64(r.Term))
	copy(frame[FrameHeaderSize:], r.Data)
	if _, err := w.f.Write(frame); err != nil {
		return fmt.Errorf("写 WAL 帧 index=%d: %w", r.Index, err)
	}
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("fsync WAL index=%d: %w", r.Index, err)
	}
	return nil
}

// Replay 顺序读出所有完整帧。尾部半帧以 ErrTornTail 与已读记录一并返回。
// 读取不改变文件的追加位置（O_APPEND 下写始终追加到末尾）。
func (w *WAL) Replay() ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil, ErrWALClosed
	}
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(w.f)
	if err != nil {
		return nil, err
	}
	if _, err := w.f.Seek(0, io.SeekEnd); err != nil {
		return nil, err
	}
	return parseFrames(raw)
}

// parseFrames 解析帧字节，纯函数便于测试。
func parseFrames(raw []byte) ([]Record, error) {
	var recs []Record
	off := 0
	for off < len(raw) {
		if len(raw)-off < 4 {
			return recs, ErrTornTail
		}
		n := int(binary.BigEndian.Uint32(raw[off : off+4]))
		frameEnd := off + FrameHeaderSize + n
		if n > MaxPayloadSize || frameEnd > len(raw) {
			return recs, ErrTornTail
		}
		rec := Record{
			Index: int(binary.BigEndian.Uint64(raw[off+4 : off+12])),
			Term:  int(binary.BigEndian.Uint64(raw[off+12 : off+20])),
			Data:  append([]byte(nil), raw[off+FrameHeaderSize:frameEnd]...),
		}
		recs = append(recs, rec)
		off = frameEnd
	}
	return recs, nil
}

// Close 关闭 WAL 句柄；关闭后 Append/Replay 返回 ErrWALClosed。
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// Destroy 关闭并删除 WAL 文件，模拟副本磁盘损毁（其上数据不可再恢复）。
func (w *WAL) Destroy() error {
	path := w.path
	if err := w.Close(); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("删除 WAL %s: %w", path, err)
	}
	return nil
}

// Dir 返回 WAL 所在目录。
func (w *WAL) Dir() string { return filepath.Dir(w.path) }
