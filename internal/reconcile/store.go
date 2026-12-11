package reconcile

import (
	"io"
	"os"
	"sync"
)

// Store 是被核对的副本：一个定长字节卷（60GB 文件、块设备镜像或内存模型）。
// ReadAt 必须可并发调用（并行扫描依赖这一点），语义同 io.ReaderAt：
// 读到末尾且本次请求未填满时返回 n>0 与 io.EOF。
type Store interface {
	io.ReaderAt
	// Size 返回副本当前字节数。
	Size() int64
}

// WritableStore 是可被修复的目标副本。
type WritableStore interface {
	Store
	WriteAt(p []byte, off int64) (int, error)
	Truncate(size int64) error
}

// FileStore 是基于 *os.File 的真实文件副本。
type FileStore struct {
	f    *os.File
	size int64
}

// OpenFileStore 打开文件作为副本。writable 决定是否以写方式打开（修复目标）。
func OpenFileStore(path string, writable bool) (*FileStore, error) {
	flags := os.O_RDONLY
	if writable {
		flags = os.O_RDWR
	}
	f, err := os.OpenFile(path, flags, 0)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &FileStore{f: f, size: st.Size()}, nil
}

// NewFileStore 包装已打开的文件（测试与驱动复用）。
func NewFileStore(f *os.File) (*FileStore, error) {
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return &FileStore{f: f, size: st.Size()}, nil
}

func (s *FileStore) ReadAt(p []byte, off int64) (int, error) {
	return s.f.ReadAt(p, off)
}

func (s *FileStore) WriteAt(p []byte, off int64) (int, error) {
	return s.f.WriteAt(p, off)
}

func (s *FileStore) Truncate(size int64) error { return s.f.Truncate(size) }

func (s *FileStore) Sync() error { return s.f.Sync() }

func (s *FileStore) Close() error { return s.f.Close() }

func (s *FileStore) Size() int64 { return s.size }

// MemStore 是内存副本，用于单元测试与并发模型演练。
// 读路径带 RLock，可被多个并发核对会话共享；写路径串行。
type MemStore struct {
	mu   sync.RWMutex
	data []byte
}

// NewMemStore 以 data 的拷贝构造内存副本（调用方之后可复用原切片）。
func NewMemStore(data []byte) *MemStore {
	cp := make([]byte, len(data))
	copy(cp, data)
	return &MemStore{data: cp}
}

// NewMemStoreOwned 直接接管 data（调用方不再修改）。
func NewMemStoreOwned(data []byte) *MemStore {
	return &MemStore{data: data}
}

func (m *MemStore) Size() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return int64(len(m.data))
}

func (m *MemStore) ReadAt(p []byte, off int64) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if off < 0 || off >= int64(len(m.data)) {
		return 0, io.EOF
	}
	n := copy(p, m.data[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

func (m *MemStore) WriteAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if off < 0 {
		return 0, os.ErrInvalid
	}
	end := off + int64(len(p))
	if end > int64(len(m.data)) {
		nd := make([]byte, end)
		copy(nd, m.data)
		m.data = nd
	}
	copy(m.data[off:end], p)
	return len(p), nil
}

func (m *MemStore) Truncate(size int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if size < 0 {
		return os.ErrInvalid
	}
	if size <= int64(len(m.data)) {
		m.data = m.data[:size]
		return nil
	}
	nd := make([]byte, size)
	copy(nd, m.data)
	m.data = nd
	return nil
}

// Bytes 返回内容的拷贝（测试做全量一致性比对用）。
func (m *MemStore) Bytes() []byte {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]byte, len(m.data))
	copy(out, m.data)
	return out
}
