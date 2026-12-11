// 磁盘 WAL 与崩溃恢复。
//
// 帧格式（小端，全部长度以字节计）：
//
//	偏移  长度  字段
//	0     4    magic，固定 "GSWL"（gostore WAL）
//	4     4    frameLen：本帧剩余字节数（kind+flags+index+crc+payload）
//	8     1    kind，目前只有 1 = data
//	9     1    flags，bit0 = committed（与 Entry.Committed 对应）
//	10    8    index，日志索引
//	18    4    crc32-IEEE，覆盖 kind/flags/index 与 payload（不含 crc 自身）
//	22    ..   payload：keylen(u32) + key + vallen(u32) + value
//
// 恢复只做一件事：流式扫描完整帧，按与 Keep 相同的规则找到最后一个已提交索引，
// 把文件截断到该帧末尾。未提交尾条目、写一半的撕裂帧都在截断点之后被物理删除，
// 重启后不可能再读到。扫描使用固定 32KiB 缓冲，不把整份日志读进内存。
package crashrec

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	walMagic0 byte = 'G'
	walMagic1 byte = 'S'
	walMagic2 byte = 'W'
	walMagic3 byte = 'L'

	walFileName = "wal.log"

	headerLen     = 8  // magic(4) + frameLen(4)
	frameFixedLen = 14 // kind(1) + flags(1) + index(8) + crc(4)

	kindData      byte = 1
	flagCommitted byte = 1 << 0

	// maxPayloadLen 限制单帧负载，防止损坏的长度字段导致巨量分配。
	maxPayloadLen = 1 << 20
	scanBufSize   = 32 << 10
)

// 恢复相关的哨兵错误。损坏/撕裂在恢复路径上是“截断尾部”的正常情形，
// 只有格式本身无法继续（如 IO 错误）才向上返回。
var (
	// ErrClosed 在 WAL 关闭后继续读写时返回。
	ErrClosed = errors.New("crashrec: WAL already closed")
	// ErrCorruptFrame 表示帧结构或校验不合法。
	ErrCorruptFrame = errors.New("crashrec: corrupt WAL frame")
	// ErrFrameTooLarge 表示帧长度超过安全上限。
	ErrFrameTooLarge = errors.New("crashrec: WAL frame too large")
	// ErrPayloadTooLarge 表示键或值超过 uint32 长度域。
	ErrPayloadTooLarge = errors.New("crashrec: payload too large")
)

// Record 是一条落盘日志：逻辑条目 Entry（含提交位）加上业务负载。
type Record struct {
	Entry Entry
	Key   string
	Value []byte
}

// Report 是一次崩溃恢复的结果，所有验收口径都能从这里核对。
type Report struct {
	// Dir 是恢复的日志目录。
	Dir string `json:"dir"`
	// LastCommitted 是最后一个已提交索引（Keep 的磁盘等价物）；
	// 全部未提交或日志为空时为 -1。
	LastCommitted int `json:"last_committed"`
	// KeptFrames 是截断后保留的完整帧数。
	KeptFrames int `json:"kept_frames"`
	// DroppedFrames 是被物理截断掉的完整帧数（未提交等）。
	DroppedFrames int `json:"dropped_frames"`
	// TornTail 表示尾部存在写了一半或校验/魔数失败的帧。
	TornTail bool `json:"torn_tail"`
	// FileBytesBefore 是恢复前文件大小。
	FileBytesBefore int64 `json:"file_bytes_before"`
	// CutBytes 是截断点偏移，也是恢复后的文件大小。
	CutBytes int64 `json:"cut_bytes"`
	// Elapsed 是扫描加截断的恢复耗时（不含调用方造数）。
	Elapsed time.Duration `json:"elapsed"`
}

// WAL 是目录下 wal.log 的追加句柄，多个 Append 由互斥锁串行化，
// 每一帧一次 Write 写完，帧不会交错。
type WAL struct {
	dir  string
	path string

	mu     sync.Mutex
	f      *os.File
	closed bool
}

// OpenWAL 打开（不存在则创建）目录 dir 下的 WAL。
func OpenWAL(dir string) (*WAL, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &WAL{dir: dir, path: path, f: f}, nil
}

// Dir 返回 WAL 所在目录。
func (w *WAL) Dir() string { return w.dir }

// Path 返回 WAL 文件路径。
func (w *WAL) Path() string { return w.path }

// Append 追加一帧。Entry.Committed 会持久化到帧标志位，
// 恢复时只认真实落盘的提交位，不依赖调用方内存状态。
func (w *WAL) Append(r Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	frame, err := encodeFrame(r)
	if err != nil {
		return err
	}
	_, err = w.f.Write(frame)
	return err
}

// Sync 把已写帧刷到持久存储。
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	return w.f.Sync()
}

// Close 刷盘并关闭文件；幂等。
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	syncErr := w.f.Sync()
	closeErr := w.f.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

// Recover 对该 WAL 所在目录执行崩溃恢复。持有实例锁，与 Append/Close 互斥，
// 并按目录加全局锁，保证与 RecoverDir 的并发调用不会互相截断。
// 锁序固定为 w.mu -> 目录锁，不存在反向获取路径，不会死锁。
func (w *WAL) Recover() (*Report, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, ErrClosed
	}
	unlock := lockDir(w.dir)
	defer unlock()
	return recoverPath(w.path, w.dir)
}

// RecoverDir 恢复目录 dir 下的 wal.log。同一目录的并发恢复按目录串行，
// 所有调用方观测到的 LastCommitted 相同；需要“所有观察者拿到同一份结果”
// 的 single-flight 语义请用 NewCoordinator。
func RecoverDir(dir string) (*Report, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	unlock := lockDir(abs)
	defer unlock()
	return recoverPath(filepath.Join(abs, walFileName), abs)
}

// Coordinator 对同一目录的恢复做 single-flight：第一个调用执行恢复，
// 其余并发调用等待并拿到同一个 *Report，因此并发恢复观测到的索引严格一致。
type Coordinator struct {
	dir  string
	once sync.Once
	rep  *Report
	err  error
}

// NewCoordinator 创建针对 dir 的恢复协调器。
func NewCoordinator(dir string) *Coordinator {
	return &Coordinator{dir: dir}
}

// Recover 并发安全且只执行一次实际恢复。
func (c *Coordinator) Recover() (*Report, error) {
	c.once.Do(func() {
		c.rep, c.err = RecoverDir(c.dir)
	})
	return c.rep, c.err
}

// ScanDir 流式遍历 dir 下 WAL 的完整帧，逐帧回调；
// 内存占用与日志总大小无关。遇到撕裂/损坏尾帧即停止。
func ScanDir(dir string, fn func(Record) error) error {
	_, _, _, err := scanWAL(filepath.Join(dir, walFileName), func(r Record, _ int64) error {
		return fn(r)
	})
	return err
}

// ReadAll 读出全部完整记录。只用于测试、验收与小规模校验；
// 生产路径应使用 ScanDir 流式处理。
func ReadAll(dir string) ([]Record, error) {
	var out []Record
	err := ScanDir(dir, func(r Record) error {
		out = append(out, r)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// LastCommittedIndex 返回磁盘日志中最后一个已提交索引（不修改文件），
// 是纯函数 Keep 在流式磁盘日志上的等价物。
func LastCommittedIndex(dir string) (int, error) {
	last := -1
	err := ScanDir(dir, func(r Record) error {
		if r.Entry.Committed && r.Entry.Index > last {
			last = r.Entry.Index
		}
		return nil
	})
	return last, err
}

// entriesOf 把磁盘记录降成纯 Entry 切片，便于直接复用 Keep/TruncateTail。
func entriesOf(rs []Record) []Entry {
	es := make([]Entry, len(rs))
	for i, r := range rs {
		es[i] = r.Entry
	}
	return es
}

// ---- 帧编解码 ----

func encodeFrame(r Record) ([]byte, error) {
	payload, err := encodePayload(r.Key, r.Value)
	if err != nil {
		return nil, err
	}
	frameLen := frameFixedLen + len(payload)
	if frameLen > frameFixedLen+maxPayloadLen {
		return nil, ErrFrameTooLarge
	}
	frame := make([]byte, headerLen+frameLen)
	frame[0], frame[1], frame[2], frame[3] = walMagic0, walMagic1, walMagic2, walMagic3
	binary.LittleEndian.PutUint32(frame[4:headerLen], uint32(frameLen))

	body := frame[headerLen:]
	body[0] = kindData
	if r.Entry.Committed {
		body[1] = flagCommitted
	}
	binary.LittleEndian.PutUint64(body[2:10], uint64(r.Entry.Index))
	copy(body[14:], payload) // 先放负载，CRC 才能覆盖它

	crc := crc32.NewIEEE()
	crc.Write(body[0:10]) // kind + flags + index
	crc.Write(body[14:])  // payload
	binary.LittleEndian.PutUint32(body[10:14], crc.Sum32())
	return frame, nil
}

const maxUint32 = int(^uint32(0))

func encodePayload(key string, value []byte) ([]byte, error) {
	if len(key) > maxUint32 || len(value) > maxUint32 {
		return nil, ErrPayloadTooLarge
	}
	b := make([]byte, 8+len(key)+len(value))
	binary.LittleEndian.PutUint32(b[0:4], uint32(len(key)))
	copy(b[4:], key)
	off := 4 + len(key)
	binary.LittleEndian.PutUint32(b[off:off+4], uint32(len(value)))
	copy(b[off+4:], value)
	return b, nil
}

func decodePayload(p []byte) (string, []byte, error) {
	if len(p) < 8 {
		return "", nil, ErrCorruptFrame
	}
	klen := int(binary.LittleEndian.Uint32(p[0:4]))
	if 8+klen > len(p) {
		return "", nil, ErrCorruptFrame
	}
	key := string(p[4 : 4+klen])
	off := 4 + klen
	vlen := int(binary.LittleEndian.Uint32(p[off : off+4]))
	if off+4+vlen != len(p) {
		return "", nil, ErrCorruptFrame
	}
	value := make([]byte, vlen)
	copy(value, p[off+4:])
	return key, value, nil
}

func decodeBody(body []byte) (Record, error) {
	if len(body) < frameFixedLen {
		return Record{}, ErrCorruptFrame
	}
	if body[0] != kindData {
		return Record{}, ErrCorruptFrame
	}
	flags := body[1]
	idx := int(binary.LittleEndian.Uint64(body[2:10]))
	wantCRC := binary.LittleEndian.Uint32(body[10:14])

	crc := crc32.NewIEEE()
	crc.Write(body[0:10])
	crc.Write(body[14:])
	if crc.Sum32() != wantCRC {
		return Record{}, ErrCorruptFrame
	}
	key, value, err := decodePayload(body[14:])
	if err != nil {
		return Record{}, err
	}
	return Record{
		Entry: Entry{Index: idx, Committed: flags&flagCommitted != 0},
		Key:   key,
		Value: value,
	}, nil
}

// scanWAL 从 path 流式扫描帧。
//
// 返回值：
//   - validEnd：完整前缀的字节长度，即第一个坏帧/撕裂帧的起始偏移，截断点不得超过它；
//   - intact：完整帧数；
//   - torn：是否在尾部遇到不完整或非法帧；
//   - err：真正的 IO 错误（坏帧本身不算错误，按撕裂尾处理）。
//
// 回调在每帧完整校验通过后调用，frameEnd 是该帧在文件中的结束偏移。
func scanWAL(path string, fn func(Record, int64) error) (validEnd int64, intact int, torn bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, false, err
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, scanBufSize)
	consumed := int64(0)
	hdr := make([]byte, headerLen)

	for {
		n, readErr := io.ReadFull(br, hdr)
		if readErr != nil {
			// 零字节 = 干净 EOF；读到部分头部或其它 EOF 形态 = 撕裂尾。
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				return consumed, intact, n > 0 || errors.Is(readErr, io.ErrUnexpectedEOF), nil
			}
			return consumed, intact, false, readErr
		}
		if hdr[0] != walMagic0 || hdr[1] != walMagic1 || hdr[2] != walMagic2 || hdr[3] != walMagic3 {
			return consumed, intact, true, nil
		}
		frameLen := int(binary.LittleEndian.Uint32(hdr[4:headerLen]))
		if frameLen < frameFixedLen || frameLen > frameFixedLen+maxPayloadLen {
			return consumed, intact, true, nil
		}
		body := make([]byte, frameLen)
		if _, readErr := io.ReadFull(br, body); readErr != nil {
			// 帧体写了一半：整个帧视为撕裂尾。
			return consumed, intact, true, nil
		}
		rec, decErr := decodeBody(body)
		if decErr != nil {
			return consumed, intact, true, nil
		}

		consumed += headerLen + int64(frameLen)
		intact++
		if fn != nil {
			if cbErr := fn(rec, consumed); cbErr != nil {
				return consumed, intact, torn, cbErr
			}
		}
	}
}

// recoverPath 执行实际恢复：两遍流式扫描（第一遍定边界，第二遍计数），
// 然后截断并刷盘。内存占用只有固定缓冲与当前帧。
func recoverPath(path, dir string) (*Report, error) {
	start := time.Now()

	st, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		// 没有 WAL 等于没有日志：最后提交索引 -1，无需截断。
		return &Report{Dir: dir, LastCommitted: -1, Elapsed: time.Since(start)}, nil
	}
	if err != nil {
		return nil, err
	}
	before := st.Size()

	// 第一遍：与 Keep 完全相同的判定——最大的已提交索引；
	// bestEnd 是该帧的结束偏移，也就是物理保留边界。
	lastCommitted := -1
	bestEnd := int64(0)
	_, _, torn, err := scanWAL(path, func(r Record, end int64) error {
		if r.Entry.Committed && r.Entry.Index > lastCommitted {
			lastCommitted = r.Entry.Index
			bestEnd = end
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	rep := &Report{
		Dir:             dir,
		LastCommitted:   lastCommitted,
		TornTail:        torn,
		FileBytesBefore: before,
		CutBytes:        bestEnd,
	}

	// 第二遍：统计边界两侧的完整帧数。
	kept := 0
	_, intact, _, err := scanWAL(path, func(_ Record, end int64) error {
		if end <= bestEnd {
			kept++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	rep.KeptFrames = kept
	rep.DroppedFrames = intact - kept

	if bestEnd < before {
		f, openErr := os.OpenFile(path, os.O_RDWR, 0o644)
		if openErr != nil {
			return nil, openErr
		}
		if truncErr := f.Truncate(bestEnd); truncErr != nil {
			_ = f.Close()
			return nil, truncErr
		}
		if syncErr := f.Sync(); syncErr != nil {
			_ = f.Close()
			return nil, syncErr
		}
		if closeErr := f.Close(); closeErr != nil {
			return nil, closeErr
		}
		// 同步目录，让截断后的文件大小与目录项落盘，重启可见。
		syncDir(dir)
	}

	rep.Elapsed = time.Since(start)
	return rep, nil
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

// keyedMutex 按 key 提供互斥锁，避免不同目录的恢复互相阻塞。
type keyedMutex struct {
	mu sync.Mutex
	m  map[string]*sync.Mutex
}

var dirLocks = &keyedMutex{m: make(map[string]*sync.Mutex)}

func (k *keyedMutex) lock(key string) func() {
	k.mu.Lock()
	l := k.m[key]
	if l == nil {
		l = &sync.Mutex{}
		k.m[key] = l
	}
	k.mu.Unlock()
	l.Lock()
	return l.Unlock
}

func lockDir(dir string) func() {
	return dirLocks.lock(dir)
}
