// 持久化压缩引擎：WAL 追加 + 每键仅留最新值的内存索引 + 锁外压缩。
//
// 事故根因与对应设计：
//   - “压缩只保留最后一条、重启丢 300 个键”：压缩产物必须是每键一条的完整
//     快照，且经 tmp 文件 + fsync + 原子 rename 落盘，任何阶段崩溃都能重放恢复；
//   - “压缩期间读排队 90 秒”：压缩的大块磁盘 I/O 在锁外完成，读路径只拿 RLock
//     做 map 查找，全程只有两次毫秒级短锁（日志轮转、快照切换）。
package compactlog

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
)

const (
	logName    = "log"
	oldLogName = "log.old"
	snapName   = "compact"
	tmpName    = "compact.tmp"

	recMagic0 = 'G'
	recMagic1 = 'L'
	snapMagic = 'C'
	recVer    = 1
	recHdrLen = 20 // magic2 + ver1 + flags1 + index8 + keyLen4 + valLen4
	crcLen    = 4
	snapHdr   = 24 // magic2 + ver1 + reserved1 + watermark8 + count8 + crc4

	flagDel byte = 1
)

// ErrCompactionInProgress 表示已有压缩在跑。压缩串行化：同一时刻只有一个压缩，
// 并发调用者拿到该错误，重复压缩不会产生两份分叉的快照。
var ErrCompactionInProgress = errors.New("compactlog: compaction already in progress")

// Record 是引擎内部的一条带值日志。
type Record struct {
	Index int
	Key   string
	Value string
	Del   bool
}

type idxEntry struct {
	index int
	value string
	del   bool
}

// Options 控制引擎行为。
type Options struct {
	// Sync 为 true 时每次 Put 都 fsync，崩溃不丢已确认写。测试可关闭以提速。
	Sync bool
	// CompactThreshold 是活动日志字节数阈值，达到后后台自动压缩；0 关闭自动压缩。
	CompactThreshold int64
}

// Store 是崩溃安全的压缩日志存储。
type Store struct {
	dir  string
	opt  Options
	mu   sync.RWMutex
	f    *os.File
	next int // 下一条日志索引，单调递增
	idx  map[string]idxEntry
	size int64 // 活动日志字节数

	compacting atomic.Bool
	lastErr    atomic.Value // error

	// OnPhase 是测试/观测钩子，在不持锁的压缩阶段边界触发：
	// "rotated"（日志已轮转、快照已捕获）、"tempfsynced"（临时文件已 fsync）、
	// "swapped"（快照已原子切换）。钩子执行期间读请求必须照常服务。
	OnPhase func(phase string)
}

// Open 打开（或创建）目录下的存储，重放快照与日志重建内存索引。
func Open(dir string, opt Options) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, opt: opt, idx: map[string]idxEntry{}}

	snapPath := filepath.Join(dir, snapName)
	watermark := 0
	if _, err := os.Stat(snapPath); err == nil {
		wm, err := s.replaySnapshot(snapPath)
		if err != nil {
			return nil, err
		}
		watermark = wm
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// 重放顺序：旧日志（轮转后、切换前崩溃留下）-> 活动日志。
	// 旧日志中索引 < watermark 的条目已被快照覆盖，跳过。
	if _, err := os.Stat(filepath.Join(dir, oldLogName)); err == nil {
		if err := s.replayLog(filepath.Join(dir, oldLogName), watermark); err != nil {
			return nil, err
		}
		if err := os.Remove(filepath.Join(dir, oldLogName)); err != nil {
			return nil, err
		}
		if err := syncDir(dir); err != nil {
			return nil, err
		}
	}
	if err := s.replayLog(filepath.Join(dir, logName), 0); err != nil {
		return nil, err
	}

	// 上次压缩在切换前崩溃：临时文件无用，清掉。
	_ = os.Remove(filepath.Join(dir, tmpName))

	if s.next == 0 {
		s.next = 1
	}
	f, err := os.OpenFile(filepath.Join(dir, logName), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	s.f = f
	s.size = st.Size()
	return s, nil
}

// Put 追加一条写入并更新内存索引，返回分配的日志索引。
func (s *Store) Put(key, value string) (int, error) {
	return s.append(Record{Key: key, Value: value})
}

// Delete 追加一条墓碑。墓碑保留在快照中（删除需向下游传播），本地 Get 视为不存在。
func (s *Store) Delete(key string) (int, error) {
	return s.append(Record{Key: key, Del: true})
}

func (s *Store) append(r Record) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return 0, errors.New("compactlog: store closed")
	}
	r.Index = s.next
	if _, err := s.f.Write(encodeRecord(r)); err != nil {
		return 0, err
	}
	if s.opt.Sync {
		if err := s.f.Sync(); err != nil {
			return 0, err
		}
	}
	s.idx[r.Key] = idxEntry{index: r.Index, value: r.Value, del: r.Del}
	s.next++
	if s.opt.CompactThreshold > 0 {
		// 估算活动日志长度，达到阈值触发后台压缩；失败留痕，不影响写入主路径。
		s.size += int64(recHdrLen + len(r.Key) + len(r.Value) + crcLen)
		// 预判避免压缩进行中每次写入都拉起一个立刻退出的 goroutine。
		if s.size >= s.opt.CompactThreshold && !s.compacting.Load() {
			go s.backgroundCompact() // 内部仍由 CAS 串行化，竞态下重复触发直接返回
		}
	}
	return r.Index, nil
}

func (s *Store) backgroundCompact() {
	if _, err := s.Compact(); err != nil && !errors.Is(err, ErrCompactionInProgress) {
		s.lastErr.Store(err)
	}
}

// Get 返回键的当前值；键不存在或已删除时 ok 为 false。
// 只读 RLock，压缩的磁盘 I/O 不会阻塞它。
func (s *Store) Get(key string) (value string, ok bool) {
	s.mu.RLock()
	e, exists := s.idx[key]
	s.mu.RUnlock()
	if !exists || e.del {
		return "", false
	}
	return e.value, true
}

// Stat 返回键的完整状态，包括墓碑。
func (s *Store) Stat(key string) (Record, bool) {
	s.mu.RLock()
	e, exists := s.idx[key]
	s.mu.RUnlock()
	if !exists {
		return Record{}, false
	}
	return Record{Index: e.index, Key: key, Value: e.value, Del: e.del}, true
}

// Len 返回当前键数（含墓碑键）。
func (s *Store) Len() int {
	s.mu.RLock()
	n := len(s.idx)
	s.mu.RUnlock()
	return n
}

// IndexBytes 估算内存索引的常驻字节数（键、值字符串与条目结构），
// 旧版本只在磁盘 WAL 上，不占引擎内存。
func (s *Store) IndexBytes() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var n uint64
	for k, e := range s.idx {
		n += uint64(len(k) + len(e.value) + 64) // 64 为 map 桶/结构体内存的保守估计
	}
	return n
}

// Close 刷盘并关闭。
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.f == nil {
		return nil
	}
	err := s.f.Sync()
	if cerr := s.f.Close(); cerr != nil && err == nil {
		err = cerr
	}
	s.f = nil
	return err
}

// LastCompactError 返回最近一次后台压缩的错误（无则 nil）。
func (s *Store) LastCompactError() error {
	if v := s.lastErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}

// ---- 磁盘编码 ----

func encodeRecord(r Record) []byte {
	b := make([]byte, recHdrLen+len(r.Key)+len(r.Value)+crcLen)
	b[0], b[1], b[2] = recMagic0, recMagic1, recVer
	if r.Del {
		b[3] = flagDel
	}
	binary.BigEndian.PutUint64(b[4:12], uint64(r.Index))
	binary.BigEndian.PutUint32(b[12:16], uint32(len(r.Key)))
	binary.BigEndian.PutUint32(b[16:20], uint32(len(r.Value)))
	copy(b[recHdrLen:], r.Key)
	copy(b[recHdrLen+len(r.Key):], r.Value)
	crc := crc32.ChecksumIEEE(b[:recHdrLen+len(r.Key)+len(r.Value)])
	binary.BigEndian.PutUint32(b[len(b)-crcLen:], crc)
	return b
}

// replayLog 重放日志文件，跳过索引 < skipBelow 的条目（已被快照覆盖）。
// 遇到尾部残缺或校验失败（崩溃的典型现场）时截断到最后一条完整记录，绝不丢前缀。
func (s *Store) replayLog(path string, skipBelow int) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer f.Close()

	buf := make([]byte, recHdrLen)
	for {
		if _, err := io.ReadFull(f, buf); err != nil {
			if errors.Is(err, io.EOF) {
				break // 正好读到文件尾
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				break // 尾部半条记录，截断
			}
			return err
		}
		if buf[0] != recMagic0 || buf[1] != recMagic1 || buf[2] != recVer {
			break // 格式不符，停在完整边界
		}
		idx := int(binary.BigEndian.Uint64(buf[4:12]))
		keyLen := int(binary.BigEndian.Uint32(buf[12:16]))
		valLen := int(binary.BigEndian.Uint32(buf[16:20]))
		rest := make([]byte, keyLen+valLen+crcLen)
		if _, err := io.ReadFull(f, rest); err != nil {
			break // 尾部截断
		}
		want := crc32.ChecksumIEEE(append(append([]byte{}, buf...), rest[:keyLen+valLen]...))
		if want != binary.BigEndian.Uint32(rest[keyLen+valLen:]) {
			break // 校验失败，保留此前全部完整记录
		}
		r := Record{
			Index: idx,
			Key:   string(rest[:keyLen]),
			Value: string(rest[keyLen : keyLen+valLen]),
			Del:   buf[3]&flagDel != 0,
		}
		if r.Index >= skipBelow {
			s.apply(r)
		}
	}
	st, err := f.Stat()
	if err != nil {
		return err
	}
	pos, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	if pos < st.Size() {
		if err := f.Truncate(pos); err != nil {
			return err
		}
		return f.Sync()
	}
	return nil
}

func (s *Store) apply(r Record) {
	if r.Index >= s.next {
		s.next = r.Index + 1
	}
	// 重放按索引顺序到达；同索引重写以后到者为准（与纯函数保留规则一致）。
	if cur, ok := s.idx[r.Key]; ok && cur.index > r.Index {
		return
	}
	s.idx[r.Key] = idxEntry{index: r.Index, value: r.Value, del: r.Del}
}

// replaySnapshot 重放压缩快照文件，返回快照水位（快照内最大索引 + 1）。
func (s *Store) replaySnapshot(path string) (int, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	if len(b) < snapHdr || b[0] != recMagic0 || b[1] != snapMagic {
		return 0, errors.New("compactlog: bad snapshot header")
	}
	want := crc32.ChecksumIEEE(b[:snapHdr-crcLen])
	if want != binary.BigEndian.Uint32(b[snapHdr-crcLen:]) {
		return 0, errors.New("compactlog: snapshot header checksum mismatch")
	}
	watermark := int(binary.BigEndian.Uint64(b[4:12]))
	count := int(binary.BigEndian.Uint64(b[12:20]))
	off := snapHdr
	for i := 0; i < count; i++ {
		if off+recHdrLen > len(b) {
			return 0, errors.New("compactlog: truncated snapshot record")
		}
		h := b[off : off+recHdrLen]
		if h[0] != recMagic0 || h[1] != recMagic1 {
			return 0, errors.New("compactlog: bad snapshot record")
		}
		keyLen := int(binary.BigEndian.Uint32(h[12:16]))
		valLen := int(binary.BigEndian.Uint32(h[16:20]))
		end := off + recHdrLen + keyLen + valLen
		if end+crcLen > len(b) {
			return 0, errors.New("compactlog: truncated snapshot record")
		}
		body := b[off:end]
		if crc32.ChecksumIEEE(body) != binary.BigEndian.Uint32(b[end:end+crcLen]) {
			return 0, errors.New("compactlog: snapshot record checksum mismatch")
		}
		r := Record{
			Index: int(binary.BigEndian.Uint64(h[4:12])),
			Key:   string(body[recHdrLen : recHdrLen+keyLen]),
			Value: string(body[recHdrLen+keyLen:]),
			Del:   h[3]&flagDel != 0,
		}
		s.apply(r)
		off = end + crcLen
	}
	return watermark, nil
}

// Compact 执行一次压缩，返回压缩后保留的条目数（即键数，每键恰好一条）。
// 并发调用被串行化：已有压缩进行中时返回 ErrCompactionInProgress。
func (s *Store) Compact() (int, error) {
	if !s.compacting.CompareAndSwap(false, true) {
		return 0, ErrCompactionInProgress
	}
	defer s.compacting.Store(false)

	// 阶段 1（短锁）：轮转 WAL 并捕获一致快照。新写入立即进入新日志，不被压缩拖住。
	s.mu.Lock()
	if s.f == nil {
		s.mu.Unlock()
		return 0, errors.New("compactlog: store closed")
	}
	if err := s.f.Sync(); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	if err := s.f.Close(); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	oldPath := filepath.Join(s.dir, oldLogName)
	_ = os.Remove(oldPath) // 正常流程下不存在；防御性清理
	if err := os.Rename(filepath.Join(s.dir, logName), oldPath); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	nf, err := os.OpenFile(filepath.Join(s.dir, logName), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		s.mu.Unlock()
		return 0, err
	}
	s.f = nf
	watermark := s.next
	snap := make(map[string]idxEntry, len(s.idx))
	for k, e := range s.idx {
		snap[k] = e
	}
	s.size = 0
	s.mu.Unlock()
	s.phase("rotated")

	// 阶段 2（锁外）：把快照写成临时文件并 fsync。慢 I/O 完全不挡读请求。
	keys := make([]string, 0, len(snap))
	for k := range snap {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return snap[keys[i]].index < snap[keys[j]].index })

	tmpPath := filepath.Join(s.dir, tmpName)
	tf, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}
	hdr := make([]byte, snapHdr)
	hdr[0], hdr[1], hdr[2] = recMagic0, snapMagic, recVer
	binary.BigEndian.PutUint64(hdr[4:12], uint64(watermark))
	binary.BigEndian.PutUint64(hdr[12:20], uint64(len(keys)))
	binary.BigEndian.PutUint32(hdr[snapHdr-crcLen:], crc32.ChecksumIEEE(hdr[:snapHdr-crcLen]))
	if _, err := tf.Write(hdr); err != nil {
		_ = tf.Close()
		return 0, err
	}
	for _, k := range keys {
		e := snap[k]
		if _, err := tf.Write(encodeRecord(Record{Index: e.index, Key: k, Value: e.value, Del: e.del})); err != nil {
			_ = tf.Close()
			return 0, err
		}
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		return 0, err
	}
	if err := tf.Close(); err != nil {
		return 0, err
	}
	s.phase("tempfsynced")

	// 阶段 3（短锁）：原子切换快照，删除旧日志。轮转后的新写入一直在新日志里，不受影响。
	s.mu.Lock()
	snapPath := filepath.Join(s.dir, snapName)
	if err := os.Rename(tmpPath, snapPath); err != nil { // 原子覆盖旧快照
		s.mu.Unlock()
		return 0, err
	}
	if err := syncDir(s.dir); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	if err := os.Remove(oldPath); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	if err := syncDir(s.dir); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	kept := len(snap)
	s.mu.Unlock()
	s.phase("swapped")
	return kept, nil
}

func (s *Store) phase(p string) {
	if s.OnPhase != nil {
		s.OnPhase(p)
	}
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = d.Sync()
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	return err
}
