package witnesscluster

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
)

// ErrTornTail 表示 WAL 末尾存在写了一半的帧（进程在 Write+Sync 之间
// 断电的残留）。完整帧仍可正常回放，半帧丢弃即可。
var ErrTornTail = errors.New("witnesscluster: WAL 末尾有半帧")

const (
	// frameHeaderLen 是外层帧头长度：4 字节载荷长度。
	frameHeaderLen = 4
	// recordHeaderLen 是记录载荷头长度：8 字节索引 + 2 字节 key 长度。
	recordHeaderLen = 10
	maxKeyLen       = 65535
)

// WAL 是单个数据副本的只追加预写日志。每条记录 Write 后立即 Sync，
// 模拟真实 fsync 落盘；旁听节点不持有 WAL。
type WAL struct {
	path string
	f    *os.File
}

// OpenWAL 打开（不存在则创建）一个 WAL 文件。
func OpenWAL(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open wal %s: %w", path, err)
	}
	return &WAL{path: path, f: f}, nil
}

// Path 返回 WAL 文件路径。
func (w *WAL) Path() string { return w.path }

// Append 把一条记录编码成帧写入并 fsync。帧格式：
//
//	外层：[u32 大端载荷长度][载荷]
//	载荷：[u64 大端索引][u16 大端 key 长度][key][value]
func (w *WAL) Append(r Record) error {
	if len(r.Key) > maxKeyLen {
		return fmt.Errorf("key 过长：%d", len(r.Key))
	}
	payload := make([]byte, recordHeaderLen+len(r.Key)+len(r.Value))
	binary.BigEndian.PutUint64(payload[0:8], r.Index)
	binary.BigEndian.PutUint16(payload[8:10], uint16(len(r.Key)))
	copy(payload[recordHeaderLen:recordHeaderLen+len(r.Key)], r.Key)
	copy(payload[recordHeaderLen+len(r.Key):], r.Value)

	frame := make([]byte, frameHeaderLen+len(payload))
	binary.BigEndian.PutUint32(frame[0:frameHeaderLen], uint32(len(payload)))
	copy(frame[frameHeaderLen:], payload)

	if _, err := w.f.Write(frame); err != nil {
		return fmt.Errorf("wal write: %w", err)
	}
	if err := w.f.Sync(); err != nil {
		return fmt.Errorf("wal fsync: %w", err)
	}
	return nil
}

// Close 关闭文件句柄（模拟进程退出）。
func (w *WAL) Close() error {
	if w.f == nil {
		return nil
	}
	err := w.f.Close()
	w.f = nil
	return err
}

// Destroy 删除 WAL 文件（模拟磁盘损毁）。已关闭的 WAL 可直接删除。
func (w *WAL) Destroy() error {
	if err := w.Close(); err != nil {
		return err
	}
	if err := os.Remove(w.path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// Replay 顺序解析全部完整帧并返回记录。若末尾是半帧，返回已解析记录
// 与 ErrTornTail；调用方可以把半帧视为断电残留。
func (w *WAL) Replay() ([]Record, error) {
	if w.f == nil {
		// 已关闭后仍可回放：重新只读打开。
		f, err := os.Open(w.path)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		return replayFrom(f)
	}
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	defer w.f.Seek(0, io.SeekStart)
	return replayFrom(w.f)
}

func replayFrom(r io.Reader) ([]Record, error) {
	var records []Record
	var hdr [frameHeaderLen]byte
	for {
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return records, nil
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return records, ErrTornTail
			}
			return records, err
		}
		payloadLen := binary.BigEndian.Uint32(hdr[:])
		if payloadLen < recordHeaderLen || payloadLen > 64<<20 {
			return records, fmt.Errorf("非法帧载荷长度 %d", payloadLen)
		}
		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(r, payload); err != nil {
			if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
				return records, ErrTornTail
			}
			return records, err
		}
		idx := binary.BigEndian.Uint64(payload[0:8])
		keyLen := int(binary.BigEndian.Uint16(payload[8:10]))
		if recordHeaderLen+keyLen > len(payload) {
			return records, fmt.Errorf("非法 key 长度 %d", keyLen)
		}
		key := string(payload[recordHeaderLen : recordHeaderLen+keyLen])
		value := append([]byte(nil), payload[recordHeaderLen+keyLen:]...)
		records = append(records, Record{Index: idx, Key: key, Value: value})
	}
}

// ReplayFile 是不依赖已打开 WAL 句柄的回放入口（重启恢复用）。
func ReplayFile(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	return replayFrom(f)
}
