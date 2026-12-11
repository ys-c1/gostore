package verify

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

// 帧格式（大端）：
//
//	+----------+----------+----------+------------------+
//	| ID 4 字节 | Sum 4 字节 | Len 4 字节 | Data[Len] 字节 |
//	+----------+----------+----------+------------------+
//
// 每帧自带权威校验和，便于把块校验接到顺序读写的块文件/网络流上。
const (
	// FrameHeaderSize 是帧头固定长度。
	FrameHeaderSize = 12
	// DefaultMaxFramePayload 限制单帧载荷，防止畸形 Length 导致无界分配（1 MiB）。
	DefaultMaxFramePayload = 1 << 20
)

// ErrFrameTooLarge 表示帧声明的载荷超过允许上限。
var ErrFrameTooLarge = errors.New("verify: frame payload exceeds max size")

// ErrTruncatedFrame 表示流在帧头或载荷中途结束。
var ErrTruncatedFrame = errors.New("verify: truncated frame")

// Frame 是一帧块数据。
type Frame struct {
	ID       uint32
	Checksum uint32
	Data     []byte
}

// EncodeFrame 把一帧写入 w。
func EncodeFrame(w io.Writer, f Frame) error {
	var header [FrameHeaderSize]byte
	binary.BigEndian.PutUint32(header[0:4], f.ID)
	binary.BigEndian.PutUint32(header[4:8], f.Checksum)
	binary.BigEndian.PutUint32(header[8:12], uint32(len(f.Data)))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	if len(f.Data) > 0 {
		if _, err := w.Write(f.Data); err != nil {
			return err
		}
	}
	return nil
}

// StreamResult 是流式校验的汇总。
type StreamResult struct {
	Frames  int          // 完整读取的帧数
	Bytes   int64        // 载荷字节总数
	Corrupt []Corruption // 按流顺序的损坏块
}

// VerifyFrames 顺序校验帧流。
//
// 内存与流长度无关：只持有一个可复用的载荷缓冲（容量按见过的最大帧增长，
// 且不超过 maxPayload），不缓存全部块。sink 可选，每个损坏按流顺序上报一次。
// maxPayload <= 0 时使用 DefaultMaxFramePayload。
func VerifyFrames(r io.Reader, sink Reporter, maxPayload int) (StreamResult, error) {
	if maxPayload <= 0 {
		maxPayload = DefaultMaxFramePayload
	}
	var res StreamResult
	var buf []byte
	var header [FrameHeaderSize]byte

	for {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return res, nil // 正常结束
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return res, fmt.Errorf("%w: frame header", ErrTruncatedFrame)
			}
			return res, err
		}
		id := binary.BigEndian.Uint32(header[0:4])
		stored := binary.BigEndian.Uint32(header[4:8])
		n := int(binary.BigEndian.Uint32(header[8:12]))
		if n > maxPayload {
			return res, fmt.Errorf("%w: id=%d len=%d max=%d", ErrFrameTooLarge, id, n, maxPayload)
		}

		if cap(buf) < n {
			buf = make([]byte, n) // 仅在遇到更大帧时扩容，之后复用
		}
		payload := buf[:n]
		if n > 0 {
			if _, err := io.ReadFull(r, payload); err != nil {
				if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
					return res, fmt.Errorf("%w: frame payload id=%d", ErrTruncatedFrame, id)
				}
				return res, err
			}
		}

		res.Frames++
		res.Bytes += int64(n)
		computed := Checksum(payload)
		if computed != stored {
			c := Corruption{ID: int(id), Stored: stored, Computed: computed}
			res.Corrupt = append(res.Corrupt, c)
			if sink != nil {
				sink.ReportCorruption(c)
			}
		}
	}
}
