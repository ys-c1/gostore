package reconcile

import (
	"encoding/binary"
	"io"
	"net"
	"sync/atomic"
)

// 线报消息类型。帧格式：type(1B) + length(4B, 大端) + payload(length)。
// 所有多字节整数一律小端（与哈希编码一致）；帧长度字段用大端仅为惯例。
const (
	msgRootReq  byte = 1 // Target -> Source：请求根摘要与参数
	msgRoot     byte = 2 // Source -> Target：根摘要 + 副本参数
	msgChildReq byte = 3 // Target -> Source：请求某节点的子摘要
	msgChild    byte = 4 // Source -> Target：子摘要向量
	msgFetchReq byte = 5 // Target -> Source：请求一批差异块
	msgBlock    byte = 6 // Source -> Target：一个块（头 + 指纹 + 载荷，分三次写）
	msgDone     byte = 7 // Target -> Source：本轮核对结束
)

// 帧头长度：1 字节类型 + 4 字节长度。
const frameHeaderLen = 5

// CountingConn 包装 net.Conn，精确统计两个方向的线报字节数
// （含帧头与全部载荷），是“传输量”验收口径的唯一计量点。
type CountingConn struct {
	net.Conn
	written atomic.Int64
	read    atomic.Int64
}

func (c *CountingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.written.Add(int64(n))
	return n, err
}

func (c *CountingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read.Add(int64(n))
	return n, err
}

// WrittenBytes 返回本端已写入（即本端点发送）的字节数。
func (c *CountingConn) WrittenBytes() int64 { return c.written.Load() }

// ReadBytes 返回本端已读取的字节数。
func (c *CountingConn) ReadBytes() int64 { return c.read.Load() }

// FrameReader 读取长度前缀帧。内部缓冲可复用：ReadFrame 返回的 payload
// 在下一次 ReadFrame 后失效，调用方必须在此之前完成解码/落盘。
type FrameReader struct {
	c   net.Conn
	buf []byte
}

func NewFrameReader(c net.Conn) *FrameReader { return &FrameReader{c: c} }

// ReadFrame 读取一帧，返回消息类型与 payload（指向内部复用缓冲）。
func (r *FrameReader) ReadFrame() (byte, []byte, error) {
	var hdr [frameHeaderLen]byte
	if _, err := io.ReadFull(r.c, hdr[:]); err != nil {
		return 0, nil, err
	}
	typ := hdr[0]
	n := int(binary.BigEndian.Uint32(hdr[1:]))
	// 单块帧最大为 BlockSize + 20，加上协议余量；异常长度直接拒绝，
	// 避免对端恶意/损坏的长度字段导致巨量分配。
	if n > maxFramePayload {
		return 0, nil, &frameLengthError{n: n}
	}
	if cap(r.buf) < n {
		r.buf = make([]byte, n)
	}
	payload := r.buf[:n]
	if _, err := io.ReadFull(r.c, payload); err != nil {
		return typ, nil, err
	}
	return typ, payload, nil
}

// FrameWriter 写帧。
type FrameWriter struct {
	c net.Conn
}

func NewFrameWriter(c net.Conn) *FrameWriter { return &FrameWriter{c: c} }

// WriteFrame 写一个完整帧（帧头与 payload 分两次 Write，计数均生效）。
func (w *FrameWriter) WriteFrame(typ byte, payload []byte) error {
	var hdr [frameHeaderLen]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:], uint32(len(payload)))
	if _, err := w.c.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.c.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// WriteRaw 直接写裸字节（用于块帧的定长前缀与块载荷，避免整块二次拼装）。
func (w *FrameWriter) WriteRaw(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	_, err := w.c.Write(p)
	return err
}

// WriteBlockFrame 写块帧：帧头长度 = 4(下标) + 16(指纹) + len(data)，
// 随后依次写 下标、指纹、块数据。接收端按同一布局解码。
func (w *FrameWriter) WriteBlockFrame(index uint32, fp Digest, data []byte) error {
	total := 4 + digestSize + len(data)
	var hdr [frameHeaderLen]byte
	hdr[0] = msgBlock
	binary.BigEndian.PutUint32(hdr[1:], uint32(total))
	if _, err := w.c.Write(hdr[:]); err != nil {
		return err
	}
	var idx [4]byte
	binary.LittleEndian.PutUint32(idx[:], index)
	if _, err := w.c.Write(idx[:]); err != nil {
		return err
	}
	if _, err := w.c.Write(fp[:]); err != nil {
		return err
	}
	if _, err := w.c.Write(data); err != nil {
		return err
	}
	return nil
}

// frameLengthError 表示帧长度超出上限。
type frameLengthError struct{ n int }

func (e *frameLengthError) Error() string {
	return "reconcile: frame payload length out of range: " + itoaInt(e.n)
}

// 最大帧载荷：默认块 1MiB + 下标/指纹前缀；即使配置更大块也封顶 16MiB，
// 与 64MB 常驻内存预算保持同量级约束。
const maxFramePayload = 16<<20 + 64

func itoaInt(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [24]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// ---- 各消息的紧凑编解码 ----
//
// 编码布局全部为定长或计数前缀，避免 encoding/gob/reflection 的额外膨胀
// 与不确定性，保证字节计量可复现。

// RootReqPayload 编码 RootReq：BlockSize(4 LE) + Fanout(1) + Size(8 LE)。
func encodeRootReq(cfg Config, targetSize int64) []byte {
	p := make([]byte, 13)
	binary.LittleEndian.PutUint32(p[0:4], uint32(cfg.BlockSize))
	p[4] = byte(cfg.Fanout)
	binary.LittleEndian.PutUint64(p[5:13], uint64(targetSize))
	return p
}

func decodeRootReq(p []byte) (blockSize int, fanout int, size int64, ok bool) {
	if len(p) != 13 {
		return 0, 0, 0, false
	}
	blockSize = int(binary.LittleEndian.Uint32(p[0:4]))
	fanout = int(p[4])
	size = int64(binary.LittleEndian.Uint64(p[5:13]))
	return blockSize, fanout, size, true
}

// RootPayload 编码 Root：Size(8) + BlockSize(4) + Fanout(1) + Root(16) = 29B。
func encodeRoot(size int64, cfg Config, root Digest) []byte {
	p := make([]byte, 8+4+1+digestSize)
	binary.LittleEndian.PutUint64(p[0:8], uint64(size))
	binary.LittleEndian.PutUint32(p[8:12], uint32(cfg.BlockSize))
	p[12] = byte(cfg.Fanout)
	copy(p[13:29], root[:])
	return p
}

func decodeRoot(p []byte) (size int64, blockSize int, fanout int, root Digest, ok bool) {
	if len(p) != 8+4+1+digestSize {
		return 0, 0, 0, root, false
	}
	size = int64(binary.LittleEndian.Uint64(p[0:8]))
	blockSize = int(binary.LittleEndian.Uint32(p[8:12]))
	fanout = int(p[12])
	root = decodeDigest(p[13:29])
	return size, blockSize, fanout, root, true
}

// ChildReqPayload：Depth(1) + Index(8 LE) = 9B。
func encodeChildReq(depth int, index int) []byte {
	p := make([]byte, 9)
	p[0] = byte(depth)
	binary.LittleEndian.PutUint64(p[1:9], uint64(index))
	return p
}

func decodeChildReq(p []byte) (depth int, index int, ok bool) {
	if len(p) != 9 {
		return 0, 0, false
	}
	return int(p[0]), int(binary.LittleEndian.Uint64(p[1:9])), true
}

// ChildPayload：Depth(1) + Index(8) + Count(2 LE) + Digests(Count*16)。
func encodeChild(depth, index int, ds []Digest) []byte {
	p := make([]byte, 1+8+2+len(ds)*digestSize)
	p[0] = byte(depth)
	binary.LittleEndian.PutUint64(p[1:9], uint64(index))
	binary.LittleEndian.PutUint16(p[9:11], uint16(len(ds)))
	off := 11
	for i := range ds {
		putDigest(p[off:off+digestSize], ds[i])
		off += digestSize
	}
	return p
}

func decodeChild(p []byte) (depth int, index int, ds []Digest, ok bool) {
	if len(p) < 11 {
		return 0, 0, nil, false
	}
	depth = int(p[0])
	index = int(binary.LittleEndian.Uint64(p[1:9]))
	count := int(binary.LittleEndian.Uint16(p[9:11]))
	want := 11 + count*digestSize
	if len(p) != want {
		return 0, 0, nil, false
	}
	ds = make([]Digest, count)
	off := 11
	for i := 0; i < count; i++ {
		ds[i] = decodeDigest(p[off : off+digestSize])
		off += digestSize
	}
	return depth, index, ds, true
}

// FetchReqPayload：Count(4 LE) + Indices(Count*4 LE)。
func encodeFetchReq(indices []uint32) []byte {
	p := make([]byte, 4+len(indices)*4)
	binary.LittleEndian.PutUint32(p[0:4], uint32(len(indices)))
	for i, idx := range indices {
		binary.LittleEndian.PutUint32(p[4+i*4:8+i*4], idx)
	}
	return p
}

func decodeFetchReq(p []byte) (indices []uint32, ok bool) {
	if len(p) < 4 {
		return nil, false
	}
	count := int(binary.LittleEndian.Uint32(p[0:4]))
	if len(p) != 4+count*4 {
		return nil, false
	}
	indices = make([]uint32, count)
	for i := 0; i < count; i++ {
		indices[i] = binary.LittleEndian.Uint32(p[4+i*4 : 8+i*4])
	}
	return indices, true
}

// DonePayload：DiffBlocks(4 LE) + Code(1) = 5B。
func encodeDone(diffBlocks int, code byte) []byte {
	p := make([]byte, 5)
	binary.LittleEndian.PutUint32(p[0:4], uint32(diffBlocks))
	p[4] = code
	return p
}

func decodeDone(p []byte) (diffBlocks int, code byte, ok bool) {
	if len(p) != 5 {
		return 0, 0, false
	}
	return int(binary.LittleEndian.Uint32(p[0:4])), p[4], true
}

// decodeBlockFrame 解码 msgBlock 帧 payload：Index(4) + Fingerprint(16) + Data。
func decodeBlockFrame(p []byte) (index uint32, fp Digest, data []byte, ok bool) {
	if len(p) < 4+digestSize {
		return 0, Digest{}, nil, false
	}
	index = binary.LittleEndian.Uint32(p[0:4])
	fp = decodeDigest(p[4 : 4+digestSize])
	data = p[4+digestSize:]
	return index, fp, data, true
}
