package migrate

import (
	"context"
	"errors"
	"hash"
	"io"
)

// 默认搬迁块大小：1 MiB。常驻内存只与块大小有关，与搬迁总量无关，
// 搬 200GB 和搬 1MB 用的是同一块缓冲。
const DefaultChunkSize = 1 << 20

// Stats 是一次搬迁的统计。
type Stats struct {
	Bytes       int64  // 实际搬运的字节数
	Chunks      int64  // 完整/不完整块的次数
	GatedChunks int64  // 走过 IO 闸门的块数
	Limited     bool   // 是否挂了限速器
	Checksum    []byte // 源端数据校验和（未挂哈希时为 nil）
}

// Mover 把一个字节流从源搬到目标，逐块经过限速器与 IO 闸门。
// 全程只持有一块 ChunkSize 大小的复用缓冲，不随数据量增长。
type Mover struct {
	// Limiter 为 nil 表示不限速。
	Limiter *Limiter
	// Sched 为 nil 表示不经 IO 闸门。
	Sched *Scheduler
	// ChunkSize<=0 时取 DefaultChunkSize。
	ChunkSize int
	// Hash 非 nil 时对源数据流式求校验和，结果放在 Stats.Checksum。
	Hash hash.Hash
}

// ErrSizeMismatch 表示实际搬完的字节数与期望大小不一致。
var ErrSizeMismatch = errors.New("migrate: copied bytes do not match expected size")

// Copy 从 src 读取 expectBytes 字节写入 dst。
//
// expectBytes<0 表示读到 EOF 为止；>=0 时多读或提前 EOF 都算失败，
// 保证“搬完的字节数与目标一致”。expectBytes==0 直接成功，
// 不申请配额、不碰闸门、不分配块缓冲——没有数据要搬时零开销。
func (m *Mover) Copy(ctx context.Context, src io.Reader, dst io.Writer, expectBytes int64) (Stats, error) {
	var st Stats
	st.Limited = m.Limiter != nil
	if expectBytes == 0 {
		return st, ctx.Err()
	}

	chunk := m.ChunkSize
	if chunk <= 0 {
		chunk = DefaultChunkSize
	}
	buf := make([]byte, chunk)

	for {
		if err := ctx.Err(); err != nil {
			return st, err
		}
		// 最后一块按剩余量截断，多读一律报错。
		want := len(buf)
		if expectBytes >= 0 {
			remain := expectBytes - st.Bytes
			if remain == 0 {
				if err := m.verifyTail(src); err != nil {
					return st, err
				}
				if m.Hash != nil {
					st.Checksum = m.Hash.Sum(nil)
				}
				return st, nil
			}
			if int64(want) > remain {
				want = int(remain)
			}
		}

		nr, readErr := io.ReadFull(src, buf[:want])
		if nr > 0 {
			data := buf[:nr]

			// 1) 先申请速率配额，再请求设备准入，避免占着设备等令牌。
			if m.Limiter != nil {
				if err := m.Limiter.WaitN(ctx, int64(nr)); err != nil {
					return st, err
				}
			}
			// 2) 经前台优先闸门下发读写，块大小即前台尾延迟上界。
			if m.Sched != nil {
				st.GatedChunks++
				err := m.Sched.Background(ctx, func() error {
					return writeAll(dst, data)
				})
				if err != nil {
					return st, err
				}
			} else if err := writeAll(dst, data); err != nil {
				return st, err
			}

			if m.Hash != nil {
				m.Hash.Write(data)
			}
			st.Bytes += int64(nr)
			st.Chunks++
		}

		if readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				if expectBytes >= 0 && st.Bytes != expectBytes {
					return st, ErrSizeMismatch
				}
				if m.Hash != nil {
					st.Checksum = m.Hash.Sum(nil)
				}
				return st, nil
			}
			return st, readErr
		}
		if expectBytes >= 0 && st.Bytes > expectBytes {
			return st, ErrSizeMismatch
		}
	}
}

// verifyTail 在期望字节已搬完后确认源端没有多余数据。
func (m *Mover) verifyTail(src io.Reader) error {
	var probe [1]byte
	n, err := src.Read(probe[:])
	if n > 0 {
		return ErrSizeMismatch
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
