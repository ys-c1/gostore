package reconcile

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// EnsureWorkload 确保 path 存在且大小恰为 size；缺失或大小不符时写入
// 确定性内容（无需随机源、可复现）。内容以 1MiB 为写块：4KiB 模板重复，
// 每个写块首 8 字节混入块序号，使各块指纹充分分化。
func EnsureWorkload(path string, size int64) error {
	if st, err := os.Stat(path); err == nil && st.Size() == size {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := f.Truncate(size); err != nil {
		return err
	}

	tmpl := make([]byte, 4096)
	for i := range tmpl {
		tmpl[i] = byte(i*31 + (i >> 3))
	}
	const chunk = 1 << 20
	buf := make([]byte, chunk)
	for off := int64(0); off < size; off += chunk {
		n := chunk
		if size-off < int64(chunk) {
			n = int(size - off)
		}
		for k := 0; k < n; k += len(tmpl) {
			end := k + len(tmpl)
			if end > n {
				end = n
			}
			copy(buf[k:end], tmpl[:end-k])
		}
		// 块序号混入前 8 字节（小端），保证相邻 1MiB 块内容不同。
		bi := uint64(off / chunk)
		for j := 0; j < 8 && j < n; j++ {
			buf[j] = byte(bi >> (8 * j))
		}
		if _, err := f.Write(buf[:n]); err != nil {
			return err
		}
	}
	return f.Sync()
}

// CopyFile 把 src 复制到 dst（覆盖），使用 1MiB 缓冲。
func CopyFile(dst, src string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	buf := make([]byte, 1<<20)
	if _, err := io.CopyBuffer(out, in, buf); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// MutateFileBlocks 把指定块整体改写为确定性的差异内容（每块填充随
// 块下标变化的字节），模拟副本上的块级损坏/分歧。
func MutateFileBlocks(path string, blockSize int, indices []uint32, fill byte) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	buf := make([]byte, blockSize)
	for _, idx := range indices {
		for j := range buf {
			buf[j] = fill ^ byte(uint32(idx)*7+uint32(j&255))
		}
		off := int64(idx) * int64(blockSize)
		n, err := f.WriteAt(buf, off)
		if err != nil {
			return err
		}
		if n != len(buf) {
			return fmt.Errorf("mutate: short write at block %d: %d/%d", idx, n, len(buf))
		}
	}
	return f.Sync()
}

// SHA256File 返回文件的 SHA-256 十六进制（验收后全量逐字节一致性核验）。
func SHA256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	buf := make([]byte, 1<<20)
	if _, err := io.CopyBuffer(h, f, buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// FilesSHA256Equal 全量比对两个文件内容（真实磁盘字节级验收）。
func FilesSHA256Equal(a, b string) (bool, error) {
	ha, err := SHA256File(a)
	if err != nil {
		return false, err
	}
	hb, err := SHA256File(b)
	if err != nil {
		return false, err
	}
	return ha == hb, nil
}

// CleanDir 删除并重建目录（重复运行时保证夹具干净）。
func CleanDir(dir string) error {
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return os.MkdirAll(dir, 0o755)
}
