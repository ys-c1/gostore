package reconcile

import (
	"context"
	"fmt"
	"io"
	"runtime"
	"strconv"
)

// 默认参数。块大小 1MiB：60GB 副本对应 61440 个块，
// 块指纹数组仅约 1MB；Fork=32 使摘要树高度为 4，
// 单差异块的剪枝路径只有 4 轮摘要交换。
const (
	DefaultBlockSize  = 1 << 20 // 1 MiB
	DefaultFanout     = 32
	DefaultFetchBatch = 256
	// DefaultWorkers 限制并行扫描 worker 数，避免缓冲与 CPU 过度占用。
	DefaultWorkers = 8
	// MaxWorkers 是硬上限（每个 worker 持有一个块缓冲）。
	MaxWorkers = 32
)

// Config 是核对引擎参数。零值经 withDefaults 补默认。
type Config struct {
	BlockSize  int
	Fanout     int
	Workers    int
	FetchBatch int
}

func (c Config) withDefaults() Config {
	if c.BlockSize <= 0 {
		c.BlockSize = DefaultBlockSize
	}
	if c.Fanout <= 0 {
		c.Fanout = DefaultFanout
	}
	if c.Workers <= 0 {
		w := runtime.GOMAXPROCS(0)
		if w > DefaultWorkers {
			w = DefaultWorkers
		}
		if w < 1 {
			w = 1
		}
		c.Workers = w
	}
	if c.Workers > MaxWorkers {
		c.Workers = MaxWorkers
	}
	if c.FetchBatch <= 0 {
		c.FetchBatch = DefaultFetchBatch
	}
	if c.FetchBatch > 4096 {
		c.FetchBatch = 4096
	}
	// 块大小只要求为正；生产默认 1MiB，测试可用小块。
	// 过大的块会被帧长度上限与 validate 拒绝。
	if c.BlockSize < 1 {
		c.BlockSize = DefaultBlockSize
	}
	if c.Fanout < 2 {
		c.Fanout = 2
	}
	if c.Fanout > 256 {
		c.Fanout = 256
	}
	return c
}

// validate 检查参数是否落在协议/内存预算可支持的范围。
func (c Config) validate() error {
	if c.BlockSize < 1 {
		return fmt.Errorf("reconcile: BlockSize must be positive, got %d", c.BlockSize)
	}
	// 块帧 payload = 4(下标)+16(指纹)+块数据；FrameReader 有 maxFramePayload 上限。
	if c.BlockSize+4+digestSize > maxFramePayload {
		return fmt.Errorf("reconcile: BlockSize %d exceeds frame limit %d",
			c.BlockSize, maxFramePayload-4-digestSize)
	}
	if c.Fanout < 2 || c.Fanout > 256 {
		return fmt.Errorf("reconcile: Fanout must be in [2,256], got %d", c.Fanout)
	}
	return nil
}

// BlockCount 返回大小为 size 的副本按 blockSize 切分后的块数（末块可能短）。
func BlockCount(size int64, blockSize int) int {
	return int((size + int64(blockSize) - 1) / int64(blockSize))
}

// BlockLength 返回第 i 个块的真实字节数（末块可能短于 BlockSize）。
func BlockLength(size int64, blockSize int, i int) int {
	start := int64(i) * int64(blockSize)
	rem := size - start
	if rem <= 0 {
		return 0
	}
	if rem > int64(blockSize) {
		return blockSize
	}
	return int(rem)
}

// Tree 是副本的分层摘要树。
//
// byDepth[0] 是根（长度 1）；byDepth[d] 是距根深度 d 的节点；
// byDepth[H] 是叶子，长度恰为 BlockCount，叶子 i 即第 i 个块的 Fingerprint。
// 节点 (d,idx) 的子节点位于 byDepth[d+1][idx*Fanout : ...]。
type Tree struct {
	BlockSize  int
	Fanout     int
	Size       int64
	BlockCount int
	// byDepth 按根到叶排列。
	byDepth [][]Digest
}

// Root 返回根摘要。
func (t *Tree) Root() Digest { return t.byDepth[0][0] }

// Depth 返回叶子深度 H（根为 0）。
func (t *Tree) Depth() int { return len(t.byDepth) - 1 }

// Leaf 返回第 i 个块的指纹。
func (t *Tree) Leaf(i int) Digest { return t.byDepth[len(t.byDepth)-1][i] }

// level 返回距根 depth 层的摘要切片。
func (t *Tree) level(depth int) []Digest { return t.byDepth[depth] }

// ChildCount 返回节点 (depth,index) 的实际子节点数。
func (t *Tree) ChildCount(depth, index int) int {
	if depth >= t.Depth() {
		return 0
	}
	childLevel := t.byDepth[depth+1]
	start := index * t.Fanout
	if start >= len(childLevel) {
		return 0
	}
	end := start + t.Fanout
	if end > len(childLevel) {
		end = len(childLevel)
	}
	return end - start
}

// Children 返回节点 (depth,index) 的子摘要切片（不拷贝，调用方只读）。
func (t *Tree) Children(depth, index int) []Digest {
	childLevel := t.byDepth[depth+1]
	start := index * t.Fanout
	end := start + t.Fanout
	if end > len(childLevel) {
		end = len(childLevel)
	}
	return childLevel[start:end]
}

// ScanStats 是一次并行建库的统计。
type ScanStats struct {
	Blocks         int
	Bytes          int64
	Workers        int
	DurationNS     int64
	HashDurationNS int64 // 各 worker 哈希耗时之和（并行口径）
}

// BuildTree 并行扫描整个副本并构建摘要树。
// 每个 worker 持有独立块缓冲；叶子结果按固定下标写入，无共享竞争。
func BuildTree(ctx context.Context, s Store, cfg Config) (*Tree, ScanStats, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, ScanStats{}, err
	}
	size := s.Size()
	n := BlockCount(size, cfg.BlockSize)
	stats := ScanStats{Blocks: n, Bytes: size, Workers: cfg.Workers}

	start := nowNano()
	leaves := make([]Digest, n)

	if n > 0 {
		jobs := make(chan int)
		errCh := make(chan error, cfg.Workers)
		// 用 per-worker 统计避免原子竞争。
		type workerStat struct{ hashNS int64 }
		statCh := make(chan workerStat, cfg.Workers)

		for w := 0; w < cfg.Workers; w++ {
			go func() {
				buf := make([]byte, cfg.BlockSize)
				var hns int64
				for i := range jobs {
					bl := BlockLength(size, cfg.BlockSize, i)
					p := buf[:bl]
					off := int64(i) * int64(cfg.BlockSize)
					nr, err := s.ReadAt(p, off)
					if err != nil && err != io.EOF {
						errCh <- err
						statCh <- workerStat{hns}
						return
					}
					if nr != bl {
						errCh <- &shortReadError{index: i, want: bl, got: nr, err: err}
						statCh <- workerStat{hns}
						return
					}
					h0 := nowNano()
					leaves[i] = Fingerprint(p[:nr])
					hns += nowNano() - h0
				}
				statCh <- workerStat{hns}
			}()
		}

		for i := 0; i < n; i++ {
			select {
			case <-ctx.Done():
				close(jobs)
				return nil, stats, ctx.Err()
			case jobs <- i:
			}
		}
		close(jobs)

		// 先收齐每个 worker 的统计（statCh 由 worker 退出前发送，
		// 而错误发送先于统计发送；errCh 带缓冲不会阻塞 worker）。
		for w := 0; w < cfg.Workers; w++ {
			st := <-statCh
			stats.HashDurationNS += st.hashNS
		}
		// 所有 worker 已退出，排空错误通道取第一个错误。
		var firstErr error
		for {
			select {
			case err := <-errCh:
				if firstErr == nil {
					firstErr = err
				}
			default:
				goto drained
			}
		}
	drained:
		if firstErr != nil {
			return nil, stats, firstErr
		}
	}

	// 自底向上构建内部节点（节点总数约 N/(F-1)，顺序执行即可）。
	bottomUp := [][]Digest{leaves}
	current := leaves
	for len(current) > 1 {
		nextLen := (len(current) + cfg.Fanout - 1) / cfg.Fanout
		next := make([]Digest, nextLen)
		for i := 0; i < nextLen; i++ {
			start := i * cfg.Fanout
			end := start + cfg.Fanout
			if end > len(current) {
				end = len(current)
			}
			next[i] = NodeDigest(current[start:end])
		}
		bottomUp = append(bottomUp, next)
		current = next
	}

	// 反转为根到叶排列。
	var byDepth [][]Digest
	if n == 0 {
		// 空副本：根是“无子节点”的域分隔摘要，保证 Root() 可用且两端一致。
		byDepth = [][]Digest{{NodeDigest(nil)}}
	} else {
		byDepth = make([][]Digest, len(bottomUp))
		for d := range bottomUp {
			byDepth[len(bottomUp)-1-d] = bottomUp[d]
		}
	}

	stats.DurationNS = nowNano() - start
	return &Tree{
		BlockSize:  cfg.BlockSize,
		Fanout:     cfg.Fanout,
		Size:       size,
		BlockCount: n,
		byDepth:    byDepth,
	}, stats, nil
}

// shortReadError 表示块读取字节数不足。
type shortReadError struct {
	index int
	want  int
	got   int
	err   error
}

func (e *shortReadError) Error() string {
	return "reconcile: block read short at index " + strconv.Itoa(e.index) +
		": want " + strconv.Itoa(e.want) + " got " + strconv.Itoa(e.got) +
		" (" + e.err.Error() + ")"
}

func (e *shortReadError) Unwrap() error { return e.err }
