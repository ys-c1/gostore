package reconcile

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
)

// ErrSizeMismatch 表示两副本长度不一致。本实现面向等长卷（两副本各 60GB）；
// 变长副本的网格填充是独立扩展点。
var ErrSizeMismatch = errors.New("reconcile: replica sizes differ")

// coord 是摘要树节点坐标（depth 距根，index 为该层下标）。
type coord struct {
	depth int
	index int
}

// Report 是一次核对的完整结果与计量。
type Report struct {
	// 规模与参数
	SourceSize  int64 `json:"source_size_bytes"`
	TargetSize  int64 `json:"target_size_bytes"`
	BlockSize   int   `json:"block_size"`
	Fanout      int   `json:"fanout"`
	TotalBlocks int   `json:"total_blocks"`
	TreeDepth   int   `json:"tree_depth"`
	ScanWorkers int   `json:"scan_workers"`

	// 差异计划
	DiffBlocks  int      `json:"diff_blocks"`
	DiffBytes   int64    `json:"diff_bytes"` // 差异块真实载荷字节之和（分母口径）
	DiffIndices []uint32 `json:"diff_indices"`

	// 传输计量（CountingConn 实测，含帧头与所有报文）
	WireBytes           int64 `json:"wire_bytes"`
	TargetToSourceBytes int64 `json:"target_to_source_bytes"`
	SourceToTargetBytes int64 `json:"source_to_target_bytes"`
	BlockDataBytes      int64 `json:"block_data_bytes"`       // 差异块裸载荷
	BlockFrameWireBytes int64 `json:"block_frame_wire_bytes"` // 块帧占用的全部线报字节
	ControlBytes        int64 `json:"control_bytes"`          // WireBytes - BlockFrameWireBytes
	Messages            int64 `json:"messages"`

	// 耗时与修复
	ElapsedNS      int64 `json:"elapsed_ns"`
	ElapsedMS      int64 `json:"elapsed_ms"`
	TargetScanMS   int64 `json:"target_scan_ms"`
	SourceScanMS   int64 `json:"source_scan_ms"`
	VerifiedBlocks int   `json:"verified_blocks"`
	Repaired       bool  `json:"repaired"`
}

// OverheadRatio 返回 总传输量 / 不一致块字节数。
// 验收门限 1.2：WireBytes <= 1.2 * DiffBytes。
// 完全一致时 DiffBytes=0，返回 0 并由调用方走独立的“边界”判据。
func (r *Report) OverheadRatio() float64 {
	if r.DiffBytes <= 0 {
		return 0
	}
	return float64(r.WireBytes) / float64(r.DiffBytes)
}

// Reconcile 在内存中接通一对真实帧连接（net.Pipe，全双工、同步、
// 字节确实经过 Read/Write 与计数包装），并发运行 Source/Target 两个对等角色，
// 把 dst 修复成与 src 一致。返回的 Report 含精确传输计量。
//
// 该函数对不可变 src 可被多个会话并发调用；每个会话拥有独立连接、
// 树与缓冲，引擎本身无会话级可变状态。
func Reconcile(ctx context.Context, src Store, dst WritableStore, cfg Config) (*Report, error) {
	cfg = cfg.withDefaults()
	if src.Size() != dst.Size() {
		return nil, fmt.Errorf("%w: source=%d target=%d", ErrSizeMismatch, src.Size(), dst.Size())
	}

	cTarget, cSource := net.Pipe()
	ccTarget := &CountingConn{Conn: cTarget} // Target 端（发起方，接 dst）
	ccSource := &CountingConn{Conn: cSource} // Source 端（应答方，接 src）

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// ctx 取消时强拆连接，让阻塞在 ReadFrame 的对端退出。
	stopAfter := context.AfterFunc(ctx, func() {
		_ = cTarget.Close()
		_ = cSource.Close()
	})
	defer stopAfter()

	type sourceOutcome struct {
		stats ScanStats
		err   error
	}
	sourceCh := make(chan sourceOutcome, 1)
	go func() {
		stats, err := runSource(ctx, ccSource, src, cfg)
		sourceCh <- sourceOutcome{stats: stats, err: err}
	}()

	rep := &Report{
		SourceSize:  src.Size(),
		TargetSize:  dst.Size(),
		BlockSize:   cfg.BlockSize,
		Fanout:      cfg.Fanout,
		ScanWorkers: cfg.Workers,
		DiffIndices: []uint32{},
	}

	tStart := nowNano()
	tStats, tErr := runTarget(ctx, ccTarget, dst, cfg, rep)
	rep.ElapsedNS = nowNano() - tStart
	rep.ElapsedMS = ms(rep.ElapsedNS)
	rep.TargetScanMS = ms(tStats.DurationNS)

	out := <-sourceCh
	rep.SourceScanMS = ms(out.stats.DurationNS)
	rep.TreeDepth = 0 // 由 Target 树填充（runTarget 内已可设置，这里兜底）

	rep.TargetToSourceBytes = ccTarget.WrittenBytes()
	rep.SourceToTargetBytes = ccSource.WrittenBytes()
	rep.WireBytes = rep.TargetToSourceBytes + rep.SourceToTargetBytes
	rep.ControlBytes = rep.WireBytes - rep.BlockFrameWireBytes

	_ = cTarget.Close()
	_ = cSource.Close()

	if tErr != nil {
		return rep, errors.Join(tErr, out.err)
	}
	if out.err != nil {
		return rep, out.err
	}
	return rep, nil
}

// ReconcileFiles 是文件副本的便捷入口：sourcePath 只读，targetPath 读写修复。
func ReconcileFiles(ctx context.Context, sourcePath, targetPath string, cfg Config) (*Report, error) {
	src, err := OpenFileStore(sourcePath, false)
	if err != nil {
		return nil, err
	}
	defer src.Close()
	dst, err := OpenFileStore(targetPath, true)
	if err != nil {
		return nil, err
	}
	defer dst.Close()
	return Reconcile(ctx, src, dst, cfg)
}

// runSource 是应答端：建源树，按 Target 请求提供根、子摘要与差异块。
func runSource(ctx context.Context, conn net.Conn, src Store, cfg Config) (ScanStats, error) {
	_ = ctx
	tree, stats, err := BuildTree(context.Background(), src, cfg)
	if err != nil {
		return stats, err
	}
	fr := NewFrameReader(conn)
	fw := NewFrameWriter(conn)
	blockBuf := make([]byte, cfg.BlockSize)

	for {
		typ, payload, err := fr.ReadFrame()
		if err != nil {
			return stats, err
		}
		switch typ {
		case msgRootReq:
			bs, fanout, size, ok := decodeRootReq(payload)
			if !ok || bs != cfg.BlockSize || fanout != cfg.Fanout || size != src.Size() {
				return stats, fmt.Errorf("source: invalid RootReq (ok=%v bs=%d f=%d size=%d src=%d)",
					ok, bs, fanout, size, src.Size())
			}
			if err := fw.WriteFrame(msgRoot, encodeRoot(src.Size(), cfg, tree.Root())); err != nil {
				return stats, err
			}

		case msgChildReq:
			depth, index, ok := decodeChildReq(payload)
			if !ok {
				return stats, errors.New("source: bad ChildReq payload")
			}
			if depth < 0 || depth >= tree.Depth() || index < 0 || index >= len(tree.level(depth)) {
				return stats, fmt.Errorf("source: ChildReq coordinate out of range depth=%d index=%d", depth, index)
			}
			children := tree.Children(depth, index)
			if err := fw.WriteFrame(msgChild, encodeChild(depth, index, children)); err != nil {
				return stats, err
			}

		case msgFetchReq:
			indices, ok := decodeFetchReq(payload)
			if !ok {
				return stats, errors.New("source: bad FetchReq payload")
			}
			for _, idx := range indices {
				i := int(idx)
				if i < 0 || i >= tree.BlockCount {
					return stats, fmt.Errorf("source: fetch index out of range: %d", idx)
				}
				bl := BlockLength(tree.Size, cfg.BlockSize, i)
				p := blockBuf[:bl]
				off := int64(i) * int64(cfg.BlockSize)
				nr, rerr := src.ReadAt(p, off)
				if rerr != nil && rerr != io.EOF {
					return stats, rerr
				}
				if nr != bl {
					return stats, &shortReadError{index: i, want: bl, got: nr, err: rerr}
				}
				// 指纹直接用建库时对同一块字节计算的叶子摘要。
				if err := fw.WriteBlockFrame(idx, tree.Leaf(i), p[:nr]); err != nil {
					return stats, err
				}
			}

		case msgDone:
			return stats, nil

		default:
			return stats, fmt.Errorf("source: unknown message type %d", typ)
		}
	}
}

// runTarget 是发起端：建目标树，自顶向下剪枝得到差异块，拉取并校验修复。
func runTarget(ctx context.Context, conn net.Conn, dst WritableStore, cfg Config, rep *Report) (ScanStats, error) {
	tree, stats, err := BuildTree(ctx, dst, cfg)
	if err != nil {
		return stats, err
	}
	rep.TotalBlocks = tree.BlockCount
	rep.TreeDepth = tree.Depth()

	fr := NewFrameReader(conn)
	fw := NewFrameWriter(conn)
	sentFrames, recvFrames := 0, 0
	send := func(typ byte, payload []byte) error {
		sentFrames++
		return fw.WriteFrame(typ, payload)
	}
	recv := func() (byte, []byte, error) {
		recvFrames++
		return fr.ReadFrame()
	}

	// 1) 交换根与参数。
	if err := send(msgRootReq, encodeRootReq(cfg, dst.Size())); err != nil {
		return stats, err
	}
	typ, payload, err := recv()
	if err != nil {
		return stats, err
	}
	if typ != msgRoot {
		return stats, fmt.Errorf("target: expected Root frame, got type %d", typ)
	}
	srcSize, bs, fanout, srcRoot, ok := decodeRoot(payload)
	if !ok {
		return stats, errors.New("target: bad Root payload")
	}
	if bs != cfg.BlockSize || fanout != cfg.Fanout {
		return stats, fmt.Errorf("target: protocol params mismatch: local bs=%d f=%d remote bs=%d f=%d",
			cfg.BlockSize, cfg.Fanout, bs, fanout)
	}
	if srcSize != dst.Size() {
		return stats, fmt.Errorf("%w: target=%d source=%d", ErrSizeMismatch, dst.Size(), srcSize)
	}

	// 边界快路径：两边根摘要一致 => 完全一致，不发起任何子树请求与块传输。
	if srcRoot == tree.Root() {
		rep.DiffBlocks = 0
		rep.DiffBytes = 0
		rep.DiffIndices = []uint32{}
		if err := send(msgDone, encodeDone(0, 0)); err != nil {
			return stats, err
		}
		rep.Messages = int64(sentFrames + recvFrames)
		return stats, nil
	}

	// 2) 自顶向下剪枝：只对摘要不一致的节点请求子向量，按位置比对。
	var diffs []uint32
	queue := []coord{{depth: 0, index: 0}}
	for len(queue) > 0 {
		c := queue[0]
		queue = queue[1:]

		if c.depth >= tree.Depth() {
			diffs = append(diffs, uint32(c.index))
			continue
		}

		if err := send(msgChildReq, encodeChildReq(c.depth, c.index)); err != nil {
			return stats, err
		}
		ctyp, cpayload, cerr := recv()
		if cerr != nil {
			return stats, cerr
		}
		if ctyp != msgChild {
			return stats, fmt.Errorf("target: expected Child frame, got type %d", ctyp)
		}
		depth, index, ds, ok := decodeChild(cpayload)
		if !ok || depth != c.depth || index != c.index {
			return stats, errors.New("target: Child response does not match request coordinate")
		}

		childDepth := c.depth + 1
		ownLevel := tree.level(childDepth)
		for j, remote := range ds {
			childIdx := c.index*cfg.Fanout + j
			if childIdx >= len(ownLevel) {
				break // 等长副本下不会发生；防御性截断
			}
			if remote == ownLevel[childIdx] {
				continue // 该子树完全一致，剪枝
			}
			if childDepth == tree.Depth() {
				diffs = append(diffs, uint32(childIdx))
			} else {
				queue = append(queue, coord{depth: childDepth, index: childIdx})
			}
		}
	}

	sort.Slice(diffs, func(i, j int) bool { return diffs[i] < diffs[j] })
	diffs = dedupUint32(diffs)

	rep.DiffIndices = diffs
	rep.DiffBlocks = len(diffs)
	var diffBytes int64
	for _, i := range diffs {
		diffBytes += int64(BlockLength(dst.Size(), cfg.BlockSize, int(i)))
	}
	rep.DiffBytes = diffBytes

	// 3) 分批拉取差异块；逐块校验 128bit 指纹后按偏移写入。
	verified := 0
	for start := 0; start < len(diffs); start += cfg.FetchBatch {
		end := start + cfg.FetchBatch
		if end > len(diffs) {
			end = len(diffs)
		}
		batch := diffs[start:end]

		if err := send(msgFetchReq, encodeFetchReq(batch)); err != nil {
			return stats, err
		}
		for _, wantIdx := range batch {
			btyp, bpayload, berr := recv()
			if berr != nil {
				return stats, berr
			}
			if btyp != msgBlock {
				return stats, fmt.Errorf("target: expected Block frame, got type %d", btyp)
			}
			idx, fp, data, ok := decodeBlockFrame(bpayload)
			if !ok {
				return stats, errors.New("target: bad Block payload")
			}
			if idx != wantIdx {
				return stats, fmt.Errorf("target: block order mismatch: want %d got %d", wantIdx, idx)
			}
			// 传输完整性：重算指纹必须与源端随块声明的指纹一致。
			if Fingerprint(data) != fp {
				return stats, fmt.Errorf("target: block %d fingerprint verification failed", idx)
			}
			wantLen := BlockLength(dst.Size(), cfg.BlockSize, int(idx))
			if len(data) != wantLen {
				return stats, fmt.Errorf("target: block %d length mismatch: want %d got %d", idx, wantLen, len(data))
			}
			off := int64(idx) * int64(cfg.BlockSize)
			n, werr := dst.WriteAt(data, off)
			if werr != nil {
				return stats, werr
			}
			if n != len(data) {
				return stats, fmt.Errorf("target: block %d short write: %d/%d", idx, n, len(data))
			}
			rep.BlockDataBytes += int64(len(data))
			rep.BlockFrameWireBytes += int64(frameHeaderLen + len(bpayload))
			verified++
		}
	}

	rep.VerifiedBlocks = verified
	rep.Repaired = len(diffs) == 0 || verified == len(diffs)

	if err := send(msgDone, encodeDone(len(diffs), 0)); err != nil {
		return stats, err
	}
	rep.Messages = int64(sentFrames + recvFrames)
	return stats, nil
}

func dedupUint32(in []uint32) []uint32 {
	if len(in) == 0 {
		return []uint32{}
	}
	out := in[:1]
	for _, v := range in[1:] {
		if v != out[len(out)-1] {
			out = append(out, v)
		}
	}
	return out
}
