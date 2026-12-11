package reconcile

import (
	"context"
	"sort"
)

// LegacySegmentSize 是事故中旧方案的整段摘要粒度：1GiB。
const LegacySegmentSize int64 = 1 << 30

// LegacyPlan 是旧“1GB 整段摘要直接比对、不一致整段重传”方案的计量模型。
type LegacyPlan struct {
	SegmentSize    int64 `json:"segment_size"`
	SegmentCount   int   `json:"segment_count"`
	DiffSegments   []int `json:"diff_segments"`
	DiffSegmentCnt int   `json:"diff_segment_count"`
	// RetransmitBytes 是旧方案实际重传的字节：每个不一致段整段（末段按真实长度）。
	RetransmitBytes int64 `json:"retransmit_bytes"`
	// DigestBytes 是每段一个摘要时摘要交换的字节数（按 16B 指纹计，单向一份）。
	DigestBytes int64 `json:"digest_bytes"`
}

// LegacyReconcile 真实扫描两个副本，按 segmentSize 切整段并用 Fingerprint
// 比较段摘要，复现旧方案的差异段与整段重传量。用于对照有效性证据。
func LegacyReconcile(ctx context.Context, src, dst Store, segmentSize int64) (*LegacyPlan, error) {
	if segmentSize <= 0 {
		segmentSize = LegacySegmentSize
	}
	size := src.Size()
	n := BlockCount(size, int(segmentSize))
	segCfg := Config{BlockSize: int(segmentSize), Fanout: 2, Workers: 4}.withDefaults()
	srcTree, _, err := BuildTree(ctx, src, segCfg)
	if err != nil {
		return nil, err
	}
	dstTree, _, err := BuildTree(ctx, dst, segCfg)
	if err != nil {
		return nil, err
	}
	p := &LegacyPlan{SegmentSize: segmentSize, SegmentCount: n}
	for i := 0; i < n; i++ {
		if srcTree.Leaf(i) != dstTree.Leaf(i) {
			p.DiffSegments = append(p.DiffSegments, i)
			p.DiffSegmentCnt++
			p.RetransmitBytes += int64(BlockLength(size, int(segmentSize), i))
		}
	}
	p.DigestBytes = int64(n * digestSize)
	return p, nil
}

// LegacyPlanFromBlockDiffs 在不重新扫描的情况下，根据新引擎发现的差异块下标
// 推算旧 1GB 段方案的行为：任何差异块所在的整段都要重传。
// 这精确复现题面形态——每个 1GB 段里坏一个 1MiB 块 => 60 个段全不一致 => 传 60GB。
func LegacyPlanFromBlockDiffs(totalSize int64, blockSize int, diffBlockIndices []uint32, segmentSize int64) *LegacyPlan {
	if segmentSize <= 0 {
		segmentSize = LegacySegmentSize
	}
	segCount := BlockCount(totalSize, int(segmentSize))
	touched := make(map[int]struct{})
	for _, bi := range diffBlockIndices {
		seg := int(int64(bi) * int64(blockSize) / segmentSize)
		if seg >= segCount {
			seg = segCount - 1
		}
		touched[seg] = struct{}{}
	}
	p := &LegacyPlan{SegmentSize: segmentSize, SegmentCount: segCount,
		DiffSegmentCnt: len(touched), DigestBytes: int64(segCount * digestSize)}
	for seg := range touched {
		p.DiffSegments = append(p.DiffSegments, seg)
		p.RetransmitBytes += int64(BlockLength(totalSize, int(segmentSize), seg))
	}
	// 稳定输出下标顺序（map 遍历无序）。
	sort.Ints(p.DiffSegments)
	return p
}
