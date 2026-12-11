package reconcile

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// testConfig 是快测用小块配置（正确性/并发用）。
func testConfig() Config {
	return Config{BlockSize: 64, Fanout: 4, Workers: 2, FetchBatch: 8}.withDefaults()
}

// realisticConfig 用验收口径的 1MiB 块（计量门限在该粒度下才有意义）。
func realisticConfig() Config {
	return Config{BlockSize: 1 << 20, Fanout: 32, Workers: 4, FetchBatch: 256}.withDefaults()
}

// makePattern 生成确定性伪随机内容。
func makePattern(n int, seed byte) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(int(seed)*131 + i*17 + (i >> 5))
	}
	return b
}

// mutateBlocks 返回一份副本，并把指定块整体改写为不同内容。
func mutateBlocks(src []byte, blockSize int, indices []uint32, fill byte) []byte {
	dst := append([]byte(nil), src...)
	for _, i := range indices {
		start := int(i) * blockSize
		end := start + blockSize
		if end > len(dst) {
			end = len(dst)
		}
		for j := start; j < end; j++ {
			dst[j] = fill ^ byte(j*7+int(i))
		}
	}
	return dst
}

func TestReconcileIdenticalFastPath(t *testing.T) {
	for _, size := range []int{0, 1, 63, 64, 65, 4096, 4097} {
		t.Run("size", func(t *testing.T) {
			src := NewMemStore(makePattern(size, 1))
			dst := NewMemStore(append([]byte(nil), src.data...))
			rep, err := Reconcile(context.Background(), src, dst, testConfig())
			if err != nil {
				t.Fatalf("核对失败: %v", err)
			}
			if rep.DiffBlocks != 0 || rep.DiffBytes != 0 || len(rep.DiffIndices) != 0 {
				t.Fatalf("完全一致不应有差异: %+v", rep)
			}
			// 边界快路径只有 RootReq(18) + Root(34) + Done(10) = 62 线报字节。
			if rep.WireBytes != 62 {
				t.Fatalf("一致边界线报字节应为 62，got %d", rep.WireBytes)
			}
			if rep.Messages != 3 {
				t.Fatalf("一致边界应只有 3 帧，got %d", rep.Messages)
			}
			if !bytes.Equal(dst.Bytes(), src.Bytes()) {
				t.Fatal("一致副本被改动")
			}
		})
	}
}

func TestReconcileSingleByteMutation(t *testing.T) {
	const bs = 64
	size := 4096 + 17 // 含非整块末块
	srcData := makePattern(size, 9)
	src := NewMemStore(srcData)

	dstData := append([]byte(nil), srcData...)
	dstData[1000] ^= 0x80 // 落在块 15（[960,1024)）
	dst := NewMemStore(dstData)

	rep, err := Reconcile(context.Background(), src, dst, Config{BlockSize: bs, Fanout: 4, Workers: 2})
	if err != nil {
		t.Fatalf("核对失败: %v", err)
	}
	if len(rep.DiffIndices) != 1 || rep.DiffIndices[0] != 15 {
		t.Fatalf("应只发现块 15，got %v", rep.DiffIndices)
	}
	wantLen := BlockLength(int64(size), bs, 15)
	if rep.DiffBytes != int64(wantLen) || rep.BlockDataBytes != int64(wantLen) {
		t.Fatalf("差异字节计量错误: diff=%d payload=%d want=%d", rep.DiffBytes, rep.BlockDataBytes, wantLen)
	}
	if rep.VerifiedBlocks != 1 || !rep.Repaired {
		t.Fatalf("应校验并修复 1 块: verified=%d repaired=%v", rep.VerifiedBlocks, rep.Repaired)
	}
	if !bytes.Equal(dst.Bytes(), srcData) {
		t.Fatal("修复后两副本内容不一致")
	}
}

func TestReconcileScatteredAndLastBlock(t *testing.T) {
	const bs = 128
	size := 300 * bs // 整倍数
	srcData := makePattern(size, 3)
	diff := []uint32{0, 1, 7, 137, 299}
	dstData := mutateBlocks(srcData, bs, diff, 0x5A)
	// 再在末块（299）改一个字节，验证末块短/等长处理与整体修复。
	dst := NewMemStore(dstData)
	src := NewMemStore(srcData)

	rep, err := Reconcile(context.Background(), src, dst, Config{BlockSize: bs, Fanout: 8, Workers: 3})
	if err != nil {
		t.Fatalf("核对失败: %v", err)
	}
	if !equalUint32(rep.DiffIndices, diff) {
		t.Fatalf("差异块集合错误: got %v want %v", rep.DiffIndices, diff)
	}
	if rep.DiffBlocks != len(diff) {
		t.Fatalf("DiffBlocks=%d", rep.DiffBlocks)
	}
	if rep.BlockDataBytes != rep.DiffBytes {
		t.Fatalf("实际块载荷 %d 应等于不一致量 %d", rep.BlockDataBytes, rep.DiffBytes)
	}
	if !bytes.Equal(dst.Bytes(), srcData) {
		t.Fatal("修复后内容不一致")
	}
	// 除差异块外不应有任何块载荷传输。
	if rep.BlockDataBytes != int64(len(diff)*bs) {
		t.Fatalf("只应传输 %d 个整块，实际载荷 %d", len(diff), rep.BlockDataBytes)
	}
}

func TestReconcileRatioGateAtRealBlockSize(t *testing.T) {
	// 验收门限：WireBytes <= 1.2 * DiffBytes，在 1MiB 块粒度下验证
	// 单块差异（最苛刻的元数据/差异比）与半数块差异两种形态。
	cfg := realisticConfig()
	size := 16 << 20 // 16 MiB => 16 个 1MiB 块
	srcData := makePattern(size, 7)

	for _, diff := range [][]uint32{{3}, {0, 1, 2, 3, 4, 5, 6, 7}} {
		name := "one"
		if len(diff) > 1 {
			name = "half"
		}
		t.Run(name, func(t *testing.T) {
			dstData := mutateBlocks(srcData, cfg.BlockSize, diff, 0xA5)
			src := NewMemStore(srcData)
			dst := NewMemStore(dstData)
			rep, err := Reconcile(context.Background(), src, dst, cfg)
			if err != nil {
				t.Fatalf("核对失败: %v", err)
			}
			if !bytes.Equal(dst.Bytes(), srcData) {
				t.Fatal("修复后不一致")
			}
			ratio := rep.OverheadRatio()
			t.Logf("diff=%d blocks diffBytes=%d wire=%d ratio=%.5f control=%d",
				len(diff), rep.DiffBytes, rep.WireBytes, ratio, rep.ControlBytes)
			if ratio > 1.2 {
				t.Fatalf("传输量/不一致量=%.4f 超过 1.2: wire=%d diff=%d", ratio, rep.WireBytes, rep.DiffBytes)
			}
			// 1MiB 块粒度下元数据开销应远低于 20%，留足环境余量。
			if ratio > 1.02 {
				t.Fatalf("开销比 %.5f 超出预期紧界 1.02", ratio)
			}
		})
	}
}

func TestConcurrentReconcileObservedCounts(t *testing.T) {
	// 验收第 5 条：并发核对观测到的块数一致。
	// 同一个只读 Source 被多个会话共享；每个会话持有独立的变异 Target，
	// 并发跑完后各会话观测到的 TotalBlocks/DiffBlocks/DiffBytes/DiffIndices
	// 必须与顺序参照完全一致，且各自修复正确。
	const bs = 64 << 10 // 64KiB
	size := 4 << 20     // 4MiB => 64 块
	srcData := makePattern(size, 11)
	diff := []uint32{2, 17, 33, 50, 63}
	mutated := mutateBlocks(srcData, bs, diff, 0x3C)

	src := NewMemStore(srcData) // 共享只读源（MemStore 读带 RLock）

	// 顺序参照。
	refDst := NewMemStore(append([]byte(nil), mutated...))
	ref, err := Reconcile(context.Background(), src, refDst, Config{BlockSize: bs, Fanout: 16, Workers: 2})
	if err != nil {
		t.Fatalf("参照核对失败: %v", err)
	}
	if !bytes.Equal(refDst.Bytes(), srcData) {
		t.Fatal("参照修复失败")
	}

	const sessions = 8
	var wg sync.WaitGroup
	errCh := make(chan error, sessions)
	var mu sync.Mutex
	var reports []*Report
	for g := 0; g < sessions; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dst := NewMemStore(append([]byte(nil), mutated...))
			rep, rerr := Reconcile(context.Background(), src, dst, Config{BlockSize: bs, Fanout: 16, Workers: 2})
			if rerr != nil {
				errCh <- rerr
				return
			}
			if !bytes.Equal(dst.Bytes(), srcData) {
				errCh <- errors.New("并发会话修复后内容不一致")
				return
			}
			mu.Lock()
			reports = append(reports, rep)
			mu.Unlock()
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		if e != nil {
			t.Fatal(e)
		}
	}
	if len(reports) != sessions {
		t.Fatalf("完成会话数=%d", len(reports))
	}
	for i, r := range reports {
		if r.TotalBlocks != ref.TotalBlocks || r.DiffBlocks != ref.DiffBlocks ||
			r.DiffBytes != ref.DiffBytes || !equalUint32(r.DiffIndices, ref.DiffIndices) {
			t.Fatalf("会话 %d 观测块数与参照不一致: %+v vs ref %+v", i, r, ref)
		}
	}
}

func TestConcurrentTreeBuildsIdenticalRoot(t *testing.T) {
	// 并行扫描的确定性：多个 goroutine 对同一副本并行建库，根与叶子摘要必须逐字节相同。
	size := 1 << 20
	data := makePattern(size, 21)
	s := NewMemStore(data)
	cfg := Config{BlockSize: 4096, Fanout: 8, Workers: 4}

	refTree, stats, err := BuildTree(context.Background(), s, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Blocks != BlockCount(int64(size), cfg.BlockSize) || stats.Bytes != int64(size) {
		t.Fatalf("扫描统计错误: %+v", stats)
	}
	const g = 8
	var wg sync.WaitGroup
	roots := make([]Digest, g)
	errs := make(chan error, g)
	for i := 0; i < g; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tr, _, berr := BuildTree(context.Background(), s, cfg)
			if berr != nil {
				errs <- berr
				return
			}
			roots[i] = tr.Root()
		}(i)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	for i, r := range roots {
		if r != refTree.Root() {
			t.Fatalf("并发建库根摘要不一致 at %d", i)
		}
	}
}

func TestSizeMismatchRejected(t *testing.T) {
	src := NewMemStore(makePattern(1000, 1))
	dst := NewMemStore(makePattern(1001, 1))
	_, err := Reconcile(context.Background(), src, dst, testConfig())
	if !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("应返回 ErrSizeMismatch，got %v", err)
	}
}

func TestReconcileFilesOnDisk(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "a.bin")
	dstPath := filepath.Join(dir, "b.bin")
	size := 300 * 4096 // 300 个 4KiB 块，覆盖下标 100
	srcData := makePattern(size, 5)
	dstData := mutateBlocks(srcData, 4096, []uint32{0, 100, 63}, 0x77)
	if err := os.WriteFile(srcPath, srcData, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dstPath, dstData, 0o644); err != nil {
		t.Fatal(err)
	}
	rep, err := ReconcileFiles(context.Background(), srcPath, dstPath,
		Config{BlockSize: 4096, Fanout: 16, Workers: 2})
	if err != nil {
		t.Fatalf("文件核对失败: %v", err)
	}
	if !equalUint32(rep.DiffIndices, []uint32{0, 63, 100}) { // 排序后
		t.Fatalf("差异下标错误: %v", rep.DiffIndices)
	}
	got, err := os.ReadFile(dstPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, srcData) {
		t.Fatal("磁盘文件修复后与源不一致")
	}
}

func TestWireCodecRoundTrip(t *testing.T) {
	ds := []Digest{{1, 2, 3}, {4, 5, 6}, {7, 8, 9}}
	p := encodeChild(2, 12345, ds)
	depth, idx, got, ok := decodeChild(p)
	if !ok || depth != 2 || idx != 12345 || len(got) != 3 || got[1] != ds[1] {
		t.Fatalf("Child 编解码往返错误: %d %d %v %v", depth, idx, got, ok)
	}
	indices := []uint32{0, 1, 2, 0xffffffff}
	p = encodeFetchReq(indices)
	gotIdx, ok := decodeFetchReq(p)
	if !ok || len(gotIdx) != 4 || gotIdx[3] != 0xffffffff {
		t.Fatalf("FetchReq 往返错误: %v %v", gotIdx, ok)
	}
	p = encodeRoot(60<<30, Config{BlockSize: 1 << 20, Fanout: 32}, Digest{0xAB})
	size, bs, f, root, ok := decodeRoot(p)
	if !ok || size != 60<<30 || bs != 1<<20 || f != 32 || root != (Digest{0xAB}) {
		t.Fatalf("Root 往返错误: %d %d %d %v %v", size, bs, f, root, ok)
	}
	if _, _, _, _, ok := decodeRoot([]byte("short")); ok {
		t.Fatal("畸形 Root 应拒绝")
	}
}

func TestProcessMemoryMetricReadable(t *testing.T) {
	hwm, rss, heap := ProcessMemory()
	if hwm == 0 {
		t.Skip("非 Linux 或 /proc/self/status 不可读，跳过 HWM 口径测试")
	}
	if rss == 0 || heap == 0 {
		t.Fatalf("内存度量异常: hwm=%d rss=%d heap=%d", hwm, rss, heap)
	}
	t.Logf("HWM=%d MiB RSS=%d MiB HeapAlloc=%d MiB", hwm/1024/1024, rss/1024/1024, heap/1024/1024)
}

func TestLegacyPlanReproducesIncident(t *testing.T) {
	// 题面形态：60GiB 副本、1MiB 块；每个 1GiB 段里坏一个块
	// （段 s 的块下标 s*1024+37）。旧方案 60 个段全部不一致 => 重传 60GiB。
	const size = 60 << 30
	diff := make([]uint32, 0, 60)
	for s := 0; s < 60; s++ {
		diff = append(diff, uint32(s*1024+37))
	}
	plan := LegacyPlanFromBlockDiffs(size, 1<<20, diff, LegacySegmentSize)
	if plan.DiffSegmentCnt != 60 {
		t.Fatalf("旧方案应命中 60 个 1GB 段，got %d", plan.DiffSegmentCnt)
	}
	if plan.RetransmitBytes != size {
		t.Fatalf("旧方案重传量应恰为 60GiB=%d，got %d", size, plan.RetransmitBytes)
	}
	if plan.SegmentCount != 60 {
		t.Fatalf("段数应为 60，got %d", plan.SegmentCount)
	}
}

// 确保 io 包在未来调整时仍被引用（ReadAt 语义相关文档）。
var _ = io.EOF

func equalUint32(a, b []uint32) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
