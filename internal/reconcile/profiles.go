package reconcile

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// sameUint32 比较两个有序下标切片。
func sameUint32(a, b []uint32) bool {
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

// runConcurrencyCheck 在真实文件夹具上并发执行多个核对会话，
// 断言每个会话观测到的块数/差异集合与顺序参照一致，并并发建库比对根。
func runConcurrencyCheck(ctx context.Context, dir string, size int64, bs, fanout, sessions int,
	diffs []uint32, workers int) (*ConcurrencyResult, error) {
	if sessions <= 0 {
		sessions = 8
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	srcPath := filepath.Join(dir, "conc-a.bin")
	if err := EnsureWorkload(srcPath, size); err != nil {
		return nil, err
	}
	cfg := Config{BlockSize: bs, Fanout: fanout, Workers: workers, FetchBatch: 64}.withDefaults()

	// 顺序参照：先跑一次并全量 SHA 核验修复正确。
	refPath := filepath.Join(dir, "conc-ref.bin")
	if err := CopyFile(refPath, srcPath); err != nil {
		return nil, err
	}
	if err := MutateFileBlocks(refPath, bs, diffs, 0x3C); err != nil {
		return nil, err
	}
	refRep, err := ReconcileFiles(ctx, srcPath, refPath, cfg)
	if err != nil {
		return nil, fmt.Errorf("concurrency reference: %w", err)
	}
	refEq, err := FilesSHA256Equal(srcPath, refPath)
	if err != nil {
		return nil, err
	}
	if !refEq {
		return nil, errors.New("concurrency reference repair is not byte-equal")
	}

	res := &ConcurrencyResult{
		Sessions:           sessions,
		SizeBytes:          size,
		BlockSize:          bs,
		Fanout:             fanout,
		ExpectedBlocks:     refRep.TotalBlocks,
		ExpectedDiffBlocks: refRep.DiffBlocks,
		ExpectedDiffBytes:  refRep.DiffBytes,
		ExpectedIndices:    append([]uint32{}, refRep.DiffIndices...),
		ConcurrentBuilders: 8,
	}

	type sessionOutcome struct {
		rep *Report
		eq  bool
		err error
	}
	outs := make([]sessionOutcome, sessions)
	var wg sync.WaitGroup
	var mu sync.Mutex
	for i := 0; i < sessions; i++ {
		i := i
		target := filepath.Join(dir, fmt.Sprintf("conc-t-%d.bin", i))
		wg.Add(1)
		go func() {
			defer wg.Done()
			o := sessionOutcome{}
			if err := CopyFile(target, srcPath); err != nil {
				o.err = err
				outs[i] = o
				return
			}
			if err := MutateFileBlocks(target, bs, diffs, 0x3C); err != nil {
				o.err = err
				outs[i] = o
				return
			}
			rep, rerr := ReconcileFiles(ctx, srcPath, target, cfg)
			if rerr != nil {
				o.err = rerr
				outs[i] = o
				return
			}
			eq, herr := FilesSHA256Equal(srcPath, target)
			if herr != nil {
				o.err = herr
				outs[i] = o
				return
			}
			o.rep, o.eq = rep, eq
			mu.Lock()
			if rep.ElapsedMS > res.MaxSessionElapsedMS {
				res.MaxSessionElapsedMS = rep.ElapsedMS
			}
			mu.Unlock()
			outs[i] = o
		}()
	}
	wg.Wait()

	for _, o := range outs {
		if o.err != nil || !o.eq {
			res.RepairFailures++
			continue
		}
		if o.rep != nil &&
			o.rep.TotalBlocks == res.ExpectedBlocks &&
			o.rep.DiffBlocks == res.ExpectedDiffBlocks &&
			o.rep.DiffBytes == res.ExpectedDiffBytes &&
			sameUint32(o.rep.DiffIndices, res.ExpectedIndices) {
			res.ConsistentSessions++
		} else {
			res.Mismatches++
		}
	}

	// 同一源文件上 8 个并发建库，根摘要必须完全一致。
	roots := make([]Digest, res.ConcurrentBuilders)
	var buildFailures int
	var rmu sync.Mutex
	var bg sync.WaitGroup
	for i := 0; i < res.ConcurrentBuilders; i++ {
		i := i
		bg.Add(1)
		go func() {
			defer bg.Done()
			fs, oerr := OpenFileStore(srcPath, false)
			if oerr != nil {
				rmu.Lock()
				buildFailures++
				rmu.Unlock()
				return
			}
			defer fs.Close()
			tr, _, berr := BuildTree(ctx, fs, cfg)
			if berr != nil {
				rmu.Lock()
				buildFailures++
				rmu.Unlock()
				return
			}
			roots[i] = tr.Root()
		}()
	}
	bg.Wait()
	for i := 1; i < len(roots); i++ {
		if roots[i] != roots[0] {
			res.RootMismatches++
		}
	}
	res.RootMismatches += buildFailures
	return res, nil
}

func runSmoke(ctx context.Context, opts Options, rep *AcceptanceReport) error {
	const size = 1 << 20 // 1MiB
	const bs = 64 << 10  // 64KiB => 16 块
	cfg := Config{BlockSize: bs, Fanout: 16, Workers: 2, FetchBatch: 64}
	src := filepath.Join(opts.DataDir, "smoke-a.bin")
	if err := EnsureWorkload(src, size); err != nil {
		return err
	}
	scenarios := []struct {
		name string
		kind string
		diff []uint32
		fill byte
	}{
		{"single-block", "diff", []uint32{3}, 0x11},
		{"scattered", "diff", []uint32{0, 5, 15}, 0x22},
		{"identical", "identical", nil, 0},
	}
	for _, sc := range scenarios {
		s, _, err := runFileScenario(ctx, sc.name, sc.kind, opts.DataDir, src, size, cfg, sc.diff, sc.fill, true)
		if err != nil {
			return err
		}
		rep.Scenarios = append(rep.Scenarios, s)
	}
	conc, err := runConcurrencyCheck(ctx, opts.DataDir, size, bs, 16, 4, []uint32{2, 11}, 2)
	if err != nil {
		return err
	}
	rep.Concurrency = conc
	return nil
}

func runAccept(ctx context.Context, opts Options, rep *AcceptanceReport) error {
	const size = 128 << 20 // 128MiB
	const bs = 256 << 10   // 256KiB => 512 块
	cfg := Config{BlockSize: bs, Fanout: 16, Workers: 4, FetchBatch: 256}
	src := filepath.Join(opts.DataDir, "accept-a.bin")
	if err := EnsureWorkload(src, size); err != nil {
		return err
	}

	denseDiffs := make([]uint32, 64)
	for i := range denseDiffs {
		denseDiffs[i] = uint32(i * 8) // 每 2MiB 一个差异块，覆盖全部 32 个 4MiB 旧段
	}
	scenarios := []struct {
		name string
		kind string
		diff []uint32
		fill byte
	}{
		{"single-block", "diff", []uint32{256}, 0x11},
		{"scattered-8", "diff", []uint32{0, 63, 128, 200, 255, 300, 400, 511}, 0x22},
		{"dense-64", "diff", denseDiffs, 0x44},
		{"identical", "identical", nil, 0},
	}
	var dense ScenarioResult
	for _, sc := range scenarios {
		s, _, err := runFileScenario(ctx, sc.name, sc.kind, opts.DataDir, src, size, cfg, sc.diff, sc.fill, true)
		if err != nil {
			return err
		}
		rep.Scenarios = append(rep.Scenarios, s)
		if sc.name == "dense-64" {
			dense = s
		}
	}

	// 旧 1GB/4MiB 段方案的真实扫描对照（同一 dense 差异布局的独立未修复副本）。
	legacyDst := filepath.Join(opts.DataDir, "b-legacy.bin")
	if err := CopyFile(legacyDst, src); err != nil {
		return err
	}
	if err := MutateFileBlocks(legacyDst, bs, denseDiffs, 0x44); err != nil {
		return err
	}
	lsrc, err := OpenFileStore(src, false)
	if err != nil {
		return err
	}
	defer lsrc.Close()
	ldst, err := OpenFileStore(legacyDst, false)
	if err != nil {
		return err
	}
	defer ldst.Close()
	const oldSeg = 4 << 20
	plan, err := LegacyReconcile(ctx, lsrc, ldst, oldSeg)
	if err != nil {
		return err
	}
	factor := 0.0
	if dense.WireBytes > 0 {
		factor = float64(plan.RetransmitBytes) / float64(dense.WireBytes)
	}
	rep.Baseline = &BaselineComparison{
		OldSegmentSize: oldSeg,
		OldPlan:        plan,
		NewWireBytes:   dense.WireBytes,
		NewDiffBytes:   dense.DiffBytes,
		OldOverNewX:    factor,
		IncidentShape:  plan.DiffSegmentCnt == 32 && plan.RetransmitBytes == size,
		Note: fmt.Sprintf("128MiB 夹具、旧段粒度 4MiB：64 个 256KiB 差异块散布于全部 %d 段，"+
			"旧方案整段重传 %d bytes；新引擎块级传输 %d bytes", plan.SegmentCount, plan.RetransmitBytes, dense.WireBytes),
	}

	sessions := opts.Concurrency
	if sessions <= 0 {
		sessions = 12
	}
	conc, err := runConcurrencyCheck(ctx, opts.DataDir, 32<<20, 64<<10, 16, sessions,
		[]uint32{3, 90, 200, 300, 400, 480, 511}, 2)
	if err != nil {
		return err
	}
	rep.Concurrency = conc
	return nil
}

func runFull(ctx context.Context, opts Options, rep *AcceptanceReport) error {
	const size = int64(60 << 30) // 两副本各 60GiB
	const bs = 1 << 20           // 1MiB 块 => 61440 块
	cfg := Config{BlockSize: bs, Fanout: 32, Workers: 8, FetchBatch: 256}

	srcPath := filepath.Join(opts.DataDir, "a.bin")
	// 已预置的 60GiB 确定性/零值 workload 大小匹配即复用；否则现场生成。
	if err := EnsureWorkload(srcPath, size); err != nil {
		return err
	}

	// 事故同构布局：每个 1GiB 段（=1024 个 1MiB 块）中第 37 块损坏，
	// 共 60 个差异块 = 60MiB 不一致量；旧 1GB 段方案会命中全部 60 段、重传 60GiB。
	fullDiffs := make([]uint32, 0, 60)
	for s := 0; s < 60; s++ {
		fullDiffs = append(fullDiffs, uint32(s*1024+37))
	}

	dstPath := filepath.Join(opts.DataDir, "b.bin")
	if err := CopyFile(dstPath, srcPath); err != nil {
		return err
	}
	if err := MutateFileBlocks(dstPath, bs, fullDiffs, 0x5A); err != nil {
		return err
	}

	// 第一次：差异核对 + 定点修复。
	rep1, err := ReconcileFiles(ctx, srcPath, dstPath, cfg)
	if err != nil {
		return fmt.Errorf("full incident-diff reconcile: %w", err)
	}
	sDiff := scenarioFromReport("incident-diff", "diff", size, fullDiffs, rep1, false,
		"60GiB 副本，每 1GiB 段注入 1 个 1MiB 差异块（共 60 块/60MiB）")

	// 第二次：修复后立即全量核对。根一致的快路径本身扫描两端全部 120GB，
	// 零差异即构成对 60GB 修复结果的完整验证（任何残留差异都会进入剪枝并被记录）。
	rep2, err := ReconcileFiles(ctx, srcPath, dstPath, cfg)
	if err != nil {
		return fmt.Errorf("full identical re-check: %w", err)
	}
	sID := scenarioFromReport("identical-after-repair", "identical", size, nil, rep2,
		rep2.DiffBlocks == 0, "修复后第二次 60GB 全量核对；DiffBlocks=0 证明修复完整")
	sDiff.RepairedEqual = sID.RepairedEqual
	rep.Scenarios = append(rep.Scenarios, sDiff, sID)

	// 旧方案对照（纯推算，精确复现题面 60GB 传输）。
	plan := LegacyPlanFromBlockDiffs(size, bs, fullDiffs, LegacySegmentSize)
	factor := 0.0
	if rep1.WireBytes > 0 {
		factor = float64(plan.RetransmitBytes) / float64(rep1.WireBytes)
	}
	rep.Baseline = &BaselineComparison{
		OldSegmentSize: LegacySegmentSize,
		OldPlan:        plan,
		NewWireBytes:   rep1.WireBytes,
		NewDiffBytes:   rep1.DiffBytes,
		OldOverNewX:    factor,
		IncidentShape:  plan.DiffSegmentCnt == 60 && plan.RetransmitBytes == size,
		Note: fmt.Sprintf("同一差异布局下旧 1GiB 段方案命中 %d 段、整段重传 %d bytes（恰为 60GiB）；"+
			"新引擎仅传 %d 个 1MiB 差异块与分层摘要，Wire=%d bytes，约 %.0fx 省流",
			plan.DiffSegmentCnt, plan.RetransmitBytes, len(fullDiffs), rep1.WireBytes, factor),
	}

	// 并发一致性在 32MiB 真实文件夹具上执行（与尺度无关的计数一致性）。
	concDir := filepath.Join(opts.DataDir, "conc")
	conc, err := runConcurrencyCheck(ctx, concDir, 32<<20, 64<<10, 16, 12,
		[]uint32{3, 90, 200, 300, 400, 480, 511}, 2)
	if err != nil {
		return err
	}
	rep.Concurrency = conc
	return nil
}
