package verify

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"testing"
	"time"
)

func idsOf(cs []Corruption) []int { return CorruptIDs(cs) }

func equalInts(a, b []int) bool {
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

// TestBuildAcceptanceScene_Deterministic 保证场景可复现：两次构造逐块一致。
func TestBuildAcceptanceScene_Deterministic(t *testing.T) {
	a := BuildAcceptanceScene()
	b := BuildAcceptanceScene()
	if len(a.Disk) != len(b.Disk) {
		t.Fatalf("场景块数不一致：%d vs %d", len(a.Disk), len(b.Disk))
	}
	for i := range a.Disk {
		x, y := a.Disk[i], b.Disk[i]
		if x.ID != y.ID || x.Checksum != y.Checksum || !bytes.Equal(x.Data, y.Data) {
			t.Fatalf("第 %d 块两次构造不一致", i)
		}
	}
	if !equalInts(a.CorruptIDs, SceneCorruptIDs) {
		t.Fatalf("损坏编号口径被改动：%v", a.CorruptIDs)
	}
}

// TestAcceptance_DetectsAllEight 验收：损坏检测 100%，8 处全部按序检出。
func TestAcceptance_DetectsAllEight(t *testing.T) {
	s := BuildAcceptanceScene()
	got := idsOf(VerifyBlocks(s.Disk))
	if !equalInts(got, s.CorruptIDs) {
		t.Fatalf("损坏检出不全/顺序不对：got=%v want=%v", got, s.CorruptIDs)
	}
	rate := float64(len(got)) / float64(len(s.CorruptIDs)) * 100
	t.Logf("损坏检测：%d/%d = %.0f%%", len(got), len(s.CorruptIDs), rate)
	if len(got) != len(s.CorruptIDs) {
		t.Fatalf("损坏检测率未达 100%%：%d/%d", len(got), len(s.CorruptIDs))
	}

	// 每个损坏错误都能被 errors.Is/As 识别为 ErrCorrupt。
	for _, c := range VerifyBlocks(s.Disk) {
		err := c
		if !errors.Is(err, ErrCorrupt) {
			t.Fatalf("块 %d 的错误未命中 ErrCorrupt", c.ID)
		}
		var as Corruption
		if !errors.As(err, &as) || as.ID != c.ID {
			t.Fatalf("块 %d 的 errors.As 失败", c.ID)
		}
	}
}

// TestAcceptance_ReadPathZeroWrongContent 验收：错误内容为 0。
func TestAcceptance_ReadPathZeroWrongContent(t *testing.T) {
	s := BuildAcceptanceScene()
	audit := AuditReadPath(s)
	t.Logf("读路径审计：明确报错=%d，健康且逐字节一致=%d，错误内容=%d",
		audit.ExplicitErrors, audit.HealthyExact, audit.WrongContent)
	if audit.WrongContent != 0 {
		t.Fatalf("读出错误内容 %d 处：%v", audit.WrongContent, audit.WrongIDs)
	}
	if audit.ExplicitErrors != 8 {
		t.Fatalf("应明确报错 8 块，实际 %d：%v", audit.ExplicitErrors, audit.ErroredIDs)
	}
	if !equalInts(audit.ErroredIDs, SceneCorruptIDs) {
		t.Fatalf("报错块编号不对：%v", audit.ErroredIDs)
	}
	// 逐块硬约束：损坏块 ReadBlock 必须返回 nil 内容。
	for _, id := range s.CorruptIDs {
		b := s.Disk[mustIndexByID(t, s.Disk, id)]
		data, err := ReadBlock(b)
		if err == nil {
			t.Fatalf("损坏块 %d 读路径未报错", id)
		}
		if data != nil {
			t.Fatalf("损坏块 %d 仍然返回了内容（%d 字节）", id, len(data))
		}
	}
	// 健康块必须返回与 Golden 逐字节相同的内容。
	for _, g := range s.Golden {
		if containsInt(s.CorruptIDs, g.ID) {
			continue
		}
		b := s.Disk[mustIndexByID(t, s.Disk, g.ID)]
		data, err := ReadBlock(b)
		if err != nil {
			t.Fatalf("健康块 %d 被误报损坏：%v", g.ID, err)
		}
		if !bytes.Equal(data, g.Data) {
			t.Fatalf("健康块 %d 内容与 Golden 不一致", g.ID)
		}
	}
}

// TestAcceptance_LegacyBaselineThreeReportedFiveWrong 锁定事故口径：
// 旧行为模型必须恰好复现“3 处上报、5 处读出错误内容”。
func TestAcceptance_LegacyBaselineThreeReportedFiveWrong(t *testing.T) {
	s := BuildAcceptanceScene()
	leg := RunLegacyBaseline(s)
	if !equalInts(leg.Reported, SceneReportedIDs) {
		t.Fatalf("旧链路上报应为 %v，实际 %v", SceneReportedIDs, leg.Reported)
	}
	if !equalInts(leg.WrongRead, SceneZeroTagIDs) {
		t.Fatalf("旧路径错误读出应为 %v，实际 %v", SceneZeroTagIDs, leg.WrongRead)
	}
	t.Logf("旧事故复现：上报 %v（3 处），错误内容 %v（5 处），正常交付 %d 块",
		leg.Reported, leg.WrongRead, leg.DeliveredOK)
	if len(leg.Reported) != 3 || len(leg.WrongRead) != 5 {
		t.Fatalf("场景未复现 3/5 口径：reported=%d wrong=%d", len(leg.Reported), len(leg.WrongRead))
	}
}

// TestZeroChecksumBoundary 验收：校验和为 0 这一边界上不退化。
func TestZeroChecksumBoundary(t *testing.T) {
	// 空内容的 CRC32 就是 0：0 是合法标签，不是“未校验”哨兵。
	if got := Checksum(nil); got != 0 {
		t.Fatalf("空内容 CRC32 应为 0，实际 %#08x", got)
	}
	if _, ok := VerifyBlock(DataBlock{ID: 1, Data: []byte{}, Checksum: 0}); !ok {
		t.Fatal("空块且校验和为 0 应判为健康，却被误报损坏")
	}

	// 非空内容配 0 标签必须检出（"abc" 的 CRC32-IEEE 是固定值）。
	c, ok := VerifyBlock(DataBlock{ID: 2, Data: []byte("abc"), Checksum: 0})
	if ok {
		t.Fatal("非空内容配校验和 0 必须判损坏")
	}
	const crcABC = uint32(0x352441c2)
	if c.Computed != crcABC || c.Stored != 0 {
		t.Fatalf("零标签损坏细节不对：%+v", c)
	}

	// 骨架 Block（Sum=记录值，Now=重算值）在 0 边界上的比较口径。
	cases := []struct {
		name string
		b    Block
		want bool // 是否损坏
	}{
		{"both-zero-healthy", Block{ID: 10, Sum: 0, Now: 0}, false},
		{"stored-nonzero-computed-zero", Block{ID: 11, Sum: 5, Now: 0}, true},
		{"stored-zero-computed-nonzero", Block{ID: 12, Sum: 0, Now: 9}, true},
		{"both-nonzero-equal", Block{ID: 13, Sum: 0x1234, Now: 0x1234}, false},
	}
	for _, tc := range cases {
		got := Corrupt([]Block{tc.b})
		if (len(got) == 1) != tc.want {
			t.Fatalf("%s：Corrupt=%v wantCorrupt=%v", tc.name, got, tc.want)
		}
	}

	// 场景里 5 个零标签损坏全部 Stored==0 且重算非零，修复后无一漏检；
	// 合法零校验空块不在损坏列表中。
	s := BuildAcceptanceScene()
	detected := VerifyBlocks(s.Disk)
	byID := make(map[int]Corruption, len(detected))
	for _, c := range detected {
		byID[c.ID] = c
	}
	for _, id := range SceneZeroTagIDs {
		c, ok := byID[id]
		if !ok {
			t.Fatalf("零标签损坏块 %d 漏检", id)
		}
		if c.Stored != 0 || c.Computed == 0 {
			t.Fatalf("零标签块 %d 的校验和细节异常：%+v", id, c)
		}
	}
	if _, bad := byID[SceneZeroBoundaryID]; bad {
		t.Fatalf("合法零校验边界块 %d 被误报", SceneZeroBoundaryID)
	}
}

// TestConcurrentVerificationIdentical 验收：并发校验观测到的结果一致。
// 16 个 goroutine 对同一场景各跑 25 轮纯校验，编号向量必须与 canonical 完全相同。
func TestConcurrentVerificationIdentical(t *testing.T) {
	s := BuildAcceptanceScene()
	canonical := append([]int(nil), s.CorruptIDs...)

	const workers, rounds = 16, 25
	var wg sync.WaitGroup
	var mu sync.Mutex
	var mismatches []string
	var total int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				got := idsOf(VerifyBlocks(s.Disk))
				mu.Lock()
				total++
				if !equalInts(got, canonical) {
					mismatches = append(mismatches, fmt.Sprintf("worker=%d round=%d got=%v", w, r, got))
				}
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	if len(mismatches) != 0 {
		t.Fatalf("并发结果不一致 %d 次，首例：%s", len(mismatches), mismatches[0])
	}
	t.Logf("并发纯校验一致：%d worker × %d round = %d 次，结果均为 %v", workers, rounds, total, canonical)

	// 并发读路径：同一批块被多 goroutine 同时 ReadBlock，结局必须一致。
	var rwg sync.WaitGroup
	var rmu sync.Mutex
	var readBad []string
	for w := 0; w < workers; w++ {
		rwg.Add(1)
		go func(w int) {
			defer rwg.Done()
			for _, b := range s.Disk {
				data, err := ReadBlock(b)
				g, _ := s.GoldenByID(b.ID)
				corruptExpected := containsInt(s.CorruptIDs, b.ID)
				rmu.Lock()
				if corruptExpected {
					if err == nil || data != nil {
						readBad = append(readBad, fmt.Sprintf("w%d block%d: 损坏块未报错", w, b.ID))
					}
				} else if err != nil || !bytes.Equal(data, g.Data) {
					readBad = append(readBad, fmt.Sprintf("w%d block%d: 健康块读取异常 err=%v", w, b.ID, err))
				}
				rmu.Unlock()
			}
		}(w)
	}
	rwg.Wait()
	if len(readBad) != 0 {
		t.Fatalf("并发读路径不一致：%s", readBad[0])
	}
}

// TestConcurrentVerifierCountsAndReports 共享 Verifier + 并发安全 reporter，
// 核对原子计数恒等式与“每个损坏恰好上报一次/每轮”。
func TestConcurrentVerifierCountsAndReports(t *testing.T) {
	s := BuildAcceptanceScene()
	rep := NewSliceReporter()
	v := NewVerifier(rep)

	const workers, rounds = 16, 10
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				_ = v.Verify(s.Disk)
			}
		}()
	}
	wg.Wait()

	st := v.Stats()
	passes := int64(workers * rounds)
	wantBlocks := passes * int64(len(s.Disk))
	wantCorrupt := passes * int64(len(s.CorruptIDs))
	if st.Blocks != wantBlocks || st.Corrupt != wantCorrupt {
		t.Fatalf("计数不符：%+v want blocks=%d corrupt=%d", st, wantBlocks, wantCorrupt)
	}
	if st.Healthy != st.Blocks-st.Corrupt || st.Reports != st.Corrupt {
		t.Fatalf("计数恒等式不成立：%+v", st)
	}
	snap := rep.Snapshot()
	if len(snap) != int(wantCorrupt) {
		t.Fatalf("上报事件数=%d want=%d", len(snap), wantCorrupt)
	}
	counts := map[int]int{}
	for _, c := range snap {
		counts[c.ID]++
	}
	for _, id := range s.CorruptIDs {
		if counts[id] != int(passes) {
			t.Fatalf("损坏块 %d 上报 %d 次，want %d", id, counts[id], passes)
		}
	}
}

// TestStreamFramesScene 帧流路径与批量路径给出同一组 8 个损坏，且可重复。
func TestStreamFramesScene(t *testing.T) {
	s := BuildAcceptanceScene()
	var buf bytes.Buffer
	for _, b := range s.Disk {
		if err := EncodeFrame(&buf, Frame{ID: uint32(b.ID), Checksum: b.Checksum, Data: b.Data}); err != nil {
			t.Fatal(err)
		}
	}
	canonical := append([]int(nil), s.CorruptIDs...)
	for pass := 0; pass < 50; pass++ {
		rep := NewSliceReporter()
		res, err := VerifyFrames(bytes.NewReader(buf.Bytes()), rep, 0)
		if err != nil {
			t.Fatalf("第 %d 轮流式校验失败：%v", pass, err)
		}
		if res.Frames != len(s.Disk) {
			t.Fatalf("帧数=%d want=%d", res.Frames, len(s.Disk))
		}
		if !equalInts(idsOf(res.Corrupt), canonical) {
			t.Fatalf("第 %d 流损坏向量=%v", pass, idsOf(res.Corrupt))
		}
		if rep.Len() != len(canonical) {
			t.Fatalf("第 %d 流上报数=%d", pass, rep.Len())
		}
	}
}

// TestStreamFramesErrors 覆盖截断与超大帧边界。
func TestStreamFramesErrors(t *testing.T) {
	// 帧头截断。
	if _, err := VerifyFrames(bytes.NewReader([]byte{1, 2, 3}), nil, 0); !errors.Is(err, ErrTruncatedFrame) {
		t.Fatalf("帧头截断应返回 ErrTruncatedFrame，实际 %v", err)
	}
	// 载荷截断：声明 100 字节只给 10。
	var bad bytes.Buffer
	hdr := [12]byte{}
	putBE32(hdr[0:4], 1)
	putBE32(hdr[4:8], 1)
	putBE32(hdr[8:12], 100)
	bad.Write(hdr[:])
	bad.Write(make([]byte, 10))
	if _, err := VerifyFrames(&bad, nil, 0); !errors.Is(err, ErrTruncatedFrame) {
		t.Fatalf("载荷截断应返回 ErrTruncatedFrame，实际 %v", err)
	}
	// 超大长度。
	var big bytes.Buffer
	putBE32(hdr[0:4], 2)
	putBE32(hdr[4:8], 0)
	putBE32(hdr[8:12], 1<<20)
	big.Write(hdr[:])
	if _, err := VerifyFrames(&big, nil, 4096); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("超大帧应返回 ErrFrameTooLarge，实际 %v", err)
	}
	// 空流正常结束。
	res, err := VerifyFrames(io.MultiReader(), nil, 0)
	if err != nil || res.Frames != 0 {
		t.Fatalf("空流应正常返回空结果，res=%+v err=%v", res, err)
	}
}

// TestLatencyPerBlockGate 验收：单块校验耗时中位数必须在 0.1 毫秒以内。
// 实际余量通常有两个数量级；这里用中位数抗调度抖动。
func TestLatencyPerBlockGate(t *testing.T) {
	s := BuildAcceptanceScene()
	b := s.Golden[0] // 4 KiB 健康块
	for i := 0; i < 200; i++ {
		_, _ = VerifyBlock(b)
	}
	const samples = 2001
	durs := make([]time.Duration, samples)
	for i := range durs {
		start := time.Now()
		_, _ = VerifyBlock(b)
		durs[i] = time.Since(start)
	}
	sorted := append([]time.Duration(nil), durs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	median := sorted[len(sorted)/2]
	p95 := sorted[int(float64(len(sorted))*0.95)]
	t.Logf("单块 4KiB 校验：min=%v median=%v p95=%v max=%v（门槛 0.1ms）",
		sorted[0], median, p95, sorted[len(sorted)-1])
	if median > 100*time.Microsecond {
		t.Fatalf("单块校验中位数 %v 超过 0.1ms", median)
	}
}

// TestSceneBatchLatencyGuard 对整场景（65 块 ≈ 260KiB）做防回归约束，
// 阈值取 1ms（宽松的测试内防回归）；题面 0.1ms 的正式门槛由 cmd/verifycheck 用 p95 裁定。
func TestSceneBatchLatencyGuard(t *testing.T) {
	s := BuildAcceptanceScene()
	for i := 0; i < 50; i++ {
		_ = VerifyBlocks(s.Disk)
	}
	const samples = 301
	durs := make([]time.Duration, samples)
	for i := range durs {
		start := time.Now()
		_ = VerifyBlocks(s.Disk)
		durs[i] = time.Since(start)
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	median := durs[len(durs)/2]
	t.Logf("整场景 %d 块（约 %d KiB）校验 median=%v", len(s.Disk), s.BlockSize*len(s.Disk)/1024, median)
	if median > time.Millisecond {
		t.Fatalf("整场景校验中位数 %v 异常退化", median)
	}
}

func mustIndexByID(t *testing.T, bs []DataBlock, id int) int {
	t.Helper()
	for i, b := range bs {
		if b.ID == id {
			return i
		}
	}
	t.Fatalf("找不到块 ID %d", id)
	return -1
}

func containsInt(xs []int, x int) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

func putBE32(dst []byte, v uint32) {
	dst[0] = byte(v >> 24)
	dst[1] = byte(v >> 16)
	dst[2] = byte(v >> 8)
	dst[3] = byte(v)
}
