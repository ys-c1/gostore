package oplog

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

// seqRecorder 收集一次回放实际收到的序号，是“并发回放观测序号”的观测点。
type seqRecorder struct {
	mu   sync.Mutex
	seqs []int
}

func (r *seqRecorder) Apply(rec Rec) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seqs = append(r.seqs, rec.Seq)
	return nil
}

func (r *seqRecorder) Snapshot() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]int(nil), r.seqs...)
}

func assertSeqs(t *testing.T, got, want []int, what string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s 长度不符：got=%d want=%d（got=%v）", what, len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s 第 %d 个序号不符：got=%d want=%d（got=%v want=%v）", what, i, got[i], want[i], got, want)
		}
	}
}

// TestAcceptance_IncidentAnchors 钉死题面数字锚点：14 处断号、420 条记录、
// 首个断号在第 121 条、旧形态错版本 300、修复形态只应用 120。
func TestAcceptance_IncidentAnchors(t *testing.T) {
	log := IncidentLog()
	spec := NewIncidentSpec()

	if len(log) != 420 {
		t.Fatalf("事故语料应为 420 条（120 前缀+300 尾部），实际 %d", len(log))
	}
	if spec.GapCount != 14 {
		t.Fatalf("断号处数应为 14，实际 %d（位置=%v）", spec.GapCount, spec.GapPositions)
	}
	if len(Gaps(log)) != 14 {
		t.Fatalf("Gaps 必须检出 14 处，实际 %d", len(Gaps(log)))
	}
	if len(spec.MissingSeqs) != 14 {
		t.Fatalf("缺失序号总数应为 14，实际 %d：%v", len(spec.MissingSeqs), spec.MissingSeqs)
	}
	if spec.FirstGapIndex != 120 || spec.FirstGapPosition != 121 {
		t.Fatalf("首个断号应为零基下标 120/第 121 条，实际 index=%d position=%d",
			spec.FirstGapIndex, spec.FirstGapPosition)
	}
	if spec.FirstPrevSeq != 120 || spec.FirstExpectedSeq != 121 || spec.FirstGotSeq != 122 ||
		spec.FirstMissingSeq != 121 {
		t.Fatalf("首个断号描述错误：prev=%d expected=%d got=%d missing=%d",
			spec.FirstPrevSeq, spec.FirstExpectedSeq, spec.FirstGotSeq, spec.FirstMissingSeq)
	}
	if spec.LastSeq != 434 {
		t.Fatalf("末条序号应为 434（420 条记录 + 14 个缺失），实际 %d", spec.LastSeq)
	}
	if spec.LegacyWrongVersion != 300 || spec.LegacyCorrect != 120 || spec.LegacyApplied != 420 {
		t.Fatalf("旧形态计量应为 applied=420 correct=120 wrong=300，实际 %+v", spec)
	}
	if spec.LegacyWrongSeqsN != 300 {
		t.Fatalf("错版本序号向量应有 300 项，实际 %d", spec.LegacyWrongSeqsN)
	}
	if spec.FixedApplied != 120 {
		t.Fatalf("修复回放应只应用前缀 120 条，实际 %d", spec.FixedApplied)
	}
	// 构造确定性：两次构造必须完全相同。
	if !equalRecs(IncidentLog()[:50], log[:50]) {
		t.Fatal("IncidentLog 必须确定性可复现")
	}
}

// TestAcceptance_Gate1_StopAtFirstGap 门1：断号处停止回放，违规记录与
// 其后 300 条一律不执行，并返回可识别的 GapError。
func TestAcceptance_Gate1_StopAtFirstGap(t *testing.T) {
	log := IncidentLog()
	rec := &seqRecorder{}
	res, err := Replay(context.Background(), log, rec.Apply)

	var ge *GapError
	if !errors.As(err, &ge) {
		t.Fatalf("应返回 *GapError，实际 %T: %v", err, err)
	}
	if !errors.Is(err, ErrGap) {
		t.Fatal("GapError 必须可被 errors.Is(err, ErrGap) 识别")
	}
	if res.Applied != 120 || res.StopIndex != 120 || res.Gap == nil {
		t.Fatalf("结果应为 applied=120 stopIndex=120 且带 Gap，实际 %+v", res)
	}
	if ge.Gap.Index != 120 || ge.Gap.GotSeq != 122 || ge.Gap.ExpectedSeq != 121 {
		t.Fatalf("GapError 内容不符：%+v", ge.Gap)
	}
	if !equalInts(ge.Gap.Missing, []int{121}) {
		t.Fatalf("首断号缺失序号应为 [121]，实际 %v", ge.Gap.Missing)
	}
	got := rec.Snapshot()
	assertSeqs(t, got, CanonicalPrefixSeqs(), "已应用序号")
	// 被阻断的首条尾部记录 Seq=122 与任何尾部序号都不得出现。
	for _, seq := range got {
		if seq >= 121 {
			t.Fatalf("断号之后的记录被执行：观测到越界序号 %d（完整=%v）", seq, got)
		}
	}
	if Replayable(log) != 120 {
		t.Fatalf("基线 Replayable 应返回 120，实际 %d", Replayable(log))
	}
}

// TestAcceptance_Gate2_ZeroWrongVersion 门2：修复后严格版本状态机零错版本；
// 对照的旧形态在同一语料上精确产生 300 次错版本。
func TestAcceptance_Gate2_ZeroWrongVersion(t *testing.T) {
	log := IncidentLog()

	store := NewVersionedStore(0)
	var mismatches int
	apply := func(rec Rec) error {
		err := store.Apply(rec)
		var vm *VersionMismatchError
		if errors.As(err, &vm) {
			mismatches++
		}
		return err
	}
	res, err := Replay(context.Background(), log, apply)
	if err == nil {
		t.Fatal("应在首断号返回 GapError")
	}
	if mismatches != 0 {
		t.Fatalf("修复回放错版本操作必须为 0，实际 %d", mismatches)
	}
	if store.Version() != 120 || store.Writes() != 120 {
		t.Fatalf("状态机应停在版本 120/写入 120，实际 version=%d writes=%d", store.Version(), store.Writes())
	}
	if res.Applied != 120 {
		t.Fatalf("应用数应为 120，实际 %d", res.Applied)
	}

	// 对照实验：旧形态无检查越过全部断号。
	legacy := LegacyReplay(log, func(Rec) error { return nil })
	if legacy.WrongVersion != 300 {
		t.Fatalf("旧形态错版本应为 300，实际 %d", legacy.WrongVersion)
	}
	if legacy.Correct != 120 {
		t.Fatalf("旧形态正确版本应为 120，实际 %d", legacy.Correct)
	}
	// 干净连续日志上旧形态也不应有错版本。
	clean := make([]Rec, 500)
	for i := range clean {
		clean[i] = Rec{Seq: i + 1, OK: true}
	}
	if lr := LegacyReplay(clean, nil); lr.WrongVersion != 0 || lr.Correct != 500 {
		t.Fatalf("干净日志旧形态计量异常：%+v", lr)
	}
	// 状态机自身的硬约束：直接喂跨版本记录必须被拒且状态不变。
	bad := NewVersionedStore(120)
	if err := bad.Apply(Rec{Seq: 122}); err == nil {
		t.Fatal("VersionedStore 必须拒绝 Seq=122（期望 121）")
	} else {
		var vm *VersionMismatchError
		if !errors.As(err, &vm) || vm.Want != 121 || vm.Got != 122 {
			t.Fatalf("版本冲突错误内容不符：%v", err)
		}
	}
	if bad.Version() != 120 {
		t.Fatalf("被拒操作不得改变版本，实际 %d", bad.Version())
	}
}

// TestAcceptance_Gate3_ReplayBudget 门3：事故回放与大规模流式回放都远低于
// 2 秒预算（测试内用保守规模；200 万条的正式数字由 cmd/oplogverify 实测）。
func TestAcceptance_Gate3_ReplayBudget(t *testing.T) {
	log := IncidentLog()
	start := time.Now()
	for i := 0; i < 50; i++ {
		rec := &seqRecorder{}
		if _, err := Replay(context.Background(), log, rec.Apply); err == nil {
			t.Fatal("事故语料回放必须以 GapError 结束")
		}
	}
	incidentElapsed := time.Since(start)
	if incidentElapsed >= 2*time.Second {
		t.Fatalf("50 次事故回放总耗时 %s 超过 2s 预算", incidentElapsed)
	}

	counter := &CountApplier{}
	start = time.Now()
	res, err := ReplayStream(context.Background(), ContiguousSource(200_000, 1), counter.Apply)
	streamElapsed := time.Since(start)
	if err != nil {
		t.Fatalf("流式回放失败：%v", err)
	}
	if res.Applied != 200_000 || counter.N != 200_000 {
		t.Fatalf("流式回放应应用 200000 条，res=%+v counter=%d", res, counter.N)
	}
	if streamElapsed >= 2*time.Second {
		t.Fatalf("20 万条流式回放耗时 %s 超过 2s", streamElapsed)
	}
}

// TestAcceptance_Gate5_ConcurrentObservedSeqs 门5：5 轮 × 16 个并发回放，
// 每个回放独立观测到的序号向量与停止边界必须完全一致。
func TestAcceptance_Gate5_ConcurrentObservedSeqs(t *testing.T) {
	log := IncidentLog()
	wantSeqs := CanonicalPrefixSeqs()
	const rounds, goroutines = 5, 16

	for round := 1; round <= rounds; round++ {
		var wg sync.WaitGroup
		type observation struct {
			seqs     []int
			applied  int
			gapIndex int
			gotSeq   int
			wantSeq  int
			hasGap   bool
			isGapErr bool
			errText  string
		}
		obs := make([]observation, goroutines)
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				rec := &seqRecorder{}
				res, err := Replay(context.Background(), log, rec.Apply)
				o := observation{
					seqs:     rec.Snapshot(),
					applied:  res.Applied,
					hasGap:   res.Gap != nil,
					isGapErr: errors.As(err, new(*GapError)),
					errText:  fmt.Sprint(err),
				}
				if res.Gap != nil {
					o.gapIndex = res.Gap.Index
					o.gotSeq = res.Gap.GotSeq
					o.wantSeq = res.Gap.ExpectedSeq
				}
				obs[g] = o
			}(g)
		}
		wg.Wait()

		canonicalErr := (&GapError{Gap: newGapInfo(120, 120, 122)}).Error()
		for g, o := range obs {
			if !o.isGapErr || !o.hasGap {
				t.Fatalf("round=%d goroutine=%d 未在首断号停止：%s", round, g, o.errText)
			}
			if o.applied != 120 || o.gapIndex != 120 || o.wantSeq != 121 || o.gotSeq != 122 {
				t.Fatalf("round=%d goroutine=%d 边界观测不一致：%+v", round, g, o)
			}
			assertSeqs(t, o.seqs, wantSeqs, fmt.Sprintf("round=%d goroutine=%d 并发观测序号", round, g))
			if o.errText != canonicalErr {
				t.Fatalf("round=%d goroutine=%d 错误文本不一致：\n got=%s\nwant=%s", round, g, o.errText, canonicalErr)
			}
		}
	}

	// 纯检测函数本身也必须支持并发只读调用（-race 下验证）。
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if n := len(Gaps(log)); n != 14 {
					t.Errorf("并发 Gaps 应恒为 14，实际 %d", n)
					return
				}
				if Replayable(log) != 120 {
					t.Errorf("并发 Replayable 应恒为 120，实际 %d", Replayable(log))
					return
				}
			}
		}()
	}
	wg.Wait()
}

// TestAcceptance_Gate6_SingleRecordBoundary 门6：只有一条日志的边界不退化：
// 单条 Seq=1 正常完整回放；空日志返回 0 且无错误；一条好记录后立即断号
// 也精确停止在第二条。
func TestAcceptance_Gate6_SingleRecordBoundary(t *testing.T) {
	// (a) 只有一条日志：必须成功应用，不得误判断号。
	single := []Rec{{Seq: 1, OK: true}}
	rec := &seqRecorder{}
	store := NewVersionedStore(0)
	res, err := Replay(context.Background(), single, func(r Rec) error {
		rec.Apply(r)
		return store.Apply(r)
	})
	if err != nil {
		t.Fatalf("单条日志不应报错：%v", err)
	}
	if res.Applied != 1 || res.StopIndex != 1 || res.Gap != nil {
		t.Fatalf("单条日志结果异常：%+v", res)
	}
	assertSeqs(t, rec.Snapshot(), []int{1}, "单条日志观测")
	if store.Version() != 1 || store.Writes() != 1 {
		t.Fatalf("单条日志后状态应为 version=1 writes=1，实际 %d/%d", store.Version(), store.Writes())
	}

	// (b) 空日志：0 应用、无断号、无错误（基线 Replayable(nil)==0 的端到端版）。
	recEmpty := &seqRecorder{}
	resEmpty, err := Replay(context.Background(), nil, recEmpty.Apply)
	if err != nil {
		t.Fatalf("空日志不应报错：%v", err)
	}
	if resEmpty.Applied != 0 || resEmpty.StopIndex != 0 || resEmpty.Gap != nil {
		t.Fatalf("空日志结果异常：%+v", resEmpty)
	}
	if len(recEmpty.Snapshot()) != 0 {
		t.Fatal("空日志不应应用任何记录")
	}

	// (c) 单条锚点序号非 1（如快照基址 42）：首条作为锚点接受。
	base := []Rec{{Seq: 42}}
	recBase := &seqRecorder{}
	resBase, err := Replay(context.Background(), base, recBase.Apply)
	if err != nil || resBase.Gap != nil || resBase.Applied != 1 {
		t.Fatalf("任意首序号锚点应接受：res=%+v err=%v", resBase, err)
	}
	assertSeqs(t, recBase.Snapshot(), []int{42}, "基址单条")

	// (d) 只有一条连续好记录、第二条立即断号（{1,3} 缺 2）：应用 1 条后停止。
	immediate := []Rec{{Seq: 1}, {Seq: 3}}
	recImm := &seqRecorder{}
	resImm, err := Replay(context.Background(), immediate, recImm.Apply)
	var ge *GapError
	if !errors.As(err, &ge) {
		t.Fatalf("{1,3} 应在第二条断号，实际 err=%v", err)
	}
	if resImm.Applied != 1 || ge.Gap.Index != 1 || !equalInts(ge.Gap.Missing, []int{2}) {
		t.Fatalf("{1,3} 停止边界错误：res=%+v gap=%+v", resImm, ge.Gap)
	}
	assertSeqs(t, recImm.Snapshot(), []int{1}, "{1,3} 已应用")

	// (e) 基线中的重复序号边界 {1,2,2}：在第 3 条（下标 2）停止。
	dup := []Rec{{Seq: 1}, {Seq: 2}, {Seq: 2}}
	if Gap(dup) != 2 || Replayable(dup) != 2 {
		t.Fatalf("重复序号边界检测回归：Gap=%d Replayable=%d", Gap(dup), Replayable(dup))
	}
	resDup, err := Replay(context.Background(), dup, func(Rec) error { return nil })
	var geDup *GapError
	if !errors.As(err, &geDup) || geDup.Gap.Kind != GapDuplicate || resDup.Applied != 2 {
		t.Fatalf("重复序号应判 Duplicate 并应用 2 条：res=%+v err=%v", resDup, err)
	}
}

// TestReplay_ContextAndApplyError 错误分支：ctx 取消与 apply 失败都立即停止，
// 不继续消费后续记录。
func TestReplay_ContextAndApplyError(t *testing.T) {
	log := IncidentLog()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	res, err := Replay(ctx, log, func(Rec) error { return nil })
	if !errors.Is(err, context.Canceled) || res.Applied != 0 {
		t.Fatalf("已取消 ctx 应立即返回 Canceled/0 应用：res=%+v err=%v", res, err)
	}

	wantErr := errors.New("apply boom")
	seen := 0
	res, err = Replay(context.Background(), []Rec{{Seq: 1}, {Seq: 2}, {Seq: 3}}, func(Rec) error {
		seen++
		if seen == 2 {
			return wantErr
		}
		return nil
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("应透传 apply 错误，实际 %v", err)
	}
	if res.Applied != 1 || seen != 2 {
		t.Fatalf("apply 失败后应停止：applied=%d seen=%d", res.Applied, seen)
	}

	srcErr := errors.New("source boom")
	_, err = ReplayStream(context.Background(), func() (Rec, bool, error) {
		return Rec{}, false, srcErr
	}, nil)
	if !errors.Is(err, srcErr) {
		t.Fatalf("Source 错误应透传，实际 %v", err)
	}
}

// TestGaps_Kinds 覆盖三种断号形态与多点位置。
func TestGaps_Kinds(t *testing.T) {
	rs := []Rec{
		{Seq: 1}, // 0
		{Seq: 2}, // 1 连续
		{Seq: 5}, // 2 missing [3,4]
		{Seq: 5}, // 3 duplicate
		{Seq: 4}, // 4 backward
		{Seq: 5}, // 5 连续接 4+1
	}
	gaps := Gaps(rs)
	if len(gaps) != 3 {
		t.Fatalf("应检出 3 处断号（下标 2/3/4），实际 %d：%+v", len(gaps), gaps)
	}
	if gaps[0].Index != 2 || gaps[0].Kind != GapMissing || !equalInts(gaps[0].Missing, []int{3, 4}) {
		t.Fatalf("第一处应为 missing [3,4]：%+v", gaps[0])
	}
	if gaps[1].Index != 3 || gaps[1].Kind != GapDuplicate {
		t.Fatalf("第二处应为 duplicate：%+v", gaps[1])
	}
	if gaps[2].Index != 4 || gaps[2].Kind != GapBackward {
		t.Fatalf("第三处应为 backward：%+v", gaps[2])
	}
}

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

func equalRecs(a, b []Rec) bool {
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

// BenchmarkReplayIncident 基准：事故语料（在首断号停止）的单次回放。
func BenchmarkReplayIncident(b *testing.B) {
	log := IncidentLog()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := &seqRecorder{}
		_, _ = Replay(context.Background(), log, rec.Apply)
	}
}

// BenchmarkReplayStream2M 基准：200 万条连续记录的流式回放吞吐（无整日志分配）。
func BenchmarkReplayStream2M(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		c := &CountApplier{}
		_, _ = ReplayStream(context.Background(), ContiguousSource(2_000_000, 1), c.Apply)
	}
}
