package split

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestShouldSplitBoundaryAtLimit(t *testing.T) {
	cases := []struct {
		name  string
		keys  int
		limit int
		want  bool
	}{
		{"空片", 0, 100, false},
		{"上限下一个", 99, 100, false},
		{"恰好等于上限（边界必须分裂）", 100, 100, true},
		{"超过上限一个", 101, 100, true},
		{"旧的两倍阈值点", 200, 100, true},
		{"上限为零非法", 100, 0, false},
		{"上限为负非法", 100, -1, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := ShouldSplit(Shard{ID: 1, Keys: tc.keys, Limit: tc.limit}); got != tc.want {
				t.Fatalf("ShouldSplit(Keys=%d, Limit=%d)=%v, want %v", tc.keys, tc.limit, got, tc.want)
			}
		})
	}
}

func TestSplitPointKeepsTotal(t *testing.T) {
	for _, keys := range []int{1, 2, 7, 100, 200, 1000} {
		a, b := SplitPoint(Shard{Keys: keys, Limit: 100})
		if a+b != keys || a < 0 || b < 0 {
			t.Fatalf("SplitPoint(%d)=(%d,%d) 不守恒", keys, a, b)
		}
	}
}

func TestManagerRejectsBadConfigAndEmptyKey(t *testing.T) {
	if _, err := NewManager(Config{Limit: 0}); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("Limit=0 应返回 ErrInvalidLimit， got %v", err)
	}
	if _, err := NewManager(Config{Limit: 1}); !errors.Is(err, ErrInvalidLimit) {
		t.Fatalf("Limit=1 无法切出两个非空片，应返回 ErrInvalidLimit， got %v", err)
	}
	m, err := NewManager(Config{Limit: 8})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Write(""); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("空键应返回 ErrEmptyKey， got %v", err)
	}
	if _, err := m.Has(""); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Has 空键应返回 ErrEmptyKey， got %v", err)
	}
	if _, err := m.SplitShard(999); !errors.Is(err, ErrShardNotFound) {
		t.Fatalf("分裂不存在的分片应返回 ErrShardNotFound， got %v", err)
	}
}

// TestManagerSplitExactlyAtLimit 验证“达到上限即分裂”：第 Limit 个键的写入
// 在同一次调用内触发分裂，分裂后两片均衡、全部键可读、分区校验通过。
func TestManagerSplitExactlyAtLimit(t *testing.T) {
	const limit = 8
	m, err := NewManager(Config{Limit: limit})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < limit-1; i++ {
		if _, err := m.Write(fmt.Sprintf("k-%03d", i)); err != nil {
			t.Fatalf("第 %d 个键写入失败: %v", i, err)
		}
	}
	if got := len(m.Snapshot()); got != 1 {
		t.Fatalf("未达上限不应分裂，分片数=%d， want 1", got)
	}
	if m.TotalKeys() != limit-1 {
		t.Fatalf("键总数=%d， want %d", m.TotalKeys(), limit-1)
	}

	res, err := m.Write("k-007") // 第 8 个键，大小恰好 == Limit
	if err != nil {
		t.Fatalf("到达上限的写入失败（边界退化）: %v", err)
	}
	if !res.Split {
		t.Fatal("Keys==Limit 时必须在本次写入内触发分裂")
	}
	infos := m.Snapshot()
	if len(infos) != 2 {
		t.Fatalf("分裂后分片数=%d， want 2", len(infos))
	}
	if m.TotalKeys() != limit {
		t.Fatalf("分裂后键总数=%d， want %d（分裂不得丢键）", m.TotalKeys(), limit)
	}
	// 上中位分割 8 个有序键：4 + 4。
	var sizes [2]int
	for i, info := range infos {
		if info.Keys > limit {
			t.Fatalf("分片 %d 大小 %d 越过上限 %d", info.ID, info.Keys, limit)
		}
		sizes[i] = info.Keys
	}
	if sizes[0] != 4 || sizes[1] != 4 {
		t.Fatalf("8 键应均分为 4/4，实际 %v（快照顺序按 ID）", sizes)
	}
	for i := 0; i < limit; i++ {
		ok, err := m.Has(fmt.Sprintf("k-%03d", i))
		if err != nil || !ok {
			t.Fatalf("键 k-%03d 分裂后不可读: ok=%v err=%v", i, ok, err)
		}
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("分裂后路由校验失败: %v", err)
	}

	// 边界之后继续写：新片正常增长并可再次分裂，不出现死循环或空片。
	if _, err := m.Write("k-008"); err != nil {
		t.Fatalf("边界后继续写入失败: %v", err)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("边界后路由校验失败: %v", err)
	}
}

// TestConcurrentWritesConsistentSizes 在 race 下跑高并发风暴，
// 并由采样 goroutine 持续观测分片大小与路由分区。
func TestConcurrentWritesConsistentSizes(t *testing.T) {
	const limit = 32
	const writers = 32
	const perWriter = 200 // 6400 键
	m, err := NewManager(Config{Limit: limit})
	if err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	done := make(chan samplerResult, 1)
	go func() {
		s, v, first := runSampler(m, 25*time.Microsecond, stop)
		done <- samplerResult{samples: s, violations: v, first: first}
	}()

	var failures atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				idx := w*perWriter + i
				if _, err := m.Write(fmt.Sprintf("c-%06d", idx)); err != nil {
					failures.Add(1)
					t.Errorf("并发写 c-%06d 失败: %v", idx, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	sr := <-done

	if got := failures.Load(); got != 0 {
		t.Fatalf("并发写失败数=%d", got)
	}
	if sr.violations != 0 {
		t.Fatalf("并发观测到 %d 次一致性违规，首次: %s（采样 %d 次）", sr.violations, sr.first, sr.samples)
	}
	if total := m.TotalKeys(); total != writers*perWriter {
		t.Fatalf("键总数=%d， want %d", total, writers*perWriter)
	}
	missing := 0
	for idx := 0; idx < writers*perWriter; idx++ {
		ok, err := m.Has(fmt.Sprintf("c-%06d", idx))
		if err != nil || !ok {
			missing++
		}
	}
	if missing != 0 {
		t.Fatalf("有 %d 个键读不回", missing)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("最终路由校验失败: %v", err)
	}
	met := m.Metrics()
	if met.MaxSplit > AcceptanceSplitBudget {
		t.Fatalf("最大分裂耗时 %v 超过预算 %v", met.MaxSplit, AcceptanceSplitBudget)
	}
	if met.Splits == 0 {
		t.Fatal("风暴期间应发生多次分裂")
	}
	t.Logf("风暴完成：键=%d 分裂=%d 采样=%d 最大分裂=%s p99 预算内",
		writers*perWriter, met.Splits, sr.samples, met.MaxSplit)
}

// TestManualSplitConcurrentWrites 覆盖“解析旧路由 -> 等锁期间被分裂 -> 重试到子片”
// 这条路径：高上限管理器不自动分裂，后台反复手动分裂根左片，前台并发写入。
func TestManualSplitConcurrentWrites(t *testing.T) {
	m, err := NewManager(Config{Limit: 10000})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		if _, err := m.Write(fmt.Sprintf("m-%04d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := m.SplitShard(1); err != nil {
		t.Fatalf("首次手动分裂失败: %v", err)
	}

	stopSplit := make(chan struct{})
	var splitWG sync.WaitGroup
	splitWG.Add(1)
	go func() {
		defer splitWG.Done()
		for {
			select {
			case <-stopSplit:
				return
			default:
			}
			// 根片 ID 恒为 1 且始终保留为最左片；它可能已被收窄。
			if _, err := m.SplitShard(1); err != nil && !errors.Is(err, ErrSplitTooSmall) {
				t.Errorf("手动分裂根片出现非预期错误: %v", err)
				return
			}
		}
	}()

	const writers = 8
	const per = 100
	var failures atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				idx := w*per + i
				if _, err := m.Write(fmt.Sprintf("r-%06d", idx)); err != nil {
					failures.Add(1)
					t.Errorf("手动分裂并发期间写 r-%06d 失败: %v", idx, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stopSplit)
	splitWG.Wait()

	if got := failures.Load(); got != 0 {
		t.Fatalf("手动分裂并发期间写失败=%d", got)
	}
	if err := m.Validate(); err != nil {
		t.Fatalf("手动分裂并发后路由校验失败: %v", err)
	}
	for idx := 0; idx < writers*per; idx++ {
		ok, err := m.Has(fmt.Sprintf("r-%06d", idx))
		if err != nil || !ok {
			t.Fatalf("键 r-%06d 丢失: ok=%v err=%v", idx, ok, err)
		}
	}
}

// TestAcceptanceReport 运行与 cmd/splitverify 完全相同的验收场景引擎，
// 任何硬门失败都会让 go test 失败。
func TestAcceptanceReport(t *testing.T) {
	rep, err := RunAcceptance()
	if err != nil {
		t.Fatalf("RunAcceptance 执行失败: %v", err)
	}
	for _, g := range rep.Gates {
		t.Logf("门禁[%v] %s :: %s", boolMark(g.Pass), g.Name, g.Detail)
	}
	if !rep.Pass {
		t.Fatal("验收报告存在未通过门禁（详见上面的门禁日志）")
	}
	if !rep.BoundaryDecisionAtEquality || rep.BoundaryDecisionBelow {
		t.Fatal("边界语义错误：应在 Keys==Limit 分裂、Keys==Limit-1 不分裂")
	}
	if rep.StormWriteFailures != 0 || rep.WindowWriteFailures != 0 {
		t.Fatalf("生产路径存在写失败：storm=%d window=%d", rep.StormWriteFailures, rep.WindowWriteFailures)
	}
	if rep.StormConsistencyViolations != 0 || rep.WindowViolations != 0 {
		t.Fatal("并发观测存在分片大小/路由一致性违规")
	}
	if rep.MaxSplitNs > AcceptanceSplitBudget {
		t.Fatalf("最大分裂耗时 %v > 200ms", rep.MaxSplitNs)
	}
	if !rep.LegacyCanaryOK || rep.LegacyFailures != AcceptanceWindowKeys {
		t.Fatalf("旧缺陷对照锚点未复现：canary=%v failures=%d", rep.LegacyCanaryOK, rep.LegacyFailures)
	}
}

func boolMark(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}
