package vclock

import (
	"encoding/json"
	"testing"
)

// TestCompareRelationTable 锁定因果比较口径，包括题目事故的首对时钟，
// 以及 vclock_test.go 既有的“空时钟不构成因果”包内约定。
func TestCompareRelationTable(t *testing.T) {
	cases := []struct {
		name string
		a, b Clock
		want Relation
	}{
		{"事故首对：A 的 {1:1} 先于 B 折叠后写出的 {1:1,2:1}", Clock{1: 1}, Clock{1: 1, 2: 1}, RelationBefore},
		{"反向不成立", Clock{1: 1, 2: 1}, Clock{1: 1}, RelationAfter},
		{"朴素误判对：{1:1} 与 {2:1} 真并发", Clock{1: 1}, Clock{2: 1}, RelationConcurrent},
		{"完全相等", Clock{1: 2, 2: 3}, Clock{1: 2, 2: 3}, RelationEqual},
		{"缺失分量按 0：{1:2} 支配 {1:1}", Clock{1: 2}, Clock{1: 1}, RelationAfter},
		{"互有大小分量即并发", Clock{1: 5, 2: 1}, Clock{1: 4, 2: 2}, RelationConcurrent},
		{"单节点长链相邻", Clock{1: 299}, Clock{1: 300}, RelationBefore},
		{"空时钟沿用包内约定：空 vs 非空不判因果", Clock{}, Clock{1: 1}, RelationConcurrent},
		{"两个空时钟相等", Clock{}, Clock{}, RelationEqual},
		{"显式零值与缺失等价", Clock{1: 0}, Clock{}, RelationEqual},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := Compare(tc.a, tc.b); got != tc.want {
				t.Fatalf("Compare(%v, %v) = %s，期望 %s", tc.a, tc.b, got, tc.want)
			}
			// 对称性：Before/After 必须互为镜像。
			rev := Compare(tc.b, tc.a)
			switch tc.want {
			case RelationBefore:
				if rev != RelationAfter {
					t.Fatalf("反向比较应为 After，实际 %s", rev)
				}
			case RelationAfter:
				if rev != RelationBefore {
					t.Fatalf("反向比较应为 Before，实际 %s", rev)
				}
			default:
				if rev != tc.want {
					t.Fatalf("对称比较不一致：%s vs %s", tc.want, rev)
				}
			}
		})
	}
}

// TestCorrectWriteRuleFoldsObservedHistory 直接验证根因修复：
// 节点写入前必须折叠已观测时钟，而不是只盖自己的分量。
func TestCorrectWriteRuleFoldsObservedHistory(t *testing.T) {
	a := NewNode(1)
	b := NewNode(2)

	va := a.Write("meta/k", "A-1")
	if !clocksEqual(va.Clock, Clock{1: 1}) {
		t.Fatalf("节点1首次写时钟应为 {1:1}，实际 %v", va.Clock)
	}

	// 未观测 A 时 B 在另一个 key 上的首次写确实只含自己（这正是故障模型）。
	beforeObserve := b.Write("meta/k-unobserved", "B-before-observe")
	if !clocksEqual(beforeObserve.Clock, Clock{2: 1}) {
		t.Fatalf("未观测时节点2写时钟应为 {2:1}，实际 %v", beforeObserve.Clock)
	}

	// 正式事故时序：B 在 key=meta/k 上此前没有任何写入，
	// 收到并折叠 A 的更新后再写。
	b.Observe(va)
	vb := b.Write("meta/k", "B-2")
	if !clocksEqual(vb.Clock, Clock{1: 1, 2: 1}) {
		t.Fatalf("折叠后节点2写时钟应为 {1:1,2:1}，实际 %v", vb.Clock)
	}
	if Compare(va.Clock, vb.Clock) != RelationBefore {
		t.Fatalf("真实有先后的两次写必须判 Before，实际 %s", Compare(va.Clock, vb.Clock))
	}

	// 再传播回 A，A 的第二次写应在两个分量上都延续链。
	a.Observe(vb)
	va2 := a.Write("meta/k", "A-2")
	if !clocksEqual(va2.Clock, Clock{1: 2, 2: 1}) {
		t.Fatalf("A 第二次写时钟应为 {1:2,2:1}，实际 %v", va2.Clock)
	}
	if Compare(vb.Clock, va2.Clock) != RelationBefore {
		t.Fatalf("A 的第二次写应因果后于 B 的写")
	}
}

// TestIncident300UpdatesZeroMisjudgment 原样回放题目中的 300 条事故，
// 断言修复后误判（人工合并）为 0，且朴素故障模型恰好复现 300 条误判。
func TestIncident300UpdatesZeroMisjudgment(t *testing.T) {
	res := ReplayIncident(AcceptanceIncidentKeys)
	if res.Keys != 300 {
		t.Fatalf("事故规模应为 300，实际 %d", res.Keys)
	}
	if res.FixedConflicts != 0 {
		t.Fatalf("修复后 300 条更新误判冲突数 = %d，要求 0", res.FixedConflicts)
	}
	if res.FixedOrdered != 300 {
		t.Fatalf("正确判为因果后继的条数 = %d，要求 300", res.FixedOrdered)
	}
	if res.NaiveConflicts != 300 {
		t.Fatalf("朴素故障模型应对照复现 300 条误判，实际 %d", res.NaiveConflicts)
	}
	if res.SequentialConflicts != 0 {
		t.Fatalf("单 key 300 链式更新出现 %d 个冲突/乱序", res.SequentialConflicts)
	}
	t.Logf("事故回放：修复后冲突=%d，因果有序=%d；朴素模型误判=%d；首对 %v -> %v (%s)",
		res.FixedConflicts, res.FixedOrdered, res.NaiveConflicts,
		res.FirstNode1Clock, res.FirstNode2Clock, res.FirstVerdict)
}

// TestMetadataStoreVerdictPolicy 覆盖仲裁点的四种判定与计数语义。
func TestMetadataStoreVerdictPolicy(t *testing.T) {
	s := NewMetadataStore()
	v1 := Version{Key: "k", Node: 1, Value: "a", Clock: Clock{1: 1}}
	if got := s.Ingest(v1); got != VerdictCausalNewer {
		t.Fatalf("首版应建立当前版本，got=%s", got)
	}
	// 因果后继：采纳。
	v2 := Version{Key: "k", Node: 2, Value: "b", Clock: Clock{1: 1, 2: 1}}
	if got := s.Ingest(v2); got != VerdictCausalNewer {
		t.Fatalf("因果后继应采纳，got=%s", got)
	}
	cur, ok := s.Current("k")
	if !ok || cur.Value != "b" {
		t.Fatalf("当前版本应为 v2，实际 %+v ok=%v", cur, ok)
	}
	// 旧版本：丢弃，当前不变。
	old := Version{Key: "k", Node: 1, Value: "old", Clock: Clock{1: 1}}
	if got := s.Ingest(old); got != VerdictStale {
		t.Fatalf("旧版本应判 Stale，got=%s", got)
	}
	if cur, _ := s.Current("k"); cur.Value != "b" {
		t.Fatalf("Stale 不得覆盖当前版本，实际 %q", cur.Value)
	}
	// 重复投递：幂等。
	if got := s.Ingest(v2); got != VerdictDuplicate {
		t.Fatalf("相同时钟重复投递应判 Duplicate，got=%s", got)
	}
	// 真并发：记录冲突，不静默覆盖。
	conc := Version{Key: "k", Node: 3, Value: "c", Clock: Clock{3: 1}}
	if got := s.Ingest(conc); got != VerdictConcurrent {
		t.Fatalf("互不可支配应判 Concurrent，got=%s", got)
	}
	records := s.ConflictRecords()
	if len(records) != 1 || records[0].Key != "k" {
		t.Fatalf("应保留 1 条冲突明细，实际 %+v", records)
	}
	st := s.Stats()
	if st.Ingested != 5 || st.Accepted != 2 || st.Stale != 1 || st.Duplicate != 1 || st.Conflicts != 1 {
		t.Fatalf("计数不符合预期：%+v", st)
	}
	// 读出的时钟是深拷贝：改写不影响存储内部。
	c, _ := s.ClockOf("k")
	c[2] = 999
	if c2, _ := s.ClockOf("k"); c2[2] != 1 {
		t.Fatalf("ClockOf 必须返回深拷贝，内部被污染：%v", c2)
	}
}

// TestSingleNodeWriterBoundaryNoRegression 锁定“只有一个节点写入”边界。
func TestSingleNodeWriterBoundaryNoRegression(t *testing.T) {
	ordered, conflicts, ok, detail := runBoundary(AcceptanceIncidentKeys)
	if !ok {
		t.Fatalf("单节点写入边界退化：ordered=%d conflicts=%d detail=%s", ordered, conflicts, detail)
	}
	t.Log(detail)
}

// TestConcurrentMetadataVectorsConsistent 在真实 goroutine + 并发观察者下
// 验证向量一致性；本测试在 `go test -race` 下同样必须通过。
func TestConcurrentMetadataVectorsConsistent(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ConcurrencyGoroutines = 16
	cfg.ConcurrencyWrites = 64
	ok, detail := runConcurrency(cfg)
	if !ok {
		t.Fatalf("并发向量一致性检查失败：%s", detail)
	}
	t.Log(detail)
}

// TestComparisonLatencyUnder005ms 把“比较耗时 0.05 毫秒以内”固化为硬断言。
// 口径为代表性 workload 上的平均每次 Compare 耗时（与 Benchmark 同一热路径）。
func TestComparisonLatencyUnder005ms(t *testing.T) {
	nsOp, p50, p99 := measureLatency(100_000)
	t.Logf("Compare 平均 %.1f ns/op (%.4f ms)，p50=%.0f ns p99=%.0f ns；阈值 50000 ns", nsOp, nsOp/1e6, p50, p99)
	if nsOp > float64(AcceptanceCompareLimitNS) {
		t.Fatalf("比较平均耗时 %.1f ns 超过 0.05ms 上限 %d ns", nsOp, AcceptanceCompareLimitNS)
	}
}

// TestAcceptanceGate 跑完整验收引擎（含 DAG 差分、并发、耗时），
// 是 `go test ./...` 与平台验证脚本都会执行的总闸门。
// RSS 硬闸门不在测试进程内开启（测试进程本身含 Go 测试框架基线），
// 由 cmd/vclockcheck 独立驱动按 VmHWM 判定 16MiB。
func TestAcceptanceGate(t *testing.T) {
	rep := RunAcceptance(DefaultConfig())
	data, _ := json.MarshalIndent(rep, "", "  ")
	t.Logf("验收报告：\n%s", data)
	for _, c := range rep.Checks {
		if !c.OK {
			t.Errorf("验收口径未通过：%s -> %s", c.Name, c.Detail)
		}
	}
	if !rep.Pass {
		t.Fatal("验收引擎判定 PASS=false")
	}
	if rep.OracleMismatches != 0 || rep.OracleChecks == 0 {
		t.Fatalf("因果预言机核对异常：checks=%d mismatches=%d", rep.OracleChecks, rep.OracleMismatches)
	}
	if rep.CompareNSOp > float64(AcceptanceCompareLimitNS) {
		t.Fatalf("比较耗时 %.1f ns 超阈值", rep.CompareNSOp)
	}
}

func BenchmarkCompareIncidentPair(b *testing.B) {
	a := Clock{1: 1}
	c := Clock{1: 1, 2: 1}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Compare(a, c)
	}
}

func BenchmarkCompareEightNode(b *testing.B) {
	a := Clock{1: 12, 2: 8, 3: 20, 4: 3, 5: 9, 6: 14, 7: 2, 8: 30}
	c := Clock{1: 12, 2: 9, 3: 21, 4: 3, 5: 10, 6: 14, 7: 4, 8: 31}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = Compare(a, c)
	}
}

func BenchmarkHappensBeforeTwoNode(b *testing.B) {
	a := Clock{1: 1}
	c := Clock{1: 1, 2: 1}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = HappensBefore(a, c)
	}
}

func BenchmarkMetadataStoreIngest(b *testing.B) {
	s := NewMetadataStore()
	versions := make([]Version, 256)
	for i := range versions {
		versions[i] = Version{Key: "hot", Node: i%16 + 1, Value: "x", Clock: Clock{i%16 + 1: i/16 + 1}}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Ingest(versions[i%len(versions)])
	}
}
