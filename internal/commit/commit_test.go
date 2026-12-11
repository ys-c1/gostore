package commit

import (
	"sort"
	"testing"
	"time"
)

// 既有骨架用例的修正版：旧断言把“两个落盘点里的最大索引 3”当成多数派
// 索引，但索引 3 只有一个副本持有；按多数派计数，索引 1 有两个落盘副本
// （水位 1 与水位 3 都覆盖索引 1），majority=2 时正确答案是 1。
func TestCommitRules(t *testing.T) {
	es := []Entry{{Index: 1, OnDisk: true}, {Index: 2}, {Index: 3, OnDisk: true}}
	if got := MatchIndex(es, 2); got != 1 {
		t.Fatalf("多数派索引应为 1（旧实现误返最大落盘索引 3）：%d", got)
	}
	if MatchIndex(es[:1], 3) != -1 {
		t.Fatal("副本数不足门槛应返回 -1")
	}
	if !CanCommit(3, 2, true) {
		t.Fatal("票数达标且任期匹配应可提交")
	}
	if CanCommit(3, 2, false) {
		t.Fatal("任期不符不应提交")
	}
	if CanCommit(1, 0, true) {
		t.Fatal("majority<=0 不应提交")
	}
}

// 题面事故形状：五副本、1200 条记录，只有两个副本真正 fsync 到 1200。
// 正确门槛 3 必须拒绝提交；旧错误门槛 n/2=2 会误提交 1200（事故复现）。
func TestIncidentTwoOfFiveMustNotCommit(t *testing.T) {
	durable := []int{1200, 1200, 0, 0, 0}
	if got := DurableCommitIndex(durable, 3); got != 0 {
		t.Fatalf("2/5 落盘不得判定提交，commitIndex=%d", got)
	}
	if got := DurableCommitIndex(durable, 2); got != 1200 {
		t.Fatalf("对照：错误门槛 2（n/2 漏 +1）应复现误提交 1200，得到 %d", got)
	}

	es := []Entry{
		{Index: 1200, Term: 1, OnDisk: true},
		{Index: 1200, Term: 1, OnDisk: true},
		{Index: 0, Term: 0, OnDisk: false},
		{Index: 0, Term: 0, OnDisk: false},
		{Index: 0, Term: 0, OnDisk: false},
	}
	if got := MatchIndex(es, 3); got != -1 {
		t.Fatalf("Entry 口径下 2/5 落盘也不得提交，得到 %d", got)
	}
}

// “副本数恰好过半”边界矩阵：q-1 票不提交，恰好 q 票提交，q+1 票同样提交
// 且水位不退化；奇偶副本数使用同一 n/2+1 判据。
func TestExactMajorityBoundary(t *testing.T) {
	cases := []struct {
		n       int
		q       int
		durable []int
		want    int
		desc    string
	}{
		{3, 2, []int{10, 10, 0}, 10, "3 副本恰好 2 票（过半）"},
		{4, 3, []int{10, 10, 10, 0}, 10, "4 副本恰好 3 票（2 票=恰好一半不算多数派）"},
		{5, 3, []int{1200, 1200, 1200, 0, 0}, 1200, "5 副本恰好 3 票（题面边界）"},
		{6, 4, []int{7, 7, 7, 7, 0, 0}, 7, "6 副本恰好 4 票"},
		{9, 5, []int{3, 3, 3, 3, 3, 0, 0, 0, 0}, 3, "9 副本恰好 5 票"},
		{5, 3, []int{5, 4, 3, 2, 1}, 3, "参差水位取第 3 大"},
	}
	for _, tc := range cases {
		if got := DurableCommitIndex(tc.durable, tc.q); got != tc.want {
			t.Fatalf("%s：want %d got %d（durable=%v q=%d）", tc.desc, tc.want, got, tc.durable, tc.q)
		}
		// 同一向量在 q-1 门槛下的结果不得低于 q 门槛（门槛越松越容易提交）。
		if tc.q > 1 {
			loose := DurableCommitIndex(tc.durable, tc.q-1)
			if loose < tc.want {
				t.Fatalf("%s：q-1 门槛结果 %d 不应低于 q 门槛结果 %d", tc.desc, loose, tc.want)
			}
		}
	}

	// 边界两侧直接对照：5 副本水位 1200，2 票 vs 3 票。
	two := []int{1200, 1200, 0, 0, 0}
	three := []int{1200, 1200, 1200, 0, 0}
	if got := DurableCommitIndex(two, 3); got != 0 {
		t.Fatalf("边界下沿 2 票应不提交：%d", got)
	}
	if got := DurableCommitIndex(three, 3); got != 1200 {
		t.Fatalf("边界上沿恰好 3 票应提交 1200：%d", got)
	}
}

func TestDurableCommitIndexDoesNotMutateInput(t *testing.T) {
	in := []int{3, 1, 2}
	want := append([]int(nil), in...)
	_ = DurableCommitIndex(in, 2)
	for i := range in {
		if in[i] != want[i] {
			t.Fatalf("入参被修改：%v != %v", in, want)
		}
	}
}

// 判定耗时门禁：五副本精确多数派向量上做 5000 次纯判定，
// p99 与最大值都必须在 5ms 以内（实际为亚微秒级，留有数千倍余量）。
func TestDecisionLatencyGate(t *testing.T) {
	const limit = 5 * time.Millisecond
	vec := []int{1200, 1200, 1200, 0, 0}
	lat := make([]time.Duration, 0, 5000)
	for i := 0; i < cap(lat); i++ {
		start := time.Now()
		got := DurableCommitIndex(vec, 3)
		d := time.Since(start)
		if got != 1200 {
			t.Fatalf("判定结果错误：%d", got)
		}
		lat = append(lat, d)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p50 := lat[len(lat)/2]
	p99 := lat[len(lat)*99/100]
	p999 := lat[len(lat)*999/1000]
	max := lat[len(lat)-1]
	t.Logf("判定耗时 p50=%v p99=%v p999=%v max=%v（门禁 %v）", p50, p99, p999, max, limit)
	if p99 > limit {
		t.Fatalf("p99 判定耗时 %v 超过 5ms", p99)
	}
	if max > limit {
		t.Fatalf("最大判定耗时 %v 超过 5ms", max)
	}
}

func BenchmarkDurableCommitIndex(b *testing.B) {
	vec := []int{1200, 1200, 1200, 0, 0}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = DurableCommitIndex(vec, 3)
	}
}
