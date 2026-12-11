package main

import (
	"fmt"

	"gostore/internal/merge"
)

// runMergeDemo 现场演示分片合并上限事故的判定与修复后的写入路径。
// 量化门禁由 cmd/mergeverify 与 scripts/verify.sh 执行，这里只做可读演示。
func runMergeDemo() {
	const limit = merge.DefaultLimit

	fmt.Println("== 分片合并上限验收演示（limit=1000）==")

	// 事故形状：两个小分片各 600 键，合计 1200。
	a := merge.Shard{ID: 1, Keys: 600}
	b := merge.Shard{ID: 2, Keys: 600}
	d := merge.Evaluate(a, b, limit)
	fmt.Printf("事故判定 %d+%d=%d：merge=%v reason=%s（超上限不合并）\n",
		a.Keys, b.Keys, d.Combined, d.Merge, d.Reason)

	// 缺陷对照：无条件合并 + 旧满片守卫，300 个后续新键全部失败。
	naive := merge.NewNaiveMergeStore(limit, 600, 600)
	combined := naive.MergeUnchecked()
	failures := 0
	for i := 0; i < merge.IncidentWriteBurst; i++ {
		if !naive.Write(fmt.Sprintf("demo-naive-%d", i)) {
			failures++
		}
	}
	fmt.Printf("旧路径对照：无条件合并后单片 %d 键（>%d），后续 %d 写失败 %d 次\n",
		combined, limit, merge.IncidentWriteBurst, failures)

	// 修复路径：Manager 拒绝合并，300 写全部成功。
	m, err := merge.NewIncidentManager(merge.DefaultIncidentScenario())
	if err != nil {
		panic(err)
	}
	rec := m.MergePair(1, 2)
	writeErrors := 0
	for i := 0; i < merge.IncidentWriteBurst; i++ {
		if _, err := m.Write(fmt.Sprintf("demo-fixed-%d", i)); err != nil {
			writeErrors++
		}
	}
	fmt.Printf("修复路径：MergePair merged=%v(%s)；%d 后续写错误=%d；总键数=%d；分布=%v；不变量=%v\n",
		rec.Merged, rec.Decision, merge.IncidentWriteBurst, writeErrors,
		m.TotalKeys(), m.Counts(), m.CheckInvariants() == nil)

	// 边界：500+500 恰好 1000，合法合并且继续写入不退化。
	bm, _ := merge.NewManager(limit)
	_, _ = bm.SeedShardKeys(1, 500, "demo-bd-a")
	_, _ = bm.SeedShardKeys(2, 500, "demo-bd-b")
	br := bm.MergePair(1, 2)
	postErr := 0
	for i := 0; i < 120; i++ {
		if _, err := bm.Write(fmt.Sprintf("demo-bd-post-%d", i)); err != nil {
			postErr++
		}
	}
	fmt.Printf("边界 500+500=1000：merged=%v 幸存片=%d 键；合并后 120 写错误=%d；分布=%v\n",
		br.Merged, bm.Count(1), postErr, bm.Counts())

	fmt.Println("演示完成：超上限不合并、写失败为 0、边界恰等于上限正常合并。")
}
