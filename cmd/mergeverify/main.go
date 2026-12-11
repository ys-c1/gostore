// Command mergeverify 是分片合并上限事故的一键量化验收驱动。
//
// 题面事故：两个小分片合并后合计 1200 键，超过单分片上限 1000，
// 缺陷路径仍执行合并，制造出超限分片，导致后续 300 次写入全部失败。
//
// 驱动不使用替身实现：合并判定走 internal/merge 的生产入口
// Evaluate/ShouldMerge 与 Manager.MergePair/RunMergeCycle；
// 事故对照是驱动内一个忠实复刻「不看上限无条件合并 + 旧上限守卫」
// 的朴素模型，跑同一份 1200/300 事故形状，必须真实复现 300 次失败。
//
// 验收口径全部落成可判定检查并写入 JSON：
//  1. 合计 1200>1000 时超上限不合并（纯判定 + Manager 双重拒绝，两片原样保留）；
//  2. 朴素对照模型在同一负载下恰好复现 300 次写失败（证明场景有区分度）；
//  3. 修复后的写入路径在同样 300 个后续写入上失败数为 0，且无分片超限；
//  4. 合计恰好等于上限 1000 的边界合法合并、满片后写入扩容承接不退化；
//  5. 合并判定逐次计时 p99/均值/批量摊销均 ≤ 0.05ms（50000ns）；
//  6. 16 写协程 + 4 读协程 + 并发合并下观测键数一致、不变量成立；
//  7. 驱动进程 /proc/self/status 的 VmHWM 峰值常驻 ≤ 16MiB。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/merge"
)

const defaultJobUID = "reczz28kBH0VYkU1"

// Check 是一条验收项的机器可读结果。
type Check struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Value  any    `json:"value,omitempty"`
	Limit  any    `json:"limit,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// MemoryReport 是进程内存口径。
type MemoryReport struct {
	RSSBytes   int64 `json:"rssBytes"`
	HWMBytes   int64 `json:"hwmBytes"`
	LimitBytes int64 `json:"limitBytes"`
	HeapAlloc  int64 `json:"heapAllocBytes"`
	HeapSys    int64 `json:"heapSysBytes"`
}

// Metrics 汇总场景计数。
type Metrics struct {
	IncidentCombined        int         `json:"incidentCombined"`
	IncidentLimit           int         `json:"incidentLimit"`
	NaiveCombinedAfterMerge int         `json:"naiveCombinedAfterMerge"`
	NaiveWriteFailures      int64       `json:"naiveWriteFailures"`
	NaiveWriteSuccess       int64       `json:"naiveWriteSuccess"`
	FixedWriteCalls         int         `json:"fixedWriteCalls"`
	FixedWriteErrors        int64       `json:"fixedWriteErrors"`
	FixedTotalKeys          int         `json:"fixedTotalKeys"`
	FixedShardCounts        map[int]int `json:"fixedShardCounts"`
	BoundaryCombined        int         `json:"boundaryCombined"`
	BoundaryMergedCount     int         `json:"boundaryMergedCount"`
	BoundaryPostWrites      int         `json:"boundaryPostWrites"`
	BoundaryPostErrors      int64       `json:"boundaryPostErrors"`
	ConcurrentWriters       int         `json:"concurrentWriters"`
	ConcurrentWriterKeys    int         `json:"concurrentWriterKeys"`
	ConcurrentWriteCalls    int64       `json:"concurrentWriteCalls"`
	ConcurrentWriteErrors   int64       `json:"concurrentWriteErrors"`
	ReaderViolations        int64       `json:"readerViolations"`
	ConcurrentExpectedTotal int         `json:"concurrentExpectedTotal"`
	ConcurrentObservedTotal int         `json:"concurrentObservedTotal"`
	ConcurrentMerges        int         `json:"concurrentMerges"`
	ConcurrentFinalShards   int         `json:"concurrentFinalShards"`
	ConcurrentMaxShardKeys  int         `json:"concurrentMaxShardKeys"`
	StormShards             int         `json:"stormShards"`
	StormPerShard           int         `json:"stormPerShard"`
	StormMerges             int         `json:"stormMerges"`
	StormFinalShards        int         `json:"stormFinalShards"`
	StormTotalKeys          int         `json:"stormTotalKeys"`
}

// Report 是落盘的完整验收报告。
type Report struct {
	UID                string             `json:"uid"`
	GeneratedAt        string             `json:"generatedAt"`
	Pass               bool               `json:"pass"`
	Checks             []Check            `json:"checks"`
	Metrics            Metrics            `json:"metrics"`
	DecisionLatency    merge.LatencyStats `json:"decisionLatency"`
	ManagerPairLatency merge.LatencyStats `json:"managerPairLatency"`
	BatchNsPerDecision float64            `json:"batchNsPerDecision"`
	Memory             MemoryReport       `json:"memory"`
}

// naiveMergeStore 是题面缺陷的忠实复刻（与 internal/merge 内的
// NaiveMergeStore 同构，驱动保留自己的副本以明确对照边界）：
// 合并时不判定上限，直接把两片拼成超限分片；写入沿用旧的满片拒绝守卫。
type naiveMergeStore struct {
	limit     int
	a, b      map[string]struct{}
	failures  int64
	successes int64
}

func newNaive(limit, aKeys, bKeys int) *naiveMergeStore {
	return &naiveMergeStore{
		limit: limit,
		a:     toSet(merge.KeysFor("drv-naive-a", aKeys)),
		b:     toSet(merge.KeysFor("drv-naive-b", bKeys)),
	}
}

func toSet(keys []string) map[string]struct{} {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return m
}

func (n *naiveMergeStore) mergeUnchecked() int {
	for k := range n.b {
		n.a[k] = struct{}{}
	}
	return len(n.a)
}

func (n *naiveMergeStore) write(key string) bool {
	if _, ok := n.a[key]; ok {
		n.a[key] = struct{}{}
		n.successes++
		return true
	}
	if len(n.a) >= n.limit {
		n.failures++
		return false
	}
	n.a[key] = struct{}{}
	n.successes++
	return true
}

func main() {
	limit := flag.Int("limit", merge.DefaultLimit, "单分片键数上限（题面 1000）")
	aKeys := flag.Int("a-keys", 600, "事故分片 A 键数")
	bKeys := flag.Int("b-keys", 600, "事故分片 B 键数（A+B=1200）")
	burst := flag.Int("burst", merge.IncidentWriteBurst, "事故后续写入次数（题面 300）")
	boundaryA := flag.Int("boundary-a", 500, "边界分片 A 键数（与 B 合计恰为上限）")
	boundaryB := flag.Int("boundary-b", 500, "边界分片 B 键数")
	boundaryPost := flag.Int("boundary-post", 120, "边界合并后的后续写入数")
	samples := flag.Int("latency-samples", 200000, "决策延迟逐次采样数")
	batchN := flag.Int("batch-n", 1_000_000, "批量摊销计时的决策次数")
	writers := flag.Int("writers", 16, "并发写协程数")
	writerKeys := flag.Int("writer-keys", 120, "每个写协程的互不相同键数")
	readers := flag.Int("readers", 4, "并发观测读协程数")
	stormShards := flag.Int("storm-shards", 24, "混合并发场景的种子分片数")
	stormPer := flag.Int("storm-per", 40, "混合并发场景每分片键数")
	stormWorkers := flag.Int("storm-workers", 6, "并发合并风暴工作协程数")
	stormRounds := flag.Int("storm-rounds", 25, "每个风暴协程的合并周期轮数")
	out := flag.String("out", "artifacts/merge-report.json", "JSON 报告输出路径")
	uid := flag.String("uid", defaultJobUID, "作业 UID（写入报告）")
	flag.Parse()

	if *limit <= 0 || *aKeys < 0 || *bKeys < 0 || *burst <= 0 || *samples <= 0 || *batchN <= 0 ||
		*writers <= 0 || *writerKeys <= 0 || *readers <= 0 || *stormShards <= 0 || *stormPer <= 0 ||
		*stormWorkers <= 0 || *stormRounds <= 0 || *boundaryA < 0 || *boundaryB < 0 || *boundaryPost < 0 {
		fmt.Fprintln(os.Stderr, "参数必须为正数（键数允许 0）")
		os.Exit(2)
	}
	if *aKeys+*bKeys <= *limit {
		fmt.Fprintf(os.Stderr, "事故参数不成立：%d+%d=%d 未超过上限 %d\n", *aKeys, *bKeys, *aKeys+*bKeys, *limit)
		os.Exit(2)
	}
	if *boundaryA+*boundaryB != *limit {
		fmt.Fprintf(os.Stderr, "边界参数不成立：%d+%d != 上限 %d\n", *boundaryA, *boundaryB, *limit)
		os.Exit(2)
	}

	rep := &Report{UID: *uid, GeneratedAt: time.Now().Format(time.RFC3339), Checks: []Check{}}
	mt := Metrics{
		IncidentCombined: *aKeys + *bKeys, IncidentLimit: *limit,
		BoundaryCombined: *boundaryA + *boundaryB, BoundaryPostWrites: *boundaryPost,
		ConcurrentWriters: *writers, ConcurrentWriterKeys: *writerKeys,
		StormShards: *stormShards, StormPerShard: *stormPer,
	}
	passAll := true
	addCheck := func(c Check) {
		rep.Checks = append(rep.Checks, c)
		if !c.Pass {
			passAll = false
		}
		mark := "[PASS] "
		if !c.Pass {
			mark = "[FAIL] "
		}
		fmt.Println(mark + c.Name)
		if c.Detail != "" {
			fmt.Println("       " + c.Detail)
		}
	}

	fmt.Println("================ 分片合并上限事故验收报告 ================")
	fmt.Printf("生成时间：%s\n", rep.GeneratedAt)
	fmt.Printf("事故形状：两片 %d+%d=%d 键，单片上限 %d；后续写入 %d 次\n",
		*aKeys, *bKeys, mt.IncidentCombined, *limit, *burst)
	fmt.Printf("边界形状：%d+%d=%d（恰等于上限）；并发：%d 写协程×%d 键 + %d 读协程\n",
		*boundaryA, *boundaryB, mt.BoundaryCombined, *writers, *writerKeys, *readers)

	// ---- 检查 1：超上限不合并（生产判定 + 生产 Manager）----
	pure := merge.Evaluate(merge.Shard{ID: 1, Keys: *aKeys}, merge.Shard{ID: 2, Keys: *bKeys}, *limit)
	m, err := merge.NewManager(*limit)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, err := m.SeedShardKeys(1, *aKeys, "drv-inc-a"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, err := m.SeedShardKeys(2, *bKeys, "drv-inc-b"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	rec := m.MergePair(1, 2)
	countsBefore := m.Counts()
	check1Pass := !pure.Merge && pure.Reason == merge.ReasonOverLimit &&
		!rec.Merged && rec.Decision == merge.ReasonOverLimit &&
		len(m.Merges()) == 0 && m.ShardCount() == 2 &&
		countsBefore[1] == *aKeys && countsBefore[2] == *bKeys
	addCheck(Check{
		ID:   "over_limit_no_merge",
		Name: "超上限不合并（1200 > 1000 双重拒绝且两片原样保留）",
		Pass: check1Pass,
		Value: map[string]any{
			"pureMerge": pure.Merge, "pureReason": pure.Reason,
			"managerMerged": rec.Merged, "managerReason": rec.Decision,
			"shardCounts": countsBefore, "successfulMerges": len(m.Merges()),
		},
		Limit: map[string]int{"combinedMax": *limit},
		Detail: fmt.Sprintf("Evaluate(%d,%d,limit=%d) => merge=%v reason=%s；Manager.MergePair => merged=%v reason=%s；拒绝后分片计数 %v，成功合并数=%d",
			*aKeys, *bKeys, *limit, pure.Merge, pure.Reason, rec.Merged, rec.Decision, countsBefore, len(m.Merges())),
	})

	// ---- 检查 2：朴素缺陷模型忠实复现 300 次失败（场景区分度）----
	naive := newNaive(*limit, *aKeys, *bKeys)
	naiveCombined := naive.mergeUnchecked()
	for i := 0; i < *burst; i++ {
		naive.write(fmt.Sprintf("drv-naive-post-%d", i))
	}
	mt.NaiveCombinedAfterMerge = naiveCombined
	mt.NaiveWriteFailures = naive.failures
	mt.NaiveWriteSuccess = naive.successes
	naiveRepro := naiveCombined == mt.IncidentCombined && naive.failures == int64(*burst) && naive.successes == 0
	addCheck(Check{
		ID:   "naive_incident_reproduces_300",
		Name: "事故复现对照：无条件合并的旧路径恰好 300 次写失败",
		Pass: naiveRepro,
		Value: map[string]int64{
			"combinedAfterMerge": int64(naiveCombined),
			"writeFailures":      naive.failures,
			"writeSuccess":       naive.successes,
		},
		Limit: map[string]int64{"expectedFailures": int64(*burst)},
		Detail: fmt.Sprintf("朴素模型把两片拼成 %d 键的超限分片（上限 %d），随后 %d 个全新键写入失败=%d、成功=%d（题面口径：失败 300 次）",
			naiveCombined, *limit, *burst, naive.failures, naive.successes),
	})
	if !naiveRepro {
		passAll = false // 场景本身无效时后续结论没有意义
	}

	// ---- 检查 3：修复路径同样 300 写，失败为 0 ----
	var fixedErrs atomic.Int64
	for i := 0; i < *burst; i++ {
		res, werr := m.Write(fmt.Sprintf("drv-fixed-post-%d", i))
		if werr != nil {
			fixedErrs.Add(1)
		}
		if !res.Added {
			// 新前缀键必须都是新增；若出现覆盖说明场景键冲突。
			fixedErrs.Add(1)
		}
	}
	mt.FixedWriteCalls = *burst
	mt.FixedWriteErrors = fixedErrs.Load()
	mt.FixedTotalKeys = m.TotalKeys()
	mt.FixedShardCounts = m.Counts()
	maxFixed := 0
	for _, c := range mt.FixedShardCounts {
		if c > maxFixed {
			maxFixed = c
		}
	}
	check3Pass := mt.FixedWriteErrors == 0 && mt.FixedTotalKeys == *aKeys+*bKeys+*burst && maxFixed <= *limit &&
		m.CheckInvariants() == nil && len(m.Merges()) == 0
	addCheck(Check{
		ID:   "zero_write_failures",
		Name: "修复后 300 次后续写入失败为 0",
		Pass: check3Pass,
		Value: map[string]any{
			"writeCalls": *burst, "writeErrors": mt.FixedWriteErrors,
			"totalKeys": mt.FixedTotalKeys, "shardCounts": mt.FixedShardCounts, "maxShardKeys": maxFixed,
		},
		Limit: map[string]int64{"writeErrors": 0, "perShardMax": int64(*limit)},
		Detail: fmt.Sprintf("同一 600+600 初始形状拒绝合并后，%d 个写入全部成功（errors=%d），总键数=%d，分片分布 %v，最大单片=%d≤%d，不变量校验通过",
			*burst, mt.FixedWriteErrors, mt.FixedTotalKeys, mt.FixedShardCounts, maxFixed, *limit),
	})

	// ---- 检查 4：恰好等于上限的边界不退化 ----
	bm, err := merge.NewManager(*limit)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, err := bm.SeedShardKeys(1, *boundaryA, "drv-bd-a"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, err := bm.SeedShardKeys(2, *boundaryB, "drv-bd-b"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	bBefore := merge.Evaluate(merge.Shard{ID: 1, Keys: *boundaryA}, merge.Shard{ID: 2, Keys: *boundaryB}, *limit)
	bRec := bm.MergePair(1, 2)
	mt.BoundaryMergedCount = bm.Count(1)
	var bdErrs atomic.Int64
	for i := 0; i < *boundaryPost; i++ {
		res, werr := bm.Write(fmt.Sprintf("drv-bd-post-%d", i))
		if werr != nil || res.ShardID == 1 {
			bdErrs.Add(1) // 满片 1 不应再接收新键
		}
	}
	bCounts := bm.Counts()
	bMax := 0
	for _, c := range bCounts {
		if c > bMax {
			bMax = c
		}
	}
	above := merge.ShouldMerge(merge.Shard{ID: 1, Keys: *boundaryA}, merge.Shard{ID: 2, Keys: *boundaryB + 1}, *limit)
	mt.BoundaryPostErrors = bdErrs.Load()
	check4Pass := bBefore.Merge && bRec.Merged && bRec.Combined == *limit &&
		mt.BoundaryMergedCount == *limit && !above &&
		mt.BoundaryPostErrors == 0 && bCounts[1] == *limit && bCounts[3] == *boundaryPost &&
		bMax <= *limit && bm.CheckInvariants() == nil
	addCheck(Check{
		ID:   "boundary_exact_limit_no_regression",
		Name: "合计恰好等于上限 1000 的边界合并放行且后续写入不退化",
		Pass: check4Pass,
		Value: map[string]any{
			"exactDecision": bBefore.Reason, "merged": bRec.Merged,
			"survivorCount": mt.BoundaryMergedCount, "oneOverDecision": above,
			"postWriteErrors": mt.BoundaryPostErrors, "postCounts": bCounts,
		},
		Limit: map[string]int{"boundary": *limit},
		Detail: fmt.Sprintf("%d+%d=%d：Evaluate 放行（reason=%s），合并后幸存片恰好 %d 键；+1=1001 的组合被拒绝；随后 %d 写全部由新分片 3 承接（counts=%v，errors=%d），满片保持 %d 不退化",
			*boundaryA, *boundaryB, mt.BoundaryCombined, bBefore.Reason, mt.BoundaryMergedCount,
			*boundaryPost, bCounts, mt.BoundaryPostErrors, *limit),
	})

	// ---- 检查 5：合并判定时延 ≤ 0.05ms ----
	latA := merge.Shard{ID: 1, Keys: *aKeys}
	latB := merge.Shard{ID: 2, Keys: *bKeys}
	var sink merge.Decision
	for i := 0; i < 10000; i++ {
		sink = merge.Evaluate(latA, latB, *limit)
	}
	rep.DecisionLatency = merge.MeasureLatency(*samples, func() { sink = merge.Evaluate(latA, latB, *limit) })
	rep.BatchNsPerDecision = merge.MeasureBatchLatency(*batchN, func() { _ = merge.ShouldMerge(latA, latB, *limit) })

	latMgr, err := merge.NewManager(*limit)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, err := latMgr.SeedShardKeys(1, *aKeys, "drv-lat-a"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if _, err := latMgr.SeedShardKeys(2, *bKeys, "drv-lat-b"); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	rep.ManagerPairLatency = merge.MeasureLatency(*samples/10, func() {
		_, _ = latMgr.DecidePair(1, 2)
	})
	budget := merge.DecisionBudgetNs
	latPass := rep.DecisionLatency.P99Ns <= budget && int64(rep.DecisionLatency.MeanNs) <= budget &&
		int64(rep.BatchNsPerDecision) <= budget && rep.ManagerPairLatency.P99Ns <= budget
	addCheck(Check{
		ID:   "decision_latency_0_05ms",
		Name: "合并判定 0.05 毫秒以内",
		Pass: latPass,
		Value: map[string]int64{
			"pureP50Ns": rep.DecisionLatency.P50Ns, "pureP99Ns": rep.DecisionLatency.P99Ns,
			"pureMaxNs": rep.DecisionLatency.MaxNs, "pureMeanNs": int64(rep.DecisionLatency.MeanNs),
			"batchNsPerDecision": int64(rep.BatchNsPerDecision),
			"managerPairP99Ns":   rep.ManagerPairLatency.P99Ns,
		},
		Limit: map[string]int64{"budgetNs": budget},
		Detail: fmt.Sprintf("真实 Evaluate 逐次采样 %d：p50=%dns p99=%dns max=%dns mean=%.1fns；批量 %d 次摊销 %.2fns/次；含读锁与地图计数的 Manager.DecidePair p99=%dns。门限 %dns（0.05ms）",
			rep.DecisionLatency.Samples, rep.DecisionLatency.P50Ns, rep.DecisionLatency.P99Ns,
			rep.DecisionLatency.MaxNs, rep.DecisionLatency.MeanNs, *batchN, rep.BatchNsPerDecision,
			rep.ManagerPairLatency.P99Ns, budget),
	})
	_ = sink

	// ---- 检查 6：并发写入观测键数一致（写 + 读 + 合并周期混合风暴）----
	cc, err := merge.NewManager(*limit)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	for id := 1; id <= *stormShards; id++ {
		if _, err := cc.SeedShardKeys(id, *stormPer, fmt.Sprintf("drv-cc-seed-%d", id)); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	var readerViolations atomic.Int64
	stopReaders := make(chan struct{})
	var readerWG sync.WaitGroup
	for r := 0; r < *readers; r++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
				}
				counts, total := cc.Snapshot()
				sum, mx := 0, 0
				for _, c := range counts {
					if c < 0 || c > *limit {
						readerViolations.Add(1)
					}
					if c > mx {
						mx = c
					}
					sum += c
				}
				if sum != total {
					readerViolations.Add(1)
				}
				runtime.Gosched()
			}
		}()
	}

	writersDone := make(chan struct{})
	var mergeWG sync.WaitGroup
	for w := 0; w < 2; w++ {
		mergeWG.Add(1)
		go func() {
			defer mergeWG.Done()
			for {
				select {
				case <-writersDone:
					return
				default:
				}
				cc.RunMergeCycle()
				runtime.Gosched()
			}
		}()
	}

	var writerWG sync.WaitGroup
	var writeCalls, writeErrors atomic.Int64
	for g := 0; g < *writers; g++ {
		writerWG.Add(1)
		go func(g int) {
			defer writerWG.Done()
			for i := 0; i < *writerKeys; i++ {
				writeCalls.Add(1)
				if _, werr := cc.Write(fmt.Sprintf("drv-cc-w-%d-%d", g, i)); werr != nil {
					writeErrors.Add(1)
				}
			}
			writeCalls.Add(1)
			if _, werr := cc.Write("drv-cc-hot-shared"); werr != nil {
				writeErrors.Add(1)
			}
		}(g)
	}
	writerWG.Wait()
	close(writersDone)
	mergeWG.Wait()
	close(stopReaders)
	readerWG.Wait()
	cc.RunMergeCycle() // 收敛到无对可并

	mt.ConcurrentWriteCalls = writeCalls.Load()
	mt.ConcurrentWriteErrors = writeErrors.Load()
	mt.ReaderViolations = readerViolations.Load()
	mt.ConcurrentObservedTotal = cc.TotalKeys()
	mt.ConcurrentExpectedTotal = *stormShards**stormPer + *writers**writerKeys + 1
	mt.ConcurrentMerges = len(cc.Merges())
	mt.ConcurrentFinalShards = cc.ShardCount()
	ccCounts := cc.Counts()
	for _, c := range ccCounts {
		if c > mt.ConcurrentMaxShardKeys {
			mt.ConcurrentMaxShardKeys = c
		}
	}
	// 全量键存在性复核（合并迁移不得丢键）。
	missing := 0
	for id := 1; id <= *stormShards; id++ {
		for i := 0; i < *stormPer; i++ {
			if !cc.Has(fmt.Sprintf("drv-cc-seed-%d-%d", id, i)) {
				missing++
			}
		}
	}
	for g := 0; g < *writers; g++ {
		for i := 0; i < *writerKeys; i++ {
			if !cc.Has(fmt.Sprintf("drv-cc-w-%d-%d", g, i)) {
				missing++
			}
		}
	}
	if !cc.Has("drv-cc-hot-shared") {
		missing++
	}
	check6Pass := mt.ConcurrentWriteErrors == 0 && mt.ReaderViolations == 0 && missing == 0 &&
		mt.ConcurrentObservedTotal == mt.ConcurrentExpectedTotal && mt.ConcurrentMaxShardKeys <= *limit &&
		cc.CheckInvariants() == nil
	addCheck(Check{
		ID:   "concurrent_counts_consistent",
		Name: "并发写入下观测到的键数一致",
		Pass: check6Pass,
		Value: map[string]any{
			"writeCalls": mt.ConcurrentWriteCalls, "writeErrors": mt.ConcurrentWriteErrors,
			"readerViolations": mt.ReaderViolations, "missingKeys": missing,
			"expectedTotal": mt.ConcurrentExpectedTotal, "observedTotal": mt.ConcurrentObservedTotal,
			"merges": mt.ConcurrentMerges, "finalShards": mt.ConcurrentFinalShards,
			"maxShardKeys": mt.ConcurrentMaxShardKeys,
		},
		Limit: map[string]int64{"errors": 0, "violations": 0, "perShardMax": int64(*limit)},
		Detail: fmt.Sprintf("%d 个写协程共 %d 次写、%d 个读协程飞行快照、2 个合并协程并发周期；写错误=%d 读不一致=%d 丢键=%d；终态总键 %d==期望 %d；合并 %d 次后 %d 个分片，最大单片 %d≤%d，不变量通过",
			*writers, mt.ConcurrentWriteCalls, *readers, mt.ConcurrentWriteErrors, mt.ReaderViolations, missing,
			mt.ConcurrentObservedTotal, mt.ConcurrentExpectedTotal, mt.ConcurrentMerges,
			mt.ConcurrentFinalShards, mt.ConcurrentMaxShardKeys, *limit),
	})

	// ---- 检查 6b：纯并发合并风暴的确定性收敛（与 -race 单测同构）----
	sm, err := merge.NewManager(*limit)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	const stormNShards, stormNPer = 40, 20
	for id := 1; id <= stormNShards; id++ {
		if _, err := sm.SeedShardKeys(id, stormNPer, fmt.Sprintf("drv-storm-%d", id)); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	var stormWG sync.WaitGroup
	for w := 0; w < *stormWorkers; w++ {
		stormWG.Add(1)
		go func() {
			defer stormWG.Done()
			for r := 0; r < *stormRounds; r++ {
				sm.RunMergeCycle()
			}
		}()
	}
	stormWG.Wait()
	sm.RunMergeCycle()
	mt.StormMerges = len(sm.Merges())
	mt.StormFinalShards = sm.ShardCount()
	mt.StormTotalKeys = sm.TotalKeys()
	stormOK := mt.StormTotalKeys == stormNShards*stormNPer && mt.StormFinalShards == 1 &&
		mt.StormMerges == stormNShards-1 && sm.CheckInvariants() == nil
	addCheck(Check{
		ID:   "concurrent_merge_storm_converges",
		Name: "并发合并风暴确定性收敛：40 片×20 键合并为 1 片且 39 次合并、零丢键",
		Pass: stormOK,
		Value: map[string]int{
			"merges": mt.StormMerges, "finalShards": mt.StormFinalShards, "totalKeys": mt.StormTotalKeys,
		},
		Limit: map[string]int{"merges": stormNShards - 1, "finalShards": 1},
		Detail: fmt.Sprintf("%d 个合并协程各跑 %d 周期后再收敛：成功合并 %d 次（期望 %d），最终分片 %d（期望 1），总键 %d（期望 %d），不变量通过",
			*stormWorkers, *stormRounds, mt.StormMerges, stormNShards-1, mt.StormFinalShards,
			mt.StormTotalKeys, stormNShards*stormNPer),
	})

	// ---- 检查 7：常驻内存 ≤ 16MB（真实 /proc 读数，VmHWM 为峰值）----
	runtime.GC()
	runtime.GC()
	rss, hwm, memErr := merge.ProcessMemory()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rep.Memory = MemoryReport{RSSBytes: rss, HWMBytes: hwm, LimitBytes: merge.MemoryLimitBytes,
		HeapAlloc: int64(ms.HeapAlloc), HeapSys: int64(ms.HeapSys)}
	memPass := memErr == nil && hwm > 0 && hwm <= merge.MemoryLimitBytes
	memDetail := fmt.Sprintf("VmRSS=%.2fMiB VmHWM=%.2fMiB（16MiB 上限）HeapAlloc=%.2fMiB",
		float64(rss)/1048576, float64(hwm)/1048576, float64(ms.HeapAlloc)/1048576)
	if memErr != nil {
		memDetail = "读取内存失败：" + memErr.Error()
	}
	addCheck(Check{
		ID:     "resident_memory_16mb",
		Name:   "常驻内存 16MB 以内",
		Pass:   memPass,
		Value:  map[string]int64{"rssBytes": rss, "hwmBytes": hwm},
		Limit:  merge.MemoryLimitBytes,
		Detail: memDetail,
	})

	rep.Metrics = mt
	rep.Pass = passAll
	fmt.Println()
	if rep.Pass {
		fmt.Println("================ 总体结论：PASS（全部验收口径满足）================")
	} else {
		fmt.Println("================ 总体结论：FAIL（存在未满足的验收项）================")
	}
	fmt.Println("证据 JSON：" + *out)

	if dir := filepath.Dir(*out); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintln(os.Stderr, "创建报告目录失败:", err)
			os.Exit(1)
		}
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, "序列化报告失败:", err)
		os.Exit(1)
	}
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "写报告失败:", err)
		os.Exit(1)
	}
	if !rep.Pass {
		os.Exit(1)
	}
}
