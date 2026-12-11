package conflict

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// AcceptanceConfig 是验收 workload 的参数。默认值即题目验收规模：
// 两个地域对同一个键并发改写 1200 次、全部使用相同逻辑时钟、每个地域
// 都从自己的 1 号节点写入（节点号相同，最坏的情况）；随后 1200 次读。
type AcceptanceConfig struct {
	Writes           int   // 并发写入次数（事故规模 1200）
	Reads            int   // 并发读次数（事故规模 1200）
	Clock            int   // 所有写入使用的逻辑时钟（相同，即边界）
	Node             int   // 两个地域本地节点号（相同，旧规则退化的根因）
	Orders           int   // 不同到达顺序的副本数（确定性抽样）
	BoundaryRounds   int   // 相同时钟边界的重复收敛轮数
	MemoryKeys       int   // 容量上限场景的键数
	MemoryExtra      int   // 超出容量后再写的键数
	HotKeyWrites     int   // 单键反复写入次数（验证内存与写入量无关）
	MemoryLimitBytes int64 // 常驻内存上限（验收 16MiB）
	CheckMemory      bool  // 是否在本进程度量 RSS（独立驱动开启）
}

// DefaultAcceptanceConfig 返回验收默认参数。
func DefaultAcceptanceConfig() AcceptanceConfig {
	return AcceptanceConfig{
		Writes:           1200,
		Reads:            1200,
		Clock:            42,
		Node:             1,
		Orders:           16,
		BoundaryRounds:   32,
		MemoryKeys:       16384,
		MemoryExtra:      16384,
		HotKeyWrites:     200000,
		MemoryLimitBytes: 16 << 20,
		CheckMemory:      true,
	}
}

// Check 是单项验收结果。
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// PairStats 是冲突判定的精确率/召回率统计。
type PairStats struct {
	Pairs         int64 `json:"pairs"`
	TrueConflicts int64 `json:"trueConflicts"`
	Detected      int64 `json:"detected"`
	FalsePositive int64 `json:"falsePositive"`
	FalseNegative int64 `json:"falseNegative"`
}

// Report 是一次完整验收的实测报告。
type Report struct {
	Pass        bool             `json:"pass"`
	GeneratedAt string           `json:"generatedAt"`
	Config      AcceptanceConfig `json:"config"`
	Checks      []Check          `json:"checks"`

	// 冲突判定
	Detection PairStats `json:"detection"`

	// 胜出规则确定性
	OrdersCompared         int    `json:"ordersCompared"`
	OrderDivergences       int    `json:"orderDivergences"`
	AntiSymmetryViolations int    `json:"antiSymmetryViolations"`
	Winner                 string `json:"winner"`
	WinnerClock            int    `json:"winnerClock"`
	WinnerNode             int    `json:"winnerNode"`

	// 读一致性与并发
	ReplicaDivergences      int   `json:"replicaDivergences"`
	ReadConsistencyMismatch int64 `json:"readConsistencyMismatches"`
	ConcurrentReads         int64 `json:"concurrentReads"`
	ReadsDuringWrites       int64 `json:"readsDuringWrites"`
	ConcurrentReadMismatch  int64 `json:"concurrentReadMismatches"`
	MonotonicViolations     int64 `json:"monotonicViolations"`
	BackwardAfterPut        int64 `json:"backwardAfterPut"`

	// 相同时钟边界
	EqualClockPairs     int64 `json:"equalClockPairs"`
	EqualNodePairs      int64 `json:"equalNodePairs"`
	BoundaryDivergences int   `json:"boundaryDivergences"`
	BoundaryRounds      int   `json:"boundaryRounds"`

	// 内存
	MemHeapDeltaBytes int64 `json:"memHeapDeltaBytes"`
	MemRSSBytes       int64 `json:"memRssBytes"`
	MemHWMBytes       int64 `json:"memHwmBytes"`
	MemoryLimitBytes  int64 `json:"memoryLimitBytes"`
	MemoryChecked     bool  `json:"memoryChecked"`
	MemoryKeysStored  int   `json:"memoryKeysStored"`
	MemoryRejected    int64 `json:"memoryRejected"`
	HotKeyWrites      int   `json:"hotKeyWrites"`
	HotKeyEntries     int   `json:"hotKeyEntries"`
	HotKeyHeapDelta   int64 `json:"hotKeyHeapDeltaBytes"`

	// 修复前对照
	Baseline *BaselineResult `json:"baseline,omitempty"`
}

// RunAcceptance 执行全部验收项并返回报告。任何一项不满足时 Pass=false。
func RunAcceptance(cfg AcceptanceConfig) *Report {
	if cfg.Writes <= 0 {
		cfg.Writes = 1
	}
	r := &Report{
		GeneratedAt:      time.Now().Format(time.RFC3339),
		Config:           cfg,
		MemoryLimitBytes: cfg.MemoryLimitBytes,
		MemoryChecked:    cfg.CheckMemory,
	}

	vers := incidentVersions(cfg)

	// 1) 冲突判定：对全部版本对按独立口径（同键+同时钟+不同值）求真值，
	//    再与 Conflicted 的返回逐对核对，另用显式探针检查误报。
	r.Detection = checkConflicts(vers)

	// 2) 胜出规则确定性：不同到达顺序、正反序、全部版本对反对称。
	confirmed, diverged, anti, orders := checkDeterminism(cfg, vers)
	r.Winner = confirmed.Value
	r.WinnerClock = confirmed.Clock
	r.WinnerNode = confirmed.Node
	r.OrdersCompared = orders
	r.OrderDivergences = diverged
	r.AntiSymmetryViolations = anti

	// 3) 并发写 + 1200 次读：读到的一致、版本单调、副本收敛。
	con := runConcurrent(cfg, vers, confirmed)
	r.ReplicaDivergences = con.replicaDivergences
	r.ReadConsistencyMismatch = con.readMismatch
	r.ConcurrentReads = con.reads
	r.ReadsDuringWrites = con.duringWrites
	r.ConcurrentReadMismatch = con.concurrentMismatch
	r.MonotonicViolations = con.monotonicViolations
	r.BackwardAfterPut = con.backwardAfterPut

	// 4) 相同时钟边界：统计全部写对都落在相等时钟/相等节点号上，
	//    并重复多轮独立收敛。
	for i := range vers {
		for j := i + 1; j < len(vers); j++ {
			if vers[i].Clock == vers[j].Clock {
				r.EqualClockPairs++
				if vers[i].Node == vers[j].Node {
					r.EqualNodePairs++
				}
			}
		}
	}
	r.BoundaryRounds = cfg.BoundaryRounds
	r.BoundaryDivergences = boundaryDrill(cfg, vers, confirmed)

	// 5) 内存：容量上限场景 + 单键反复写。
	var heapDelta, hotDelta int64
	r.MemoryKeysStored, r.MemoryRejected, heapDelta = storeFootprint(cfg.MemoryKeys, cfg.MemoryExtra)
	r.MemHeapDeltaBytes = heapDelta
	r.HotKeyWrites = cfg.HotKeyWrites
	r.HotKeyEntries, hotDelta = hotKeyFootprint(cfg.HotKeyWrites)
	r.HotKeyHeapDelta = hotDelta

	// 6) 修复前对照：无锁/参数顺序模型必须确定性复现事故。
	base := RunBaselineIncident(vers, cfg.Reads)
	r.Baseline = &base

	if cfg.CheckMemory {
		r.MemRSSBytes, r.MemHWMBytes = readProcessRSS()
	}

	// ---- 汇总逐项验收 ----
	detectOK := r.Detection.TrueConflicts > 0 &&
		r.Detection.FalseNegative == 0 && r.Detection.FalsePositive == 0
	determinismOK := r.OrderDivergences == 0 && r.AntiSymmetryViolations == 0
	readOK := r.ReplicaDivergences == 0 && r.ReadConsistencyMismatch == 0 &&
		r.ConcurrentReadMismatch == 0
	concurrentOK := r.ConcurrentReadMismatch == 0 && r.MonotonicViolations == 0 &&
		r.BackwardAfterPut == 0 && r.ConcurrentReads > 0 &&
		r.ConcurrentReads == int64(cfg.Reads)
	boundaryOK := r.EqualNodePairs > 0 && r.EqualClockPairs == int64(cfg.Writes)*int64(cfg.Writes-1)/2 &&
		r.BoundaryDivergences == 0
	memOK := !cfg.CheckMemory || (r.MemHWMBytes > 0 && r.MemHWMBytes <= cfg.MemoryLimitBytes)
	storeOK := r.MemoryKeysStored == cfg.MemoryKeys && r.MemoryRejected == int64(cfg.MemoryExtra) &&
		r.MemHeapDeltaBytes <= cfg.MemoryLimitBytes
	hotOK := r.HotKeyEntries == 1 && r.HotKeyHeapDelta <= 1<<20
	baselineOK := base.Diverged && base.ReadMismatches == base.Reads

	r.Checks = []Check{
		{
			Name: "冲突判定 100%",
			OK:   detectOK,
			Detail: fmt.Sprintf("版本对=%d，真冲突=%d，命中=%d，漏判=%d，误判=%d",
				r.Detection.Pairs, r.Detection.TrueConflicts, r.Detection.Detected,
				r.Detection.FalseNegative, r.Detection.FalsePositive),
		},
		{
			Name: "胜出规则确定",
			OK:   determinismOK,
			Detail: fmt.Sprintf("比较了 %d 种到达顺序（正序/逆序/%d 种随机排列），结果分歧=%d；全部版本对 Resolve 反对称违约=%d；胜出值=%q",
				r.OrdersCompared, cfg.Orders, r.OrderDivergences, r.AntiSymmetryViolations, r.Winner),
		},
		{
			Name: "读到的一致",
			OK:   readOK,
			Detail: fmt.Sprintf("三个副本最终值分歧=%d；结算后 %d 次并发读与最后确认值不一致=%d（写入在途时读到未写过的值=%d 次）",
				r.ReplicaDivergences, cfg.Reads, r.ReadConsistencyMismatch, r.ConcurrentReadMismatch),
		},
		{
			Name: "并发写观测一致",
			OK:   concurrentOK,
			Detail: fmt.Sprintf("结算后并发读=%d（其中写入在途时完成 %d 次），非单调读=%d，Put 返回后读到旧版本=%d",
				r.ConcurrentReads, r.ReadsDuringWrites,
				r.MonotonicViolations, r.BackwardAfterPut),
		},
		{
			Name: "时钟相同边界不退化",
			OK:   boundaryOK,
			Detail: fmt.Sprintf("全部 %d 次写时钟相同（相等时钟对=%d），其中节点号也相同=%d 对；%d 轮独立收敛分歧=%d",
				cfg.Writes, r.EqualClockPairs, r.EqualNodePairs, cfg.BoundaryRounds, r.BoundaryDivergences),
		},
		{
			Name: "常驻内存 16MB 以内",
			OK:   memOK && storeOK && hotOK,
			Detail: fmt.Sprintf("有界存储 %d 键堆增量=%.2fMiB（拒绝超额键=%d）；单键 %d 次写后条目=%d、堆增量=%.2fMiB；VmHWM=%.2fMiB（上限 16MiB）",
				r.MemoryKeysStored, float64(r.MemHeapDeltaBytes)/1048576, r.MemoryRejected,
				r.HotKeyWrites, r.HotKeyEntries, float64(r.HotKeyHeapDelta)/1048576,
				float64(r.MemHWMBytes)/1048576),
		},
		{
			Name: "修复前模型可复现事故（验收有效性对照）",
			OK:   baselineOK,
			Detail: fmt.Sprintf("旧规则按参数顺序取胜：副本 A=%q，副本 B=%q，最后确认=%q，%d 次读中不一致=%d",
				base.ReplicaAValue, base.ReplicaBValue, base.ConfirmedValue,
				base.Reads, base.ReadMismatches),
		},
	}

	r.Pass = true
	for _, c := range r.Checks {
		if !c.OK {
			r.Pass = false
		}
	}
	return r
}

// incidentVersions 构造事故版本序列：两个地域（origin）交替写入，逻辑时钟
// 全部相同，且两个地域的本地节点号也相同（collide），值唯一。
func incidentVersions(cfg AcceptanceConfig) []Version {
	out := make([]Version, cfg.Writes)
	for i := 0; i < cfg.Writes; i++ {
		origin := "region-a"
		if i%2 == 1 {
			origin = "region-b"
		}
		out[i] = Version{
			Key:   "k",
			Value: fmt.Sprintf("%s-%05d", origin, i/2),
			Clock: cfg.Clock,
			Node:  cfg.Node,
		}
	}
	return out
}

// checkConflicts 用独立口径核对 Conflicted 的精确率与召回率。
func checkConflicts(vers []Version) PairStats {
	var st PairStats
	for i := 0; i < len(vers); i++ {
		for j := i + 1; j < len(vers); j++ {
			a, b := vers[i], vers[j]
			truth := a.Key == b.Key && a.Clock == b.Clock && a.Value != b.Value
			got := Conflicted(a, b)
			st.Pairs++
			if truth {
				st.TrueConflicts++
				if got {
					st.Detected++
				} else {
					st.FalseNegative++
				}
			}
			if got && !truth {
				st.FalsePositive++
			}
		}
	}
	// 显式误报探针：不同时钟、不同键、相同值都不应判冲突。
	probes := []struct{ a, b Version }{
		{Version{"k", "v", 7, 1}, Version{"k", "v", 8, 1}},
		{Version{"k1", "v", 7, 1}, Version{"k2", "v", 7, 1}},
		{Version{"k", "v", 7, 1}, Version{"k", "v", 7, 2}},
		{Version{"k", "v", 7, 1}, Version{"k", "x", 8, 1}},
	}
	for _, p := range probes {
		st.Pairs++
		if Conflicted(p.a, p.b) || Conflicted(p.b, p.a) {
			st.FalsePositive++
		}
	}
	return st
}

// checkDeterminism 用不同到达顺序验证归并结果唯一，并核对反对称性。
func checkDeterminism(cfg AcceptanceConfig, vers []Version) (winner Version, diverged, anti, orders int) {
	// 正序、逆序。
	forward := make([]int, len(vers))
	reverse := make([]int, len(vers))
	for i := range vers {
		forward[i] = i
		reverse[i] = len(vers) - 1 - i
	}
	want, _ := ResolveAll(vers)
	diverged = 0
	orders = 2
	if got := foldOrder(vers, forward); got != want {
		diverged++
	}
	if got := foldOrder(vers, reverse); got != want {
		diverged++
	}
	// 随机排列。
	for s := 0; s < cfg.Orders; s++ {
		perm := rand.New(rand.NewSource(int64(s) + 1)).Perm(len(vers))
		orders++
		if got := foldOrder(vers, perm); got != want {
			diverged++
		}
	}
	// 全部版本对：Resolve 与 Compare 必须反对称。
	for i := 0; i < len(vers); i++ {
		for j := i + 1; j < len(vers); j++ {
			a, b := vers[i], vers[j]
			if Resolve(a, b) != Resolve(b, a) {
				anti++
			}
			if Compare(a, b) != -Compare(b, a) {
				anti++
			}
		}
	}
	return want, diverged, anti, orders
}

func foldOrder(vers []Version, perm []int) Version {
	out := Version{}
	first := true
	for _, idx := range perm {
		if first {
			out = vers[idx]
			first = false
			continue
		}
		out = Resolve(out, vers[idx])
	}
	return out
}

type concurrentResult struct {
	replicaDivergences  int
	readMismatch        int64 // 结算后读到的值与最后确认值不一致的次数
	reads               int64 // 结算后读总次数
	duringWrites        int64 // 写入在途时完成的读取次数
	concurrentMismatch  int64 // 写入在途时读到未写过的值的次数
	monotonicViolations int64 // 同一读者前后两次读出现版本回退的次数
	backwardAfterPut    int64 // Put 返回后又读到更旧版本的次数
}

// runConcurrent 让两个副本以不同到达顺序并发写入，同时进行并发读。
// 检查：写入在途时读到的值总在已写集合内且逐次单调、Put 返回后不回退、
// 结算后三副本（含迟到的按第三顺序合并的副本）完全一致且等于确认值，
// 且结算后的全部读都与最后确认值相同。
func runConcurrent(cfg AcceptanceConfig, vers []Version, confirmed Version) concurrentResult {
	var res concurrentResult
	n := len(vers)

	known := make(map[string]bool, n)
	for _, v := range vers {
		known[v.Value] = true
	}

	storeA := NewStore()
	storeB := NewStore()
	permA := rand.New(rand.NewSource(100)).Perm(n)
	permB := rand.New(rand.NewSource(200)).Perm(n)

	var writesInFlight atomic.Int64
	var during, notKnown, nonMono, backward atomic.Int64

	start := make(chan struct{})
	var wg sync.WaitGroup

	writer := func(s *Store, perm []int) {
		defer wg.Done()
		<-start
		for _, idx := range perm {
			writesInFlight.Add(1)
			w, ok := s.Put(vers[idx])
			writesInFlight.Add(-1)
			if !ok {
				continue
			}
			// Put 已返回：此刻起再读到比 w 更旧的版本即为回退。
			if g, ok := s.Get("k"); !ok || Compare(g, w) < 0 {
				backward.Add(1)
			}
			runtime.Gosched()
		}
	}
	wg.Add(2)
	go writer(storeA, permA)
	go writer(storeB, permB)

	// 写入在途时的并发读者：每个读者维护上一次读到的版本，验证单调，
	// 并验证读到的值一定是某个真实写入的值。
	readers := 8
	per := cfg.Reads / readers
	if per == 0 {
		per = 1
	}
	for g := 0; g < readers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			store := storeA
			if g%2 == 1 {
				store = storeB
			}
			var prev Version
			hasPrev := false
			for i := 0; i < per; i++ {
				if writesInFlight.Load() > 0 {
					during.Add(1)
				}
				v, ok := store.Get("k")
				if !ok {
					// 该副本尚未收到任何写入：还没有值可读，不算读到错值。
					continue
				}
				if !known[v.Value] {
					notKnown.Add(1)
					continue
				}
				if hasPrev && Compare(v, prev) < 0 {
					nonMono.Add(1)
				}
				prev, hasPrev = v, true
				runtime.Gosched()
			}
		}(g)
	}

	close(start)
	wg.Wait()

	res.duringWrites = during.Load()
	res.concurrentMismatch = notKnown.Load()
	res.monotonicViolations = nonMono.Load()
	res.backwardAfterPut = backward.Load()

	// 迟到的第三个副本：以完全不同的到达顺序合并同样的版本集合。
	storeC := NewStore()
	for _, idx := range rand.New(rand.NewSource(300)).Perm(n) {
		storeC.Put(vers[idx])
	}
	stores := []*Store{storeA, storeB, storeC}
	for _, s := range stores {
		if v, ok := s.Get("k"); !ok || v != confirmed {
			res.replicaDivergences++
		}
	}

	// 结算后的并发读：全部在闸门后同时发起，逐一与最后确认值核对。
	var readWg sync.WaitGroup
	var mismatch atomic.Int64
	barrier := make(chan struct{})
	base := cfg.Reads / readers
	rem := cfg.Reads - base*readers
	for g := 0; g < readers; g++ {
		n := base
		if g < rem {
			n++
		}
		readWg.Add(1)
		go func(g, n int) {
			defer readWg.Done()
			store := stores[g%len(stores)]
			<-barrier
			for i := 0; i < n; i++ {
				v, ok := store.Get("k")
				if !ok || v != confirmed {
					mismatch.Add(1)
				}
			}
		}(g, n)
	}
	close(barrier)
	readWg.Wait()
	res.readMismatch = mismatch.Load()
	res.reads = int64(cfg.Reads)
	return res
}

// boundaryDrill 在相同时钟+相同节点号的边界上，用不同种子重复独立收敛。
func boundaryDrill(cfg AcceptanceConfig, vers []Version, confirmed Version) int {
	diverged := 0
	for round := 0; round < cfg.BoundaryRounds; round++ {
		s := NewStore()
		for _, idx := range rand.New(rand.NewSource(int64(round) + 1000)).Perm(len(vers)) {
			s.Put(vers[idx])
		}
		if v, ok := s.Get("k"); !ok || v != confirmed {
			diverged++
		}
	}
	return diverged
}

// storeFootprint 填充一个有界存储并度量堆增量。
func storeFootprint(keys, extra int) (stored int, rejected, heapDelta int64) {
	s := NewBoundedStore(keys)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < keys+extra; i++ {
		s.Put(Version{
			Key:   fmt.Sprintf("key-%08d", i),
			Value: fmt.Sprintf("value-%08d", i),
			Clock: i,
			Node:  i % 8,
		})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(s)
	heapDelta = int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if heapDelta < 0 {
		heapDelta = 0
	}
	return s.Len(), s.Rejected(), heapDelta
}

// hotKeyFootprint 对同一个键反复写入，验证内存与写入量无关。
func hotKeyFootprint(writes int) (entries int, heapDelta int64) {
	s := NewStore()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for i := 0; i < writes; i++ {
		s.Put(Version{Key: "k", Value: fmt.Sprintf("v-%06d", i%1000), Clock: i, Node: 1})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(s)
	heapDelta = int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if heapDelta < 0 {
		heapDelta = 0
	}
	return s.Len(), heapDelta
}
