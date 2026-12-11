package vclock

// 本文件是题目验收口径的可重复执行引擎：
//
//   - 用“显式 happens-before DAG（程序序 + 消息边）”作为独立于向量时钟数学的
//     因果 ground truth，逐条核对生产 Compare / MetadataStore 的判定；
//   - 原样复现“两节点各改一次、因写入时未折叠已观测历史而被误判并发”的
//     300 条元数据事故，并用一个朴素戳模型作为修复前对照；
//   - 覆盖纯时钟随机差分、单节点写入边界、并发写向量收敛、比较耗时与常驻内存。
//
// 它同时被 internal/vclock/acceptance_test.go 与 cmd/vclockcheck 复用，
// 因此验收测试与独立驱动看到的是同一套口径，不会各说各话。

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"runtime"
	"sort"
	"sync"
	"time"
)

// 验收阈值（与题目原文一致）。
const (
	AcceptanceIncidentKeys   = 300             // 事故中的 300 条元数据更新
	AcceptanceCompareLimitNS = 50_000          // 0.05 毫秒 = 50000 纳秒
	AcceptanceMemoryLimit    = int64(16 << 20) // 16 MiB
)

// Config 控制验收引擎的规模与开关。
type Config struct {
	Seed                   int64 `json:"seed"`
	IncidentKeys           int   `json:"incidentKeys"`
	RandomPairs            int   `json:"randomPairs"`
	SimEvents              int   `json:"simEvents"`
	SimNodes               int   `json:"simNodes"`
	SimKeys                int   `json:"simKeys"`
	LatencyCalls           int   `json:"latencyCalls"`
	ConcurrencyGoroutines  int   `json:"concurrencyGoroutines"`
	ConcurrencyWrites      int   `json:"concurrencyWrites"`
	ConcurrencyPairSamples int   `json:"concurrencyPairSamples"`
	MemoryLimitBytes       int64 `json:"memoryLimitBytes"`
	CheckMemory            bool  `json:"checkMemory"`
	CompareLimitNS         int64 `json:"compareLimitNs"`
}

// DefaultConfig 返回与题目验收口径对齐的默认规模。
func DefaultConfig() Config {
	return Config{
		Seed:                   20261212,
		IncidentKeys:           AcceptanceIncidentKeys,
		RandomPairs:            8000,
		SimEvents:              2400,
		SimNodes:               6,
		SimKeys:                24,
		LatencyCalls:           200000,
		ConcurrencyGoroutines:  16,
		ConcurrencyWrites:      64,
		ConcurrencyPairSamples: 4000,
		MemoryLimitBytes:       AcceptanceMemoryLimit,
		CheckMemory:            false, // go test 进程含测试框架基线；RSS 闸门由独立驱动开启
		CompareLimitNS:         AcceptanceCompareLimitNS,
	}
}

// Check 是单条验收口径的结果。
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

// IncidentResult 是 300 条事故回放的结果。
type IncidentResult struct {
	Keys                int    `json:"keys"`
	FixedConflicts      int    `json:"fixedConflicts"` // 修复后仲裁点判为并发（人工合并）的条数
	FixedOrdered        int    `json:"fixedOrdered"`   // 修复后正确判为因果后继的条数
	NaiveConflicts      int    `json:"naiveConflicts"` // 朴素戳模型（修复前故障模型）的误判条数
	FirstNode1Clock     Clock  `json:"firstNode1Clock"`
	FirstNode2Clock     Clock  `json:"firstNode2Clock"`
	FirstVerdict        string `json:"firstVerdict"`
	SequentialConflicts int    `json:"sequentialConflicts"` // 单 key 上 300 次链式更新的冲突数
}

// Report 是一次完整验收的结构化证据。
type Report struct {
	Pass        bool           `json:"pass"`
	GeneratedAt string         `json:"generatedAt"`
	UID         string         `json:"uid,omitempty"`
	Config      Config         `json:"config"`
	Checks      []Check        `json:"checks"`
	Incident    IncidentResult `json:"incident"`

	// 因果判定总账
	OracleChecks     int64   `json:"oracleChecks"`
	OracleMismatches int64   `json:"oracleMismatches"`
	CorrectRate      float64 `json:"correctRate"`

	// 比较耗时
	CompareNSOp  float64 `json:"compareNsOp"`
	CompareP50NS float64 `json:"compareP50Ns"`
	CompareP99NS float64 `json:"compareP99Ns"`

	// 常驻内存
	RSSBytes       int64 `json:"memRssBytes"`
	HWMBytes       int64 `json:"memHwmBytes"`
	HeapAllocBytes int64 `json:"memHeapAllocBytes"`
	MemoryChecked  bool  `json:"memoryChecked"`
}

// ToJSON 把报告序列化为缩进 JSON。
func (r Report) ToJSON() ([]byte, error) {
	return json.MarshalIndent(r, "", "  ")
}

// oracleRelation 是独立于 Compare 的参考实现：直接在并集键上做分量比较，
// 代码形态与生产 Compare/HappensBefore 不同，用作差分预言机。
// 输入约定为非空、正分量时钟（真实时间戳均满足）。
func oracleRelation(a, b Clock) Relation {
	le, ge := true, true
	for node := range a {
		if a[node] > b[node] {
			le = false
		}
		if a[node] < b[node] {
			ge = false
		}
	}
	for node := range b {
		if a[node] > b[node] {
			le = false
		}
		if a[node] < b[node] {
			ge = false
		}
	}
	switch {
	case le && ge:
		return RelationEqual
	case le:
		return RelationBefore
	case ge:
		return RelationAfter
	default:
		return RelationConcurrent
	}
}

// naiveStamper 是修复前故障写法的可执行对照模型：
// 每次写入只盖“本节点自己的序号”，从不折叠 Observe 到的对端历史。
// 在“两节点各写一次且真实有先后”的拓扑下，它必然产出 {1:1} 与 {2:1}
// 这种互不可支配的戳，从而把因果链误判成并发。
type naiveStamper struct {
	node int
	seq  map[string]int
}

func newNaiveStamper(node int) *naiveStamper {
	return &naiveStamper{node: node, seq: make(map[string]int)}
}

func (n *naiveStamper) Write(key, _ string) Version {
	n.seq[key]++
	return Version{Key: key, Node: n.node, Clock: Clock{n.node: n.seq[key]}}
}

// ReplayIncident 确定性回放题目事故：keys 个元数据 key，每个 key 上
// 节点 1 先改一次 -> 更新传播并被节点 2 观测 -> 节点 2 再改一次。
// 同时用修复后的 Node+MetadataStore 与朴素戳模型各跑一遍同一拓扑。
func ReplayIncident(keys int) IncidentResult {
	res := IncidentResult{Keys: keys}

	a := NewNode(1)
	b := NewNode(2)
	store := NewMetadataStore()
	naiveA := newNaiveStamper(1)
	naiveB := newNaiveStamper(2)

	for i := 0; i < keys; i++ {
		key := fmt.Sprintf("metadata/%04d", i)

		va := a.Write(key, fmt.Sprintf("node1-change-%04d", i))
		store.Ingest(va)

		// 关键的因果环节：节点 2 在第二次写入前已经收到并折叠了节点 1 的更新。
		b.Observe(va)
		vb := b.Write(key, fmt.Sprintf("node2-change-%04d", i))

		verdict := store.Ingest(vb)
		switch verdict {
		case VerdictConcurrent:
			res.FixedConflicts++
		case VerdictCausalNewer:
			res.FixedOrdered++
		}

		// 同一拓扑下的修复前模型对照。
		na := naiveA.Write(key, "naive-a")
		nb := naiveB.Write(key, "naive-b")
		if Compare(na.Clock, nb.Clock) == RelationConcurrent {
			res.NaiveConflicts++
		}

		if i == 0 {
			res.FirstNode1Clock = Clone(va.Clock)
			res.FirstNode2Clock = Clone(vb.Clock)
			res.FirstVerdict = verdict.String()
		}
	}

	// 变体：同一个热点元数据 key 上连续 300 次更新，两节点交替写入，
	// 每次写入前都收到上一版（严格因果链）。
	chain := NewNode(1)
	chainStore := NewMetadataStore()
	chainNode2 := NewNode(2)
	var last Clock
	for i := 0; i < AcceptanceIncidentKeys; i++ {
		writer := chain
		if i%2 == 1 {
			writer = chainNode2
		}
		v := writer.Write("metadata/hot-chain", fmt.Sprintf("chain-%03d", i))
		chainStore.Ingest(v)
		// 把本版传播给另一个节点，保证下一次交替写入携带完整历史。
		other := chainNode2
		if writer == chainNode2 {
			other = chain
		}
		other.Observe(v)
		if last != nil && Compare(last, v.Clock) != RelationBefore {
			res.SequentialConflicts++
		}
		if chainStore.Stats().Conflicts != 0 {
			res.SequentialConflicts++
		}
		last = v.Clock
	}

	return res
}

// dag 是单个元数据 key 上的显式 happens-before 图：
// 边只来自同 (节点,key) 的程序序，以及“写事件 -> 投递事件”的消息依赖。
type dag struct {
	adj [][]int // 事件下标 -> 后继事件下标
}

func newDAG() *dag { return &dag{} }

func (d *dag) add() int {
	d.adj = append(d.adj, nil)
	return len(d.adj) - 1
}

func (d *dag) edge(from, to int) {
	if from < 0 || to < 0 {
		return
	}
	d.adj[from] = append(d.adj[from], to)
}

// reaches 判断 from 是否经 DAG 路径到达 to（即显式 HB）。
func (d *dag) reaches(from, to int) bool {
	if from == to {
		return true
	}
	seen := make(map[int]bool, len(d.adj))
	stack := []int{from}
	for len(stack) > 0 {
		cur := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if cur == to {
			return true
		}
		if seen[cur] {
			continue
		}
		seen[cur] = true
		stack = append(stack, d.adj[cur]...)
	}
	return false
}

type writeRec struct {
	key   string
	event int
	ver   Version
}

// runDAGCorpus 跑一个带显式因果图的随机分布式回放，并用 DAG 可达性逐条核对
// 生产 MetadataStore 的判定。返回核对总数与不一致数。
func runDAGCorpus(cfg Config) (checks, mismatches int64, samples []string) {
	rng := rand.New(rand.NewSource(cfg.Seed ^ 0x51a7))
	nodes := make([]*Node, cfg.SimNodes)
	for i := range nodes {
		nodes[i] = NewNode(i + 1)
	}
	store := NewMetadataStore()
	graphs := make(map[string]*dag)
	lastEvent := make(map[string]int) // "nodeID|key" -> 该 (节点,key) 上最后一个 DAG 事件
	var produced []writeRec
	addSample := func(format string, args ...any) {
		if len(samples) < 8 {
			samples = append(samples, fmt.Sprintf(format, args...))
		}
	}
	graphFor := func(key string) *dag {
		g := graphs[key]
		if g == nil {
			g = newDAG()
			graphs[key] = g
		}
		return g
	}
	chainKey := func(node int, key string) string { return fmt.Sprintf("%d|%s", node, key) }

	for step := 0; step < cfg.SimEvents; step++ {
		key := fmt.Sprintf("meta/sim-%03d", rng.Intn(cfg.SimKeys))
		canDeliver := len(produced) > 0
		actionWrite := !canDeliver || rng.Intn(100) < 62

		if actionWrite {
			nodeID := rng.Intn(cfg.SimNodes) + 1
			g := graphFor(key)
			ev := g.add()
			ck := chainKey(nodeID, key)
			if prev, ok := lastEvent[ck]; ok {
				g.edge(prev, ev)
			}
			lastEvent[ck] = ev

			v := nodes[nodeID-1].Write(key, fmt.Sprintf("sim-write-%d", step))
			v.EventID = ev

			cur, hasCur := store.Current(key)
			verdict := store.Ingest(v)

			if hasCur {
				checks++
				want := RelationConcurrent
				switch {
				case g.reaches(cur.EventID, ev):
					want = RelationBefore
				case g.reaches(ev, cur.EventID):
					want = RelationAfter
				}
				got := Compare(cur.Clock, v.Clock)
				if got != want {
					mismatches++
					addSample("DAG 判定不一致 key=%s curEv=%d newEv=%d want=%s got=%s curClock=%v newClock=%v",
						key, cur.EventID, ev, want, got, cur.Clock, v.Clock)
				}
				wantVerdict := VerdictConcurrent
				switch want {
				case RelationBefore:
					wantVerdict = VerdictCausalNewer
				case RelationAfter:
					wantVerdict = VerdictStale
				}
				if verdict != wantVerdict {
					mismatches++
					addSample("Store 策略不一致 key=%s wantVerdict=%s got=%s", key, wantVerdict, verdict)
				}
			}
			produced = append(produced, writeRec{key: key, event: ev, ver: v})
			continue
		}

		// 投递一条已产生的版本到某个副本，制造消息依赖边。
		p := produced[rng.Intn(len(produced))]
		recvID := rng.Intn(cfg.SimNodes) + 1
		g := graphFor(p.key)
		dEv := g.add()
		g.edge(p.event, dEv) // 写事件 -> 投递事件
		ck := chainKey(recvID, p.key)
		if prev, ok := lastEvent[ck]; ok {
			g.edge(prev, dEv) // 接收节点程序序
		}
		lastEvent[ck] = dEv
		nodes[recvID-1].Observe(p.ver)
	}
	return checks, mismatches, samples
}

// runClockDifferential 在大规模随机/构造时钟对上差分 Compare 与独立预言机。
func runClockDifferential(cfg Config) (checks, mismatches int64) {
	rng := rand.New(rand.NewSource(cfg.Seed ^ 0xc10c))
	for i := 0; i < cfg.RandomPairs; i++ {
		var a, b Clock
		switch i % 3 {
		case 0: // 构造因果对：b 严格支配 a
			base := randomPositiveClock(rng, 1+rng.Intn(6))
			a = Clone(base)
			b = Clone(base)
			node := 1 + rng.Intn(8)
			b[node] = maxInt(b[node], a[node]) + 1 + rng.Intn(3) // 至少严格大 1
		case 1: // 构造并发对：共同祖先之后在不同分量上各进一步
			base := randomPositiveClock(rng, 1+rng.Intn(5))
			a = Clone(base)
			b = Clone(base)
			x := 1 + rng.Intn(8)
			y := 1 + rng.Intn(7)
			if y >= x {
				y++ // 保证 x != y
			}
			a[x]++
			b[y]++
		default: // 全随机正分量时钟
			a = randomPositiveClock(rng, 1+rng.Intn(8))
			b = randomPositiveClock(rng, 1+rng.Intn(8))
		}
		checks++
		if Compare(a, b) != oracleRelation(a, b) {
			mismatches++
		}
	}
	return checks, mismatches
}

func randomPositiveClock(rng *rand.Rand, nodes int) Clock {
	c := Clock{}
	// 从 1..(nodes+2) 中抽取 nodes 个不同节点，保证非空且分量为正。
	pool := rng.Perm(nodes + 2)
	for i := 0; i < nodes; i++ {
		c[pool[i]+1] = 1 + rng.Intn(6)
	}
	return c
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// runBoundary 验证“只有一个节点写入”的边界不退化：300 次链式更新 + 300 个单写 key。
func runBoundary(incidentKeys int) (ordered, conflicts int, ok bool, detail string) {
	const updates = AcceptanceIncidentKeys
	n := NewNode(1)
	passive := NewNode(2) // 只观测、从不写入
	store := NewMetadataStore()
	var prev Clock
	bad := 0
	for i := 0; i < updates; i++ {
		v := n.Write("metadata/single-writer", fmt.Sprintf("solo-%03d", i))
		passive.Observe(v)
		if prev != nil && Compare(prev, v.Clock) != RelationBefore {
			bad++
		}
		if store.Ingest(v) == VerdictConcurrent {
			conflicts++
		}
		prev = v.Clock
	}
	if got := passive.View("metadata/single-writer"); !clocksEqual(got, Clock{1: updates}) {
		bad++
	}
	for k := 0; k < incidentKeys; k++ {
		v := n.Write(fmt.Sprintf("metadata/solo-key/%04d", k), "one-writer")
		if store.Ingest(v) == VerdictConcurrent {
			conflicts++
		}
	}
	ordered = updates - 1
	ok = bad == 0 && conflicts == 0
	detail = fmt.Sprintf("单节点链式 %d 次更新相邻因果全部 Before（%d 对），被动副本视图收敛为 {1:%d}；另 %d 个仅节点1写入的 key 冲突=0",
		updates, ordered, updates, incidentKeys)
	return ordered, conflicts, ok, detail
}

// runConcurrency 验证并发写场景下观测到的版本向量一致：
// 每个写入 goroutine 固定一个节点，对同一 hot key 各写 W 次且互不投递，
// 因此跨节点版本天然并发；多个观察者并发读仲裁点。结束后校验
// 无论按何种顺序合并，所有戳的并集最大值都收敛到同一向量，且仲裁计数确定。
func runConcurrency(cfg Config) (bool, string) {
	store := NewMetadataStore()
	hot := "metadata/concurrent-hot"
	G, W := cfg.ConcurrencyGoroutines, cfg.ConcurrencyWrites

	start := make(chan struct{})
	var writers sync.WaitGroup
	var mu sync.Mutex
	produced := make([]Version, 0, G*W)

	stopObservers := make(chan struct{})
	var observers sync.WaitGroup
	for o := 0; o < 4; o++ {
		observers.Add(1)
		go func() {
			defer observers.Done()
			for {
				select {
				case <-stopObservers:
					return
				default:
				}
				_ = store.Stats()
				if c, ok := store.ClockOf(hot); ok {
					_ = Clone(c)
				}
				if cur, ok := store.Current(hot); ok {
					_ = Compare(cur.Clock, Clock{1: 1})
				}
				runtime.Gosched()
			}
		}()
	}

	for g := 0; g < G; g++ {
		writers.Add(1)
		go func(id int) {
			defer writers.Done()
			n := NewNode(id + 1)
			<-start
			for w := 0; w < W; w++ {
				v := n.Write(hot, fmt.Sprintf("g%d-w%d", id+1, w))
				store.Ingest(v)
				mu.Lock()
				produced = append(produced, v)
				mu.Unlock()
			}
		}(g)
	}
	close(start)
	writers.Wait()
	close(stopObservers)
	observers.Wait()

	if len(produced) != G*W {
		return false, fmt.Sprintf("产出版本数=%d，期望 %d", len(produced), G*W)
	}

	// 1) 每个戳都良构：只含本节点分量且序号在 1..W。
	for _, v := range produced {
		if len(v.Clock) != 1 || v.Clock[v.Node] < 1 || v.Clock[v.Node] > W {
			return false, fmt.Sprintf("并发戳不良构：node=%d clock=%v", v.Node, v.Clock)
		}
	}

	// 2) 顺序无关的合并收敛：200 次随机折叠顺序结果必须完全相同。
	expected := Clock{}
	for g := 1; g <= G; g++ {
		expected[g] = W
	}
	rng := rand.New(rand.NewSource(cfg.Seed ^ 0x7ab))
	for trial := 0; trial < 200; trial++ {
		order := rng.Perm(len(produced))
		merged := Clock{}
		for _, idx := range order {
			merged = Merge(merged, produced[idx].Clock)
		}
		if !clocksEqual(merged, expected) {
			return false, fmt.Sprintf("第 %d 次乱序合并不一致：%v，期望 %v", trial, merged, expected)
		}
	}

	// 3) 同节点相邻写为 Before；抽样的跨节点对全部 Concurrent。
	sameChainOK := true
	byNode := make(map[int][]Version)
	for _, v := range produced {
		byNode[v.Node] = append(byNode[v.Node], v)
	}
	for id, vs := range byNode {
		for i := 1; i < len(vs); i++ {
			if Compare(vs[i-1].Clock, vs[i].Clock) != RelationBefore {
				sameChainOK = false
			}
		}
		_ = id
	}
	sample := cfg.ConcurrencyPairSamples
	concurrentOK := true
	checked := 0
	for checked < sample {
		i := rng.Intn(len(produced))
		j := rng.Intn(len(produced))
		if produced[i].Node == produced[j].Node || i == j {
			continue
		}
		checked++
		if Compare(produced[i].Clock, produced[j].Clock) != RelationConcurrent {
			concurrentOK = false
			break
		}
	}

	// 4) 仲裁计数在该拓扑下是确定的：第一个 Ingest 的节点形成当前链，
	//    其 W 个版本全部 Accepted；其余 (G-1)*W 个跨节点版本全部判并发。
	st := store.Stats()
	statsOK := st.Accepted == int64(W) && st.Conflicts == int64((G-1)*W) &&
		st.Stale == 0 && st.Duplicate == 0 && st.Ingested == int64(G*W)

	ok := sameChainOK && concurrentOK && statsOK
	detail := fmt.Sprintf("%d 节点各写 %d 次（共 %d 版本），4 观察者并发读无异常；200 次乱序合并收敛为 %v；同节点链 Before=%v，%d 个跨节点抽样全 Concurrent=%v；仲裁 Accepted=%d Conflicts=%d（期望 %d）",
		G, W, G*W, expected, sameChainOK, sample, concurrentOK, st.Accepted, st.Conflicts, (G-1)*W)
	return ok, detail
}

// latencyPair 是一条代表性比较 workload。
type latencyPair struct {
	a, b Clock
}

func buildLatencyPairs() []latencyPair {
	chain300a := Clock{1: 299}
	chain300b := Clock{1: 300, 2: 150}
	denseA := Clock{1: 12, 2: 8, 3: 20, 4: 3, 5: 9, 6: 14, 7: 2, 8: 30}
	denseB := Clock{1: 12, 2: 9, 3: 21, 4: 3, 5: 10, 6: 14, 7: 4, 8: 31}
	random16a := Clock{}
	random16b := Clock{}
	for i := 1; i <= 16; i++ {
		random16a[i] = (i*7)%13 + 1
		random16b[i] = (i*5)%11 + 1
	}
	return []latencyPair{
		{Clock{1: 1}, Clock{1: 1, 2: 1}},             // 事故首对：因果
		{Clock{1: 1}, Clock{2: 1}},                   // 朴素模型误判对：并发
		{Clock{1: 1, 2: 1}, Clock{1: 1, 2: 1}},       // 相等
		{Clock{1: 5, 2: 5}, Clock{1: 6, 2: 4, 3: 1}}, // 真并发
		{chain300a, chain300b},                       // 长链
		{denseA, denseB},                             // 8 节点
		{random16a, random16b},                       // 16 节点随机
		{Clock{1: 100}, Clock{1: 101}},               // 单节点边界
	}
}

// measureLatency 批量测量 Compare 的平均每比较耗时，并采样给出 p50/p99。
func measureLatency(calls int) (nsOp, p50, p99 float64) {
	pairs := buildLatencyPairs()
	n := int64(len(pairs))
	for i := 0; i < 20000; i++ { // 预热，覆盖内联/缓存
		p := pairs[i%len(pairs)]
		_ = Compare(p.a, p.b)
	}
	var sink uint64
	start := time.Now()
	for i := int64(0); i < int64(calls); i++ {
		p := pairs[i%n]
		sink += uint64(Compare(p.a, p.b))
	}
	elapsed := time.Since(start)
	nsOp = float64(elapsed.Nanoseconds()) / float64(calls)
	runtime.KeepAlive(sink)

	const samples = 20000
	durs := make([]float64, samples)
	for i := 0; i < samples; i++ {
		p := pairs[i%len(pairs)]
		t0 := time.Now()
		_ = Compare(p.a, p.b)
		durs[i] = float64(time.Since(t0).Nanoseconds())
	}
	sort.Float64s(durs)
	p50 = durs[samples/2]
	p99 = durs[samples*99/100]
	return
}

// RunAcceptance 执行全部验收口径并返回结构化报告；任一检查失败则 Pass=false。
func RunAcceptance(cfg Config) Report {
	r := Report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		Config:      cfg,
		Checks:      []Check{},
	}
	addCheck := func(name string, ok bool, detail string) {
		r.Checks = append(r.Checks, Check{Name: name, OK: ok, Detail: detail})
		if !ok {
			r.Pass = false
		}
	}
	r.Pass = true

	// [1] 300 条事故回放：修复后 0 误判，朴素对照恰好 300 误判。
	inc := ReplayIncident(cfg.IncidentKeys)
	r.Incident = inc
	incOK := inc.Keys == AcceptanceIncidentKeys &&
		inc.FixedConflicts == 0 && inc.FixedOrdered == inc.Keys &&
		inc.NaiveConflicts == inc.Keys && inc.SequentialConflicts == 0 &&
		clocksEqual(inc.FirstNode1Clock, Clock{1: 1}) &&
		clocksEqual(inc.FirstNode2Clock, Clock{1: 1, 2: 1}) &&
		inc.FirstVerdict == VerdictCausalNewer.String()
	addCheck("300 条元数据事故：因果判定零误判", incOK,
		fmt.Sprintf("回放 key=%d；修复后判因果后继=%d、误判并发(人工合并)=%d；朴素戳对照误判=%d（复现故障）；首对时钟 %v -> %v 判定 %s；单 key 300 链冲突=%d",
			inc.Keys, inc.FixedOrdered, inc.FixedConflicts, inc.NaiveConflicts,
			inc.FirstNode1Clock, inc.FirstNode2Clock, inc.FirstVerdict, inc.SequentialConflicts))
	r.OracleChecks += int64(inc.Keys)
	if inc.FixedConflicts != 0 {
		r.OracleMismatches += int64(inc.FixedConflicts)
	}

	// [2] 单节点写入边界。
	_, boundaryConflicts, boundaryOK, boundaryDetail := runBoundary(cfg.IncidentKeys)
	addCheck("只有一个节点写入的边界不退化", boundaryOK && boundaryConflicts == 0, boundaryDetail)

	// [3] 纯时钟差分预言机。
	pairChecks, pairMM := runClockDifferential(cfg)
	r.OracleChecks += pairChecks
	r.OracleMismatches += pairMM
	addCheck("因果顺序判定 100% 正确（随机/构造时钟差分）", pairMM == 0,
		fmt.Sprintf("独立预言机比对 %d 组（因果链/并发分支/全随机，覆盖 equal/before/after/concurrent），不一致=%d", pairChecks, pairMM))

	// [4] 显式 DAG 端到端回放。
	dagChecks, dagMM, samples := runDAGCorpus(cfg)
	r.OracleChecks += dagChecks
	r.OracleMismatches += dagMM
	detail := fmt.Sprintf("随机分布式回放 %d 事件/%d 节点/%d key，DAG 可达性核对生产判定 %d 组，不一致=%d",
		cfg.SimEvents, cfg.SimNodes, cfg.SimKeys, dagChecks, dagMM)
	if len(samples) > 0 {
		detail += "；样例：" + samples[0]
	}
	addCheck("端到端因果回放与显式 DAG 完全一致", dagMM == 0 && dagChecks > 0, detail)

	// [5] 并发写观测向量一致。
	concOK, concDetail := runConcurrency(cfg)
	r.MemoryChecked = cfg.CheckMemory
	addCheck("并发写元数据观测到的版本向量一致", concOK, concDetail)

	// [6] 比较耗时闸门（均值口径，阈值 0.05ms）。
	nsOp, p50, p99 := measureLatency(cfg.LatencyCalls)
	r.CompareNSOp, r.CompareP50NS, r.CompareP99NS = nsOp, p50, p99
	latOK := nsOp > 0 && nsOp <= float64(cfg.CompareLimitNS)
	addCheck("比较耗时 0.05 毫秒以内", latOK,
		fmt.Sprintf("Compare 平均 %.1f ns/次（%.4f ms），采样 p50=%.0f ns p99=%.0f ns；上限 %d ns（0.05ms），余量 %.0f 倍",
			nsOp, nsOp/1e6, p50, p99, cfg.CompareLimitNS, float64(cfg.CompareLimitNS)/maxFloat(nsOp, 1)))

	// [7] 常驻内存闸门（独立驱动按 VmHWM；测试进程内只报告不设限）。
	runtime.GC()
	r.RSSBytes, r.HWMBytes = ReadProcessRSS()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	r.HeapAllocBytes = int64(ms.HeapAlloc)
	memOK := !cfg.CheckMemory || (r.HWMBytes > 0 && r.HWMBytes <= cfg.MemoryLimitBytes)
	memDetail := fmt.Sprintf("VmRSS=%.2f MiB，VmHWM 峰值=%.2f MiB，HeapAlloc=%.2f MiB；上限 %.0f MiB；口径=%s",
		float64(r.RSSBytes)/1048576, float64(r.HWMBytes)/1048576, float64(r.HeapAllocBytes)/1048576,
		float64(cfg.MemoryLimitBytes)/1048576, map[bool]string{true: "独立驱动 /proc VmHWM 硬闸门", false: "go test 进程仅报告（RSS 闸门由 cmd/vclockcheck 开启）"}[cfg.CheckMemory])
	addCheck("常驻内存 16MB 以内", memOK, memDetail)

	if r.OracleChecks > 0 {
		r.CorrectRate = float64(r.OracleChecks-r.OracleMismatches) / float64(r.OracleChecks) * 100
	}
	r.Pass = true
	for _, c := range r.Checks {
		if !c.OK {
			r.Pass = false
		}
	}
	return r
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}
