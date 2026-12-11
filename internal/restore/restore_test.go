package restore

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	incidentKeys = 300 // 事故口径：恢复后读不到的键数
	pickLimit    = time.Second
	memLimit     = 32 << 20
)

func key(i int) string { return fmt.Sprintf("k%04d", i) }
func val(i, v int) []byte {
	return []byte(fmt.Sprintf("v%02d-%s", v, key(i)))
}

// buildPoint 造一个带清单与数据的完整恢复点：前 n 个键，值版本为 v。
func buildPoint(seq int, at time.Time, n, v int) (Point, map[string][]byte) {
	data := make(map[string][]byte, n)
	src := make(map[string][]byte, n)
	for i := 0; i < n; i++ {
		b := val(i, v)
		data[key(i)] = b
		src[key(i)] = b
	}
	return Seal(seq, at, data), src
}

// incomplete 模拟事故现场：封存标记还在（Intact=true），但其中 n 个键的内容
// 已经读不出来（清单登记了、实际数据索引缺失）。
func incomplete(p Point, n int) Point {
	for i := 0; i < n; i++ {
		delete(p.Data, key(i))
	}
	return p
}

// 事故复现：最新点“看起来完整”（Intact 仍为 true）但缺 300 个键，
// 选点必须跳过它，选中更老但完整的那一份；恢复后读不到的键数为 0。
func TestPickSkipsIncompleteLatest(t *testing.T) {
	now := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	oldPoint, src := buildPoint(40, now.Add(-6*time.Hour), incidentKeys, 1)
	latest := incomplete(buildPointAt(100, now.Add(-15*time.Minute), incidentKeys, 2), incidentKeys)

	if MissingKeys(latest) == nil {
		t.Fatal("构造错误：最新点应当缺键")
	}
	if n := Unreadable(latest); n != incidentKeys {
		t.Fatalf("构造错误：最新点应恰好 %d 个键读不到，实际 %d", incidentKeys, n)
	}
	ps := []Point{oldPoint, latest}

	if i := Pick(ps); i != 0 || ps[i].Seq != 40 {
		t.Fatalf("应跳过缺键的最新点，选中老而完整的点：i=%d", i)
	}
	res, err := Recover(ps)
	if err != nil {
		t.Fatalf("恢复失败：%v", err)
	}
	if res.Seq != 40 {
		t.Fatalf("应恢复到 Seq 40，实际 %d", res.Seq)
	}
	if res.Unreadable != 0 {
		t.Fatalf("读不到的键应为 0，实际 %d", res.Unreadable)
	}
	if len(res.State) != incidentKeys {
		t.Fatalf("恢复出的键数应为 %d，实际 %d", incidentKeys, len(res.State))
	}
	for k, want := range src {
		got, ok := res.State[k]
		if !ok || !bytes.Equal(got, want) {
			t.Fatalf("键 %s 恢复值不一致：%q ok=%v", k, got, ok)
		}
	}
	if res.Skipped != 1 {
		t.Fatalf("应记录跳过 1 个不可用点，实际 %d", res.Skipped)
	}

	// 目录路径与包级函数结论一致。
	c := NewCatalog(ps...)
	sel, err := c.Select()
	if err != nil || sel.Seq != 40 || sel.Skipped != 1 {
		t.Fatalf("目录选点应一致地跳过缺键点：%+v err=%v", sel, err)
	}
}

// 最近的点键都在，但有一条内容被改坏（校验和不符）：同样不能拿来恢复，
// 必须回退到更老的一点，保证读不到的键为 0。
func TestRecoverFallsBackOnCorruptContent(t *testing.T) {
	now := time.Now()
	good, src := buildPoint(1, now.Add(-time.Hour), 10, 1)
	corrupt := buildPointAt(2, now, 10, 2)
	corrupt.Data[key(3)] = []byte("tampered")

	if n, err := Verify(corrupt); err == nil || n != 1 {
		t.Fatalf("校验应发现 1 个不可读键：n=%d err=%v", n, err)
	}
	// 内容损坏的点既不是“索引可用”，也不是“可恢复”，选点必须跳过它。
	if Usable(corrupt) {
		t.Fatal("内容损坏的点不应被判为可用")
	}
	if i := Pick([]Point{good, corrupt}); i != 0 {
		t.Fatalf("选点应跳过内容损坏的最新点：%d", i)
	}
	res, err := Recover([]Point{good, corrupt})
	if err != nil {
		t.Fatalf("应回退到完整点：%v", err)
	}
	if res.Seq != 1 || res.Unreadable != 0 {
		t.Fatalf("应回退到 Seq 1 且无不可读键：%+v", res)
	}
	for k, want := range src {
		if !bytes.Equal(res.State[k], want) {
			t.Fatalf("键 %s 值不一致", k)
		}
	}
}

// 边界：只剩唯一一份且它不可用（缺 300 个键）。不得退化——不返回部分数据，
// 明确拒绝；Stream 一个字节都不写。
func TestOnlyUnusablePointBoundary(t *testing.T) {
	now := time.Now()
	only := incomplete(buildPointAt(9, now, incidentKeys, 3), incidentKeys)
	ps := []Point{only}

	if i := Pick(ps); i != -1 {
		t.Fatalf("唯一一份不可用应返回 -1：%d", i)
	}
	if _, _, ok := Latest(ps); ok {
		t.Fatal("唯一一份不可用不应找到可用点")
	}
	if _, err := Select(ps); !errors.Is(err, ErrNoUsablePoint) {
		t.Fatalf("应明确拒绝：%v", err)
	}

	wrote := 0
	_, err := Stream(ps, SinkFunc(func(string, []byte) error { wrote++; return nil }))
	if !errors.Is(err, ErrNoUsablePoint) {
		t.Fatalf("流式恢复应明确拒绝：%v", err)
	}
	if wrote != 0 {
		t.Fatalf("拒绝时不得写出任何记录：%d", wrote)
	}
	res, err := Recover(ps)
	if !errors.Is(err, ErrNoUsablePoint) {
		t.Fatalf("恢复应明确拒绝：%v", err)
	}
	if res.State != nil || res.Keys != 0 || res.Unreadable != 0 {
		t.Fatalf("拒绝时不得返回部分状态：%+v", res)
	}

	// 目录路径同样拒绝，不会因为只剩一份就放行。
	c := NewCatalog(ps...)
	if _, err := c.Select(); !errors.Is(err, ErrNoUsablePoint) {
		t.Fatalf("目录选点应明确拒绝：%v", err)
	}
	if _, ok := c.Pick(); ok {
		t.Fatal("目录不应选出不可用点")
	}
	if _, err := c.Recover(); !errors.Is(err, ErrNoUsablePoint) {
		t.Fatalf("目录恢复应明确拒绝：%v", err)
	}
	if got := c.Stats().Rejected; got != 3 {
		t.Fatalf("应记录 3 次拒绝：%d", got)
	}
}

// 边界另一侧：只有一份、且它可用时正常恢复，行为不退化。
func TestOnlyUsablePointBoundary(t *testing.T) {
	p, src := buildPoint(7, time.Now(), incidentKeys, 4)
	ps := []Point{p}
	if i := Pick(ps); i != 0 {
		t.Fatalf("唯一可用点应选中：%d", i)
	}
	res, err := Recover(ps)
	if err != nil {
		t.Fatal(err)
	}
	if res.Unreadable != 0 || len(res.State) != incidentKeys {
		t.Fatalf("恢复不完整：%+v", res)
	}
	for k, want := range src {
		if !bytes.Equal(res.State[k], want) {
			t.Fatalf("键 %s 值不一致", k)
		}
	}
}

// 挑选耗时：400 个点、每点 300 条清单，单次选点必须远低于 1 秒。
func TestPickLatency(t *testing.T) {
	now := time.Now()
	ps := make([]Point, 0, 400)
	for i := 0; i < 400; i++ {
		p, _ := buildPoint(i, now.Add(time.Duration(i)*time.Minute), incidentKeys, i%10)
		if i%7 == 0 { // 每 7 个点掺一个缺键的，逼选点跳过再找
			p = incomplete(p, 1)
		}
		ps = append(ps, p)
	}
	c := NewCatalog(ps...)

	var worst time.Duration
	const rounds = 500
	start := time.Now()
	for i := 0; i < rounds; i++ {
		s := time.Now()
		if _, err := c.Select(); err != nil {
			t.Fatalf("选点失败：%v", err)
		}
		if d := time.Since(s); d > worst {
			worst = d
		}
	}
	total := time.Since(start)
	if worst >= pickLimit {
		t.Fatalf("单次选点最坏耗时 %v，超过 %v", worst, pickLimit)
	}
	if avg := total / rounds; avg >= pickLimit {
		t.Fatalf("平均选点耗时 %v，超过 %v", avg, pickLimit)
	}
	t.Logf("400 点选点：avg=%v max=%v", total/rounds, worst)

	// 包级 Pick 同样要守住预算（乱序输入还会触发排序）。
	shuffled := append(make([]Point, 0, len(ps)), ps...)
	for i, j := 0, len(shuffled)-1; i < j; i, j = i+1, j-1 {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	}
	for r := 0; r < 100; r++ {
		s := time.Now()
		if Pick(shuffled) < 0 {
			t.Fatal("应有可用点")
		}
		if d := time.Since(s); d >= pickLimit {
			t.Fatalf("包级 Pick 耗时 %v，超过 %v", d, pickLimit)
		}
	}
}

// 常驻内存：选点与目录发布不复制数据、不缓存历史版本。
// 目录持有 60 个点 × 300 个键，反复选点的堆增长必须远低于 32MB。
func TestPickMemoryBounded(t *testing.T) {
	now := time.Now()
	ps := make([]Point, 0, 60)
	for i := 0; i < 60; i++ {
		p, _ := buildPoint(i, now.Add(time.Duration(i)*time.Minute), incidentKeys, i%10)
		ps = append(ps, p)
	}
	c := NewCatalog(ps...)
	if _, err := c.Select(); err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := 0; i < 20000; i++ {
		if _, err := c.Select(); err != nil {
			t.Fatalf("第 %d 次选点失败：%v", i, err)
		}
		if _, ok := c.Pick(); !ok {
			t.Fatal("应有可用点")
		}
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	if after.HeapAlloc > memLimit {
		t.Fatalf("选点循环后堆占用 %d 字节，超过 32MB", after.HeapAlloc)
	}
	if after.HeapAlloc > before.HeapAlloc && after.HeapAlloc-before.HeapAlloc > memLimit {
		t.Fatalf("选点循环堆增长 %d 字节，超过 32MB", after.HeapAlloc-before.HeapAlloc)
	}
	t.Logf("堆占用 before=%d after=%d 目录点数=%d", before.HeapAlloc, after.HeapAlloc, c.Len())
}

// 并发恢复：同一快照上所有恢复观测到的选点结果一致（序号、摘要、键数相同），
// 并发选点同样一致，且计数与观测吻合。
func TestConcurrentRecoverConsistent(t *testing.T) {
	now := time.Now()
	good, _ := buildPoint(10, now.Add(-2*time.Hour), incidentKeys, 1)
	badNew := incomplete(buildPointAt(11, now.Add(-time.Minute), incidentKeys, 2), 50)
	c := NewCatalog(badNew, good)

	type out struct {
		seq    int
		digest uint64
		keys   int
	}
	const n = 16
	results := make([]out, n)
	errs := make([]error, n)
	selections := make([]int, n)

	barrier := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-barrier
			res, err := c.Recover()
			if err != nil {
				errs[i] = err
				return
			}
			results[i] = out{res.Seq, res.Digest, res.Keys}
			sel, err := c.Select()
			if err != nil {
				errs[i] = err
				return
			}
			selections[i] = sel.Seq
		}(i)
	}
	close(barrier)
	wg.Wait()

	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("并发恢复 %d 失败：%v", i, errs[i])
		}
		if results[i] != results[0] {
			t.Fatalf("并发恢复选点不一致：%d=%+v, 0=%+v", i, results[i], results[0])
		}
		if selections[i] != 10 {
			t.Fatalf("并发选点不一致：第 %d 个选中 Seq %d，应为 10", i, selections[i])
		}
		if results[i].keys != incidentKeys {
			t.Fatalf("并发恢复键数不一致：%d", results[i].keys)
		}
	}
	if got := c.Stats(); got.Recoveries != n || got.Keys != n*incidentKeys {
		t.Fatalf("计数不一致：%+v", got)
	}
}

// 并发发布：写者不断 Add 新点，读者每次恢复都必须落在某一个完整快照上，
// 不会读到半份更新；恢复出的键数与摘要必须与某个真实点严格对应。
func TestConcurrentAddSnapshotIsolation(t *testing.T) {
	now := time.Now()
	base, _ := buildPoint(1, now, incidentKeys, 1)
	c := NewCatalog(base)

	const writers, readers, rounds = 2, 8, 30
	valid := map[uint64]bool{}
	for i := 0; i < writers*rounds; i++ {
		p, _ := buildPoint(0, time.Time{}, incidentKeys, i%10)
		valid[digestOf(p)] = true
	}

	stop := make(chan struct{})
	errs := make(chan error, readers)
	var writersWG, readersWG sync.WaitGroup
	var seq atomic.Int64
	seq.Store(2)
	for w := 0; w < writers; w++ {
		writersWG.Add(1)
		go func() {
			defer writersWG.Done()
			for i := 0; i < rounds; i++ {
				s := int(seq.Add(1))
				p, _ := buildPoint(s, now.Add(time.Duration(s)*time.Minute), incidentKeys, s%10)
				c.Add(p)
			}
		}()
	}
	for r := 0; r < readers; r++ {
		readersWG.Add(1)
		go func() {
			defer readersWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				res, err := c.Recover()
				if err != nil {
					errs <- err
					return
				}
				if res.Keys != incidentKeys {
					errs <- fmt.Errorf("恢复出 %d 个键，应为 %d", res.Keys, incidentKeys)
					return
				}
				if !valid[res.Digest] {
					errs <- fmt.Errorf("摘要 %d 不对应任何已发布的点（半份快照）", res.Digest)
					return
				}
			}
		}()
	}
	writersWG.Wait()
	close(stop)
	readersWG.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func digestOf(p Point) uint64 {
	var h []byte
	for _, ref := range p.Manifest {
		h = append(h, []byte(ref.Key)...)
		h = append(h, p.Data[ref.Key]...)
	}
	return Checksum(h)
}

// 目录按 Seq 去重：同序号后加入者为准，版本号严格递增，选点始终看最新快照。
func TestCatalogDedupAndVersion(t *testing.T) {
	now := time.Now()
	a, _ := buildPoint(1, now, 3, 1)
	b, _ := buildPoint(1, now.Add(time.Minute), 3, 9) // 同 Seq，后加入
	c := NewCatalog(a)
	if v := c.Version(); v != 1 {
		t.Fatalf("初始版本应为 1：%d", v)
	}
	if v := c.Add(b); v != 2 {
		t.Fatalf("发布后版本应为 2：%d", v)
	}
	if c.Len() != 1 {
		t.Fatalf("同序号应去重为 1 个点：%d", c.Len())
	}
	p, ok := c.Pick()
	if !ok || !p.At.Equal(now.Add(time.Minute)) {
		t.Fatalf("同序号应以后加入者为准：%+v", p)
	}
}

// 未封存标记的旧格式点：没有清单，行为与原有实现一致（只看 Intact）。
func TestLegacyPointsKeepOldBehavior(t *testing.T) {
	ps := []Point{{Seq: 1}, {Seq: 5, Intact: true}, {Seq: 3}}
	if i := Pick(ps); i != 1 {
		t.Fatalf("旧格式应选最新 Intact 点：%d", i)
	}
	if Pick([]Point{{Seq: 1}}) != -1 {
		t.Fatal("旧格式无完整点应返回 -1")
	}
	res, err := Recover(ps)
	if err != nil {
		t.Fatalf("旧格式恢复失败：%v", err)
	}
	if res.Seq != 5 || res.Keys != 0 {
		t.Fatalf("旧格式恢复结果不对：%+v", res)
	}
	if !NeedsFull(ps, false) || NeedsFull(ps, true) {
		t.Fatal("全量基线判断不对")
	}
}

// Stream 不保留整份状态：只把清单内的键按顺序交给 sink，
// 并在内容与清单不符时先失败、后写入。
func TestStreamDoesNotEmitPartial(t *testing.T) {
	p, _ := buildPoint(3, time.Now(), 50, 1)
	var got []string
	res, err := Stream([]Point{p}, SinkFunc(func(k string, _ []byte) error {
		got = append(got, k)
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if res.Keys != 50 || len(got) != 50 {
		t.Fatalf("流式恢复应输出 50 个键：res=%d sink=%d", res.Keys, len(got))
	}
	if res.Bytes != p.Bytes {
		t.Fatalf("字节数应取自点元信息：%d vs %d", res.Bytes, p.Bytes)
	}

	bad := p
	bad.Intact = false // 即使清单可用，未封存也不选
	if _, err := Stream([]Point{bad}, SinkFunc(func(string, []byte) error { return nil })); !errors.Is(err, ErrNoUsablePoint) {
		t.Fatalf("未封存点应被拒绝：%v", err)
	}
}

func buildPointAt(seq int, at time.Time, n, v int) Point {
	p, _ := buildPoint(seq, at, n, v)
	return p
}
