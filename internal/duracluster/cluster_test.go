package duracluster

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func recPayload(i int) []byte { return []byte(fmt.Sprintf("record-payload-%06d", i)) }

// legacyCommitIndex 是修复前判定模型的测试内对照：五副本门槛被错写成
// n/2（整数除法漏掉 +1），2 票即提交。它只用于复现事故，生产代码不使用。
func legacyCommitIndex(durable []int, n int) int {
	q := n / 2
	if q <= 0 || len(durable) < q {
		return 0
	}
	ordered := append([]int(nil), durable...)
	sort.Ints(ordered)
	return ordered[len(ordered)-q]
}

func TestWALAppendReplayAndTornTail(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Record{Index: 1, Term: 1, Data: []byte("hello")}); err != nil {
		t.Fatal(err)
	}
	if err := w.Append(Record{Index: 2, Term: 1, Data: []byte("world")}); err != nil {
		t.Fatal(err)
	}
	recs, err := w.Replay()
	if err != nil {
		t.Fatalf("完整日志重放不应报错：%v", err)
	}
	if len(recs) != 2 || recs[0].Index != 1 || string(recs[0].Data) != "hello" || recs[1].Index != 2 {
		t.Fatalf("重放记录不符：%+v", recs)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// 模拟崩溃在写中途：直接向文件追加 3 个半截字节。
	f, err := os.OpenFile(filepath.Join(dir, WALFileName), os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	w2, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer w2.Close()
	recs, err = w2.Replay()
	if !errors.Is(err, ErrTornTail) {
		t.Fatalf("尾部半帧应返回 ErrTornTail，得到 %v", err)
	}
	if len(recs) != 2 {
		t.Fatalf("半帧前的 2 条完整记录应保留，得到 %d", len(recs))
	}

	// Destroy 删除文件。
	if err := w2.Destroy(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, WALFileName)); !os.IsNotExist(err) {
		t.Fatalf("Destroy 后 WAL 应被删除，stat err=%v", err)
	}
}

// TestFixedRule_IncidentTimeline_ZeroLoss 完整回放题面事故时间线：
// 阶段一：1200 条只在 r0（领导）与 r1 两个副本 fsync —— 正确门槛 3 下
// 提交水位必须始终为 0；
// 阶段二：第三个副本 r2 补齐全部 1200 条，恰好 3/5 多数派，提交水位逐条
// 推进到 1200（边界不退化）；
// 阶段三：原事故中的两个落盘副本 r0、r1 同时故障并损毁磁盘（删 WAL）；
// 阶段四：从存活的 r2 WAL 逐索引恢复，1200 条、载荷全部一致，丢失 0。
func TestFixedRule_IncidentTimeline_ZeroLoss(t *testing.T) {
	const N = 1200
	c, err := New(Config{Nodes: 5, Term: 1, DataDir: filepath.Join(t.TempDir(), "fixed")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	records := make([]Record, 0, N)
	for i := 1; i <= N; i++ {
		rec, err := c.Propose(recPayload(i)) // r0 真实 fsync
		if err != nil {
			t.Fatalf("Propose %d: %v", i, err)
		}
		records = append(records, rec)
		if err := c.PersistOn(1, rec); err != nil { // r1 真实 fsync
			t.Fatalf("PersistOn r1 index=%d: %v", i, err)
		}
	}
	if ci := c.CommitIndex(); ci != 0 {
		t.Fatalf("仅 2/5 落盘时不得提交，commitIndex=%d", ci)
	}
	if wm := c.DurableWatermarks(); !equalInts(wm, []int{N, N, 0, 0, 0}) {
		t.Fatalf("阶段一后水位异常：%v", wm)
	}

	// 第三副本补齐：每条记录推送后提交水位必须恰好等于该索引。
	for _, rec := range records {
		if err := c.PersistOn(2, rec); err != nil {
			t.Fatalf("PersistOn r2 index=%d: %v", rec.Index, err)
		}
		if got := c.CommitIndex(); got != rec.Index {
			t.Fatalf("边界 3/5 提交水位应为 %d，得到 %d", rec.Index, got)
		}
	}
	if c.CommitIndex() != N {
		t.Fatalf("最终提交水位应为 %d", N)
	}

	// 两个原始落盘副本同时故障且磁盘损毁。
	if err := c.Crash(0, true); err != nil {
		t.Fatalf("crash r0: %v", err)
	}
	if err := c.Crash(1, true); err != nil {
		t.Fatalf("crash r1: %v", err)
	}

	res := c.RecoverFromSurvivors(records, 2, 3, 4)
	if res.Recovered != N || res.Expected != N {
		t.Fatalf("恢复数=%d 期望=%d missing=%d mismatch=%d", res.Recovered, N, res.Missing, res.Mismatch)
	}
	if len(res.Missing) != 0 || len(res.Mismatch) != 0 {
		t.Fatalf("存在丢失/错值：missing=%v mismatch=%v", firstNInt(res.Missing, 10), firstNInt(res.Mismatch, 10))
	}
	if n3, _ := c.ReplayReplica(3); len(n3) != 0 {
		t.Fatalf("r3 本应无记录，实际 %d 条", len(n3))
	}
	if n4, _ := c.ReplayReplica(4); len(n4) != 0 {
		t.Fatalf("r4 本应无记录，实际 %d 条", len(n4))
	}

	decisionCount, maxLat := c.DecisionStats()
	if decisionCount == 0 || maxLat > 5*time.Millisecond {
		t.Fatalf("生产判定统计异常 count=%d max=%v（门禁 5ms）", decisionCount, maxLat)
	}
	t.Logf("固定规则事故回放：%d 条全部从 r2 恢复，判定 %d 次 max=%v", N, decisionCount, maxLat)
}

// TestLegacyRule_TwoAckBaselineReproducesLoss 用同一套真实 WAL 原语驱动
// 修复前门槛 n/2=2：阶段一结束旧判定已把 1200 条全部判提交；r0/r1 毁盘后
// 存活副本没有任何记录，恢复 0 条、丢失 1200 —— 证明验收脚本确实能复现事故，
// 而不是只跑修复后的路径。
func TestLegacyRule_TwoAckBaselineReproducesLoss(t *testing.T) {
	const N = 1200
	c, err := New(Config{Nodes: 5, Term: 1, DataDir: filepath.Join(t.TempDir(), "legacy")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	var legacyCommit int
	for i := 1; i <= N; i++ {
		rec, err := c.Propose(recPayload(i))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.PersistOn(1, rec); err != nil {
			t.Fatal(err)
		}
		legacyCommit = legacyCommitIndex(c.DurableWatermarks(), c.N())
	}
	if legacyCommit != N {
		t.Fatalf("旧门槛 2 应误判提交 %d，得到 %d", N, legacyCommit)
	}

	if err := c.Crash(0, true); err != nil {
		t.Fatal(err)
	}
	if err := c.Crash(1, true); err != nil {
		t.Fatal(err)
	}
	expected := make([]Record, 0, N)
	for i := 1; i <= N; i++ {
		expected = append(expected, Record{Index: i, Term: 1, Data: recPayload(i)})
	}
	res := c.RecoverFromSurvivors(expected, 2, 3, 4)
	if res.Recovered != 0 || len(res.Missing) != N {
		t.Fatalf("事故基线应恢复 0 条、缺失 %d，实际 recovered=%d missing=%d", N, res.Recovered, len(res.Missing))
	}
	t.Logf("事故基线复现：旧门槛提交=%d，双副本毁盘后恢复=%d，丢失=%d", legacyCommit, res.Recovered, len(res.Missing))
}

// TestConcurrentSubmitIndexConsistency 16 个生产者各提交 75 条（共 1200），
// 并发读者持续观测提交水位。断言：
//   - 每个客户端拿到的索引恰好组成 1..1200，无重复无空洞；
//   - 每个索引对应的载荷与客户端实际提交的载荷一致（索引→记录映射一致）；
//   - 观测到的提交水位单调不减、结算后全部为 1200；
//   - 五个副本 WAL 都按索引 1..1200 持有相同记录。
func TestConcurrentSubmitIndexConsistency(t *testing.T) {
	const producers, per = 16, 75
	const total = producers * per
	c, err := New(Config{Nodes: 5, Term: 1, DataDir: filepath.Join(t.TempDir(), "concurrent")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	type submitted struct {
		index int
		data  []byte
	}
	results := make(chan submitted, total)
	stopObs := make(chan struct{})
	var obsWg sync.WaitGroup
	var observerLast atomic.Int64
	var decreases atomic.Int64
	var samples atomic.Int64

	obsWg.Add(1)
	go func() {
		defer obsWg.Done()
		for {
			select {
			case <-stopObs:
				return
			default:
			}
			ci := int64(c.CommitIndex())
			last := observerLast.Load()
			if ci < last {
				decreases.Add(1)
			}
			for {
				cur := observerLast.Load()
				if ci <= cur || observerLast.CompareAndSwap(cur, ci) {
					break
				}
			}
			samples.Add(1)
			runtime.Gosched()
		}
	}()

	var wg sync.WaitGroup
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for j := 0; j < per; j++ {
				tag := p*per + j + 1
				data := []byte(fmt.Sprintf("concurrent-writer-%02d-item-%03d", p, j))
				idx, ci, err := c.Submit(data)
				if err != nil {
					t.Errorf("Submit tag=%d: %v", tag, err)
					return
				}
				if ci < idx {
					t.Errorf("提交水位 %d 小于返回索引 %d", ci, idx)
				}
				results <- submitted{index: idx, data: data}
			}
		}(p)
	}
	wg.Wait()
	close(results)

	// 集群提交水位已结算到 total；等待并发观察者真正观测到终值后再停它，
	// 避免“停止信号先于最后一次读取”造成的假失败。
	if got := c.CommitIndex(); got != total {
		t.Fatalf("结算提交水位=%d，应为 %d", got, total)
	}
	deadline := time.Now().Add(5 * time.Second)
	for observerLast.Load() < total && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	close(stopObs)
	obsWg.Wait()

	wantByIndex := make(map[int][]byte, total)
	countByIndex := make(map[int]int, total)
	for s := range results {
		countByIndex[s.index]++
		wantByIndex[s.index] = s.data
	}
	if len(countByIndex) != total {
		t.Fatalf("并发提交得到 %d 个不同索引，应为 %d（存在重复/丢失）", len(countByIndex), total)
	}
	for i := 1; i <= total; i++ {
		if countByIndex[i] != 1 {
			t.Fatalf("索引 %d 出现 %d 次，应恰好 1 次", i, countByIndex[i])
		}
	}
	if decreases.Load() != 0 {
		t.Fatalf("并发观测到提交水位倒退 %d 次", decreases.Load())
	}
	if observerLast.Load() != total {
		t.Fatalf("观察者最终水位=%d，应为 %d（采样 %d 次）", observerLast.Load(), total, samples.Load())
	}

	for r := 0; r < 5; r++ {
		recs, err := c.ReplayReplica(r)
		if err != nil {
			t.Fatalf("重放 r%d: %v", r, err)
		}
		if len(recs) != total {
			t.Fatalf("r%d 持有 %d 条，应为 %d", r, len(recs), total)
		}
		for k, rec := range recs {
			wantIdx := k + 1
			if rec.Index != wantIdx {
				t.Fatalf("r%d 第 %d 帧索引=%d", r, k, rec.Index)
			}
			if string(rec.Data) != string(wantByIndex[wantIdx]) {
				t.Fatalf("r%d 索引 %d 载荷与客户端提交不一致", r, wantIdx)
			}
		}
	}
	t.Logf("并发索引一致：%d 提交，索引 1..%d 各一次，%d 次观测无倒退，五副本 WAL 全部一致",
		total, total, samples.Load())
}

// TestExactMajorityBoundary_DiskBacked 在真实 WAL 上验证 n=3/4/5/6 的
// “恰好 q 票”边界：只让 q 个副本持久化，提交必须逐条推进；生产判定
// 最大耗时必须低于 5ms。
func TestExactMajorityBoundary_DiskBacked(t *testing.T) {
	const K = 64
	for _, n := range []int{3, 4, 5, 6} {
		n := n
		t.Run(fmt.Sprintf("n=%d/q=%d", n, quorumQ(n)), func(t *testing.T) {
			c, err := New(Config{Nodes: n, Term: 1, DataDir: filepath.Join(t.TempDir(), fmt.Sprintf("b%d", n))})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			q := c.Quorum()
			for i := 1; i <= K; i++ {
				rec, err := c.Propose(recPayload(i)) // r0
				if err != nil {
					t.Fatal(err)
				}
				for r := 1; r < q; r++ { // 恰好再补 q-1 个，合计 q 个落盘副本
					if err := c.PersistOn(r, rec); err != nil {
						t.Fatalf("n=%d r=%d index=%d: %v", n, r, i, err)
					}
				}
				if got := c.CommitIndex(); got != i {
					t.Fatalf("n=%d 恰好 %d 票边界：index=%d commit=%d", n, q, i, got)
				}
			}
			wm := c.DurableWatermarks()
			for r := q; r < n; r++ {
				if wm[r] != 0 {
					t.Fatalf("n=%d 非多数派副本 r%d 水位应为 0，得到 %d", n, r, wm[r])
				}
			}
			_, maxLat := c.DecisionStats()
			if maxLat > 5*time.Millisecond {
				t.Fatalf("边界判定 max=%v 超过 5ms", maxLat)
			}
		})
	}
}

// TestSubmitToleratesFollowerCrashesAtExactQuorum 高层 Submit 在部分跟随者
// 故障跳过后，存活副本仍达到多数派时必须正常提交。
func TestSubmitToleratesFollowerCrashesAtExactQuorum(t *testing.T) {
	c, err := New(Config{Nodes: 5, Term: 1, DataDir: filepath.Join(t.TempDir(), "fault")})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := c.Crash(4, false); err != nil { // r4 进程故障，WAL 保留
		t.Fatal(err)
	}
	if err := c.Crash(3, false); err != nil {
		t.Fatal(err)
	}
	// 存活并落盘的是 r0,r1,r2 —— 恰好 3/5。
	for i := 1; i <= 100; i++ {
		idx, ci, err := c.Submit(recPayload(i))
		if err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
		if idx != i || ci != i {
			t.Fatalf("第 %d 次 Submit 返回 idx=%d ci=%d", i, idx, ci)
		}
	}
	// r3 重启重放后应能追平（其 WAL 在崩溃前没有收到记录，重启为空）。
	if err := c.Restart(3); err != nil {
		t.Fatal(err)
	}
	if wm := c.DurableWatermarks(); wm[3] != 0 {
		t.Fatalf("r3 崩溃前未收到记录，重启水位应为 0，得到 %d", wm[3])
	}
}

// TestRestartReplaysWALAndRestoresCommit 关闭后用同一目录新建集群，
// WAL 重放应恢复副本水位与提交水位。
func TestRestartReplaysWALAndRestoresCommit(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "restart")
	c, err := New(Config{Nodes: 5, Term: 7, DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 50; i++ {
		rec, err := c.Propose(recPayload(i))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.PersistOn(1, rec); err != nil {
			t.Fatal(err)
		}
		if err := c.PersistOn(2, rec); err != nil {
			t.Fatal(err)
		}
	}
	if c.CommitIndex() != 50 {
		t.Fatalf("提交水位应为 50：%d", c.CommitIndex())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	c2, err := New(Config{Nodes: 5, Term: 7, DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if c2.CommitIndex() != 50 {
		t.Fatalf("重启重放后提交水位应恢复 50，得到 %d", c2.CommitIndex())
	}
	recs, err := c2.ReplayReplica(2)
	if err != nil || len(recs) != 50 || recs[49].Term != 7 {
		t.Fatalf("r2 重放异常：len=%d err=%v term=%d", len(recs), err, recs[49].Term)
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

func quorumQ(n int) int { return n/2 + 1 }

func firstNInt(in []int, n int) []int {
	if len(in) <= n {
		return in
	}
	return in[:n]
}
