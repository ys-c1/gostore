package reconcile

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
)

// makeKey 生成确定性的键记录。
func makeKey(name string, version uint64, size int64) Key {
	k := Key{Name: name, Version: version, Size: size}
	for i := 0; i < len(name) && i < 16; i++ {
		k.Sum[i] = name[i]
	}
	return k
}

func buildStore(t *testing.T, n int) (*Store, []Key) {
	t.Helper()
	s := NewStore()
	keys := make([]Key, 0, n)
	for i := 0; i < n; i++ {
		k := makeKey(fmt.Sprintf("user:%08d", i), 1, int64(i%4096))
		s.Put(k)
		keys = append(keys, k)
	}
	return s, keys
}

func run(t *testing.T, l, r *Store, opt Options) (Stats, []Change) {
	t.Helper()
	rec, err := New(l.Snapshot(), r.Snapshot(), opt)
	if err != nil {
		t.Fatal(err)
	}
	var got []Change
	st, err := rec.Run(context.Background(), SinkFunc(func(_ context.Context, c Change, data io.Reader) error {
		if data != nil {
			b, err := io.ReadAll(data)
			if err != nil {
				return err
			}
			want := c.Key.Size
			if int64(len(b)) != want {
				t.Fatalf("读取长度不对：%d != %d", len(b), want)
			}
		}
		got = append(got, c)
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return st, got
}

func mustReconciler(t *testing.T, l, r *Store, opt Options) *Reconciler {
	t.Helper()
	rec, err := New(l.Snapshot(), r.Snapshot(), opt)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// 边界：两边键集完全相同，不允许因下钻退化而扫描全量键。
func TestIdenticalKeySets(t *testing.T) {
	a, _ := buildStore(t, 20000)
	b, _ := buildStore(t, 20000)
	st, got := run(t, a, b, Options{})
	if len(got) != 0 || st.Inconsistent != 0 {
		t.Fatalf("相同键集不应有差异：%d", len(got))
	}
	if st.NodesCompared != 1 {
		t.Fatalf("根摘要相同应只比较 1 个节点：%d", st.NodesCompared)
	}
	if st.KeysScanned != 0 || st.BucketsExpanded != 0 {
		t.Fatalf("相同键集不应扫描键或下钻：keys=%d expand=%d", st.KeysScanned, st.BucketsExpanded)
	}
}

// 只搬运不一致的键：5 万键中仅 4 个不同，扫描与搬运都只涉及少量键。
func TestOnlyInconsistentKeysMoved(t *testing.T) {
	a, keys := buildStore(t, 50000)
	b, _ := buildStore(t, 50000)

	a.Put(makeKey(keys[7].Name, 2, 100))
	b.Delete(keys[1234].Name, 5)
	a.Put(makeKey("extra:local", 9, 10))
	b.Put(makeKey("extra:remote", 9, 10))

	st, got := run(t, a, b, Options{Fetch: true})
	if st.Inconsistent != 4 || len(got) != 4 {
		t.Fatalf("应只有 4 个不一致键：%d", st.Inconsistent)
	}
	if st.KeysScanned >= 5000 {
		t.Fatalf("扫描键数应远小于全量：%d", st.KeysScanned)
	}
	// 只有非墓碑的胜出键会被读取：本地更新值 100 字节、两个新增键各 10 字节。
	if st.Fetched != 120 {
		t.Fatalf("实际读取字节应只来自胜出键：%d", st.Fetched)
	}
	wantLocal := int64(len(keys[7].Name) + 100 + len("extra:local") + 10)
	if st.BytesFromLocal != wantLocal {
		t.Fatalf("本地胜出字节不对：%d != %d", st.BytesFromLocal, wantLocal)
	}
	wantRemote := int64(len(keys[1234].Name) + len("extra:remote") + 10)
	if st.BytesFromRemote != wantRemote {
		t.Fatalf("对端胜出字节不对：%d != %d", st.BytesFromRemote, wantRemote)
	}
}

// 修复方向确定：版本大者胜，同版本删除优先。
func TestDeterministicWinner(t *testing.T) {
	a := NewStore()
	b := NewStore()
	a.Put(makeKey("k", 1, 10))
	b.Put(makeKey("k", 2, 20))
	st, got := run(t, a, b, Options{})
	if len(got) != 1 || got[0].Side != FromRemote || got[0].Key.Version != 2 {
		t.Fatalf("高版本应胜出并拉回本地：%+v", got)
	}
	if st.FromRemote != 1 {
		t.Fatal("统计方向不对")
	}

	c := NewStore()
	d := NewStore()
	c.Put(makeKey("k", 3, 10))
	d.Delete("k", 3)
	_, got = run(t, c, d, Options{})
	if len(got) != 1 || got[0].Side != FromRemote || !got[0].Key.Deleted {
		t.Fatalf("同版本删除应优先：%+v", got)
	}
}

// 修复后重跑必须收敛为零差异。
func TestConverges(t *testing.T) {
	local, keys := buildStore(t, 4000)
	remote, _ := buildStore(t, 4000)
	for i := 0; i < 4000; i += 37 {
		remote.Delete(keys[i].Name, 3)
	}
	for i := 1; i < 4000; i += 53 {
		local.Put(makeKey(keys[i].Name, 4, 99))
	}
	rec := mustReconciler(t, local, remote, Options{Fetch: true})
	st, err := rec.Run(context.Background(), SinkFunc(func(_ context.Context, c Change, data io.Reader) error {
		if data != nil {
			if _, err := io.Copy(io.Discard, data); err != nil {
				return err
			}
		}
		switch c.Side {
		case FromLocal:
			remote.Put(c.Key)
		case FromRemote:
			local.Put(c.Key)
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if st.Inconsistent == 0 {
		t.Fatal("测试数据应制造差异")
	}
	st2, err := mustReconciler(t, local, remote, Options{}).Run(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if st2.Inconsistent != 0 {
		t.Fatalf("修复后应无差异：%d", st2.Inconsistent)
	}
	if st2.NodesCompared != 1 {
		t.Fatalf("收敛后应只比较根节点：%d", st2.NodesCompared)
	}
}

// 并发对账观测到的差异键数与方向必须完全一致。
func TestConcurrentRoundsAgree(t *testing.T) {
	local, keys := buildStore(t, 20000)
	remote, _ := buildStore(t, 20000)
	for i := 0; i < 20000; i += 101 {
		local.Put(makeKey(keys[i].Name, 2, 7))
	}
	for i := 0; i < 20000; i += 211 {
		remote.Delete(keys[i].Name, 9)
	}
	ls, rs := local.Snapshot(), remote.Snapshot()

	const workers = 8
	type result struct {
		n, l2r, r2l int64
		names       string
	}
	out := make([]result, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rec, err := New(ls, rs, Options{Fetch: true})
			if err != nil {
				t.Error(err)
				return
			}
			var r result
			st, err := rec.Run(context.Background(), SinkFunc(func(_ context.Context, c Change, data io.Reader) error {
				if data != nil {
					_, _ = io.Copy(io.Discard, data)
				}
				r.names += c.Key.Name + ","
				return nil
			}))
			if err != nil {
				t.Error(err)
				return
			}
			r.n, r.l2r, r.r2l = st.Inconsistent, st.FromLocal, st.FromRemote
			out[w] = r
		}(w)
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	for i := 1; i < workers; i++ {
		if out[i].n != out[0].n || out[i].l2r != out[0].l2r || out[i].r2l != out[0].r2l {
			t.Fatalf("并发对账结果不一致：%+v vs %+v", out[0], out[i])
		}
		if out[i].names != out[0].names {
			t.Fatalf("并发对账键集合或顺序不一致")
		}
	}
}

// 长公共前缀、前缀键与超长键都必须被正确比较。
func TestPrefixAndLongKeys(t *testing.T) {
	a := NewStore()
	b := NewStore()
	a.Put(makeKey("a", 1, 1))
	a.Put(makeKey("ab", 1, 1))
	a.Put(makeKey("abc", 1, 1))
	b.Put(makeKey("a", 1, 1))
	b.Put(makeKey("abc", 1, 1))
	b.Put(makeKey("abcd", 1, 1))
	a.Put(makeKey("\x00", 1, 1))
	b.Put(makeKey("\x00\x00", 1, 1))
	long := ""
	for i := 0; i < 3000; i++ {
		long += "x"
	}
	a.Put(makeKey(long, 1, 3))
	b.Put(makeKey(long, 2, 3))

	st, got := run(t, a, b, Options{})
	// ab 仅本地有、abcd 仅对端有、"\x00" 仅本地有、"\x00\x00" 仅对端有、
	// long 两侧版本不同，共 5 个。
	if st.Inconsistent != 5 || len(got) != 5 {
		t.Fatalf("应有 5 个差异：%d %+v", st.Inconsistent, got)
	}
	if st.BucketsExpanded > 4 {
		t.Fatalf("小数据量应只下钻少量节点：%d", st.BucketsExpanded)
	}
}

// 深度上限触发扫描时结果仍正确。
func TestMaxDepthFallback(t *testing.T) {
	a := NewStore()
	b := NewStore()
	long := ""
	for i := 0; i < 200; i++ {
		long += "y"
	}
	for i := 0; i < 900; i++ {
		n := fmt.Sprintf("%s:%04d", long, i)
		a.Put(makeKey(n, 1, 1))
		b.Put(makeKey(n, 1, 1))
	}
	b.Put(makeKey(long+":0000", 2, 1))
	st, got := run(t, a, b, Options{MaxDepth: 4})
	if len(got) != 1 || st.Inconsistent != 1 {
		t.Fatalf("深度受限仍应找出唯一差异：%d", len(got))
	}
}

// 视图在中途切换必须被发现，不能把半轮结果当作完成。
func TestEpochChanged(t *testing.T) {
	a, _ := buildStore(t, 100)
	a.Put(makeKey("zzz", 1, 1))
	b, _ := buildStore(t, 100)
	for i := 0; i < 100; i += 3 {
		b.Put(makeKey(fmt.Sprintf("user:%08d", i), 2, 1))
	}
	flip := &flipSnapshot{Snapshot: b.Snapshot(), after: 1}
	rec, err := New(a.Snapshot(), flip, Options{MaxDepth: 64})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rec.Run(context.Background(), nil); !errors.Is(err, ErrEpochChanged) {
		t.Fatalf("应检测到视图切换：%v", err)
	}
}

type flipSnapshot struct {
	Snapshot
	calls int
	after int
}

func (f *flipSnapshot) Epoch() uint64 {
	f.calls++
	if f.calls > f.after {
		return 2
	}
	return 1
}

// 限流器必须真正减缓对账，且可由上下文取消。
func TestLimiterThrottlesAndCancels(t *testing.T) {
	lim := NewLimiter(1<<20, 1<<16) // 1MiB/s
	if lim.TryTake(1 << 20) {
		t.Fatal("burst 内不应一次取走 1MiB")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := lim.Do(ctx, 1<<16, func() error { t.Fatal("取消后不应执行"); return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("应返回取消错误：%v", err)
	}
	if NewLimiter(0, 0) != nil {
		t.Fatal("非法参数应退化为不限流")
	}
	var nilLim *Limiter
	called := false
	if err := nilLim.Do(ctx, 10, func() error { called = true; return nil }); err != nil || !called {
		t.Fatalf("nil 限流器应直接执行：%v %v", err, called)
	}
}

// 有差异时限流器应进入等待，而不限流时不会。
func TestLimiterEngages(t *testing.T) {
	local, _ := buildStore(t, 64)
	remote, _ := buildStore(t, 64)
	for i := 0; i < 64; i += 7 {
		remote.Delete(fmt.Sprintf("user:%08d", i), 2)
	}
	// 小数据量 + burst 远小于单次计费：每次下钻都要等约 16ms，能稳定观测到限流生效。
	lim := NewLimiter(4<<20, 4096)
	rec := mustReconciler(t, local, remote, Options{Limiter: lim, LeafKeys: 2, NodeCost: 64 << 10})
	st, err := rec.Run(context.Background(), SinkFunc(func(_ context.Context, c Change, data io.Reader) error {
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if st.Inconsistent == 0 {
		t.Fatal("应存在差异")
	}
	if lim.Waits() == 0 {
		t.Fatal("限流器应实际生效")
	}
}

func TestNilSnapshot(t *testing.T) {
	if _, err := New(nil, NewStore().Snapshot(), Options{}); !errors.Is(err, ErrNilSnapshot) {
		t.Fatalf("应拒绝空快照：%v", err)
	}
}

// 空库对空库、空库对有数据都必须正确。
func TestEmptySides(t *testing.T) {
	e1, e2 := NewStore(), NewStore()
	st, got := run(t, e1, e2, Options{})
	if st.Inconsistent != 0 || len(got) != 0 || st.NodesCompared != 1 {
		t.Fatalf("空库对账应零差异零下钻：%+v", st)
	}
	full, _ := buildStore(t, 100)
	st, got = run(t, e1, full, Options{})
	if st.Inconsistent != 100 || len(got) != 100 {
		t.Fatalf("空库应发现全部 100 个键：%d", st.Inconsistent)
	}
	for _, c := range got {
		if c.Side != FromRemote {
			t.Fatalf("空库应全部从对端拉取：%+v", c)
		}
	}
}
