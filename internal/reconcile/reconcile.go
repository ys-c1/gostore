package reconcile

import (
	"context"
	"fmt"
	"io"
)

// Reconciler 执行一轮对账。零值不可用，用 New 构造。
type Reconciler struct {
	local, remote Snapshot
	opt           Options
}

// New 构造对账器。local 是发起侧，remote 是对端。
func New(local, remote Snapshot, opt Options) (*Reconciler, error) {
	if local == nil || remote == nil {
		return nil, ErrNilSnapshot
	}
	return &Reconciler{local: local, remote: remote, opt: opt.withDefaults()}, nil
}

// Run 执行一轮对账：只把不一致的键交给 sink，返回本轮统计。
// 视图版本在中途变化时返回 ErrEpochChanged，调用方应换新视图重试。
func (r *Reconciler) Run(ctx context.Context, sink Sink) (Stats, error) {
	if sink == nil {
		sink = SinkFunc(func(context.Context, Change, io.Reader) error { return nil })
	}
	st := Stats{EpochLocal: r.local.Epoch(), EpochRemote: r.remote.Epoch()}
	if err := r.compareSubtree(ctx, "", 0, &st, sink); err != nil {
		return st, err
	}
	// 两侧副本的版本号各自独立，不能互相比较；只校验各自视图未在中途切换。
	if r.local.Epoch() != st.EpochLocal || r.remote.Epoch() != st.EpochRemote {
		return st, fmt.Errorf("%w: local=%d/%d remote=%d/%d",
			ErrEpochChanged, st.EpochLocal, r.local.Epoch(), st.EpochRemote, r.remote.Epoch())
	}
	return st, nil
}

// compareSubtree 比较「所有以 prefix 开头的键」这个区间。一致时只读逐级索引，
// 不读任何键记录；不一致且区间已足够小时流式扫描；否则按子区间下钻。
// depth 是已经下钻的字节数，每深入一个字节加一，用于兜底防止超长键深递归。
func (r *Reconciler) compareSubtree(ctx context.Context, prefix string, depth int, st *Stats, sink Sink) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var lp, rp NodeInfo
	err := r.io(ctx, r.opt.NodeCost, func() (err error) {
		if lp, err = r.local.Info(prefix); err != nil {
			return err
		}
		rp, err = r.remote.Info(prefix)
		return err
	})
	if err != nil {
		return err
	}
	st.NodesCompared++
	if lp.Equal(rp) {
		return nil
	}
	if lp.Count == 0 && rp.Count == 0 {
		// 两侧都没有键却摘要不同：索引损坏，无法凭键记录继续修复。
		return fmt.Errorf("reconcile: empty range %q has mismatched digest", prefix)
	}
	if (lp.Count <= r.opt.LeafKeys && rp.Count <= r.opt.LeafKeys) || depth >= r.opt.MaxDepth {
		return r.scanLeaf(ctx, prefix, st, sink)
	}
	var lc, rc []Child
	err = r.io(ctx, r.opt.NodeCost, func() (err error) {
		if lc, err = r.local.Children(prefix); err != nil {
			return err
		}
		rc, err = r.remote.Children(prefix)
		return err
	})
	if err != nil {
		return err
	}
	if len(lc) == 0 && len(rc) == 0 {
		return fmt.Errorf("reconcile: range %q reports %d/%d keys but has no children",
			prefix, lp.Count, rp.Count)
	}
	st.BucketsExpanded++
	// 两侧子区间按 Exact 优先、字节升序归并；只下钻摘要不同或单侧缺失的子区间。
	for i, j := 0, 0; i < len(lc) || j < len(rc); {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch {
		case j >= len(rc) || (i < len(lc) && lessChild(lc[i], rc[j])):
			if err := r.descendOne(ctx, lc[i], prefix, depth, st, sink); err != nil {
				return err
			}
			i++
		case i >= len(lc) || lessChild(rc[j], lc[i]):
			if err := r.descendOne(ctx, rc[j], prefix, depth, st, sink); err != nil {
				return err
			}
			j++
		default:
			l, rr := lc[i], rc[j]
			i++
			j++
			if l.Exact != rr.Exact || !l.Info.Equal(rr.Info) {
				if err := r.descendPair(ctx, l, rr, prefix, depth, st, sink); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func lessChild(a, b Child) bool {
	if a.Exact != b.Exact {
		return a.Exact // Exact 单键区间排在最前
	}
	return a.Byte < b.Byte
}

func childPrefix(prefix string, c Child) string {
	if c.Exact {
		return prefix
	}
	return prefix + string(c.Byte)
}

// descendOne 处理只在一侧存在的子区间。
func (r *Reconciler) descendOne(ctx context.Context, c Child, prefix string, depth int, st *Stats, sink Sink) error {
	if c.Exact {
		return r.compareKey(ctx, prefix, st, sink)
	}
	return r.compareSubtree(ctx, childPrefix(prefix, c), depth+1, st, sink)
}

// descendPair 处理两侧都有同一子区间但摘要不同的情况。Exact 子区间在归并中
// 总排在最前，因此成对下钻时两者的 Exact 标志必然相同。
func (r *Reconciler) descendPair(ctx context.Context, l, rr Child, prefix string, depth int, st *Stats, sink Sink) error {
	if l.Exact {
		return r.compareKey(ctx, prefix, st, sink)
	}
	return r.compareSubtree(ctx, childPrefix(prefix, l), depth+1, st, sink)
}

// compareKey 比较键名恰好等于 name 的单键。只做一次索引查找，不扫描区间。
func (r *Reconciler) compareKey(ctx context.Context, name string, st *Stats, sink Sink) error {
	var lk, rk Key
	var lok, rok bool
	err := r.io(ctx, r.opt.NodeCost, func() (err error) {
		if lk, lok, err = r.local.Lookup(name); err != nil {
			return err
		}
		rk, rok, err = r.remote.Lookup(name)
		return err
	})
	if err != nil {
		return err
	}
	switch {
	case lok && rok:
		if lk.Same(rk) {
			return nil
		}
		return r.emit(ctx, resolve(lk, rk), st, sink)
	case lok:
		return r.emit(ctx, Change{Key: lk, Side: FromLocal}, st, sink)
	case rok:
		return r.emit(ctx, Change{Key: rk, Side: FromRemote}, st, sink)
	default:
		// 两侧索引都指向该键但都没有记录：索引损坏，不能静默当作一致。
		return fmt.Errorf("reconcile: index points to missing key %q on both sides", name)
	}
}

// resolve 按 (Version, Deleted, 内容摘要, 长度, 键名) 定序，保证同一对记录的
// 胜出方向与遍历顺序、节点角色无关：版本大者胜；同版本删除优先。
func resolve(a, b Key) Change {
	if keyLess(b, a) {
		return Change{Key: a, Side: FromLocal}
	}
	return Change{Key: b, Side: FromRemote}
}

func keyLess(a, b Key) bool {
	if a.Version != b.Version {
		return a.Version < b.Version
	}
	if a.Deleted != b.Deleted {
		return !a.Deleted // 删除优先
	}
	for i := range a.Sum {
		if a.Sum[i] != b.Sum[i] {
			return a.Sum[i] < b.Sum[i]
		}
	}
	if a.Size != b.Size {
		return a.Size < b.Size
	}
	return a.Name < b.Name
}

// scanLeaf 流式归并两侧区间内的键，仅对不一致键发 Change。
// 任一时刻只持有两侧各一条键记录，内存与区间大小无关。
func (r *Reconciler) scanLeaf(ctx context.Context, prefix string, st *Stats, sink Sink) error {
	var li, ri Iterator
	if err := r.io(ctx, r.opt.NodeCost, func() (err error) {
		if li, err = r.local.Keys(prefix); err != nil {
			return err
		}
		ri, err = r.remote.Keys(prefix)
		return err
	}); err != nil {
		return err
	}
	var curL, curR Key
	hasL, hasR := true, true // 首次调用 next 时各取一条
	stepL := func() error { return r.next(ctx, li, &curL, &hasL, st) }
	stepR := func() error { return r.next(ctx, ri, &curR, &hasR, st) }
	if err := stepL(); err != nil {
		return err
	}
	if err := stepR(); err != nil {
		return err
	}
	for hasL || hasR {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch {
		case !hasR || (hasL && curL.Name < curR.Name):
			if err := r.emit(ctx, Change{Key: curL, Side: FromLocal}, st, sink); err != nil {
				return err
			}
			if err := stepL(); err != nil {
				return err
			}
		case !hasL || curR.Name < curL.Name:
			if err := r.emit(ctx, Change{Key: curR, Side: FromRemote}, st, sink); err != nil {
				return err
			}
			if err := stepR(); err != nil {
				return err
			}
		default:
			if !curL.Same(curR) {
				if err := r.emit(ctx, resolve(curL, curR), st, sink); err != nil {
					return err
				}
			}
			if err := stepL(); err != nil {
				return err
			}
			if err := stepR(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Reconciler) next(ctx context.Context, it Iterator, into *Key, has *bool, st *Stats) error {
	if !*has {
		return nil
	}
	return r.io(ctx, r.opt.KeyCost, func() error {
		k, more := it.Next()
		st.KeysScanned++
		*into, *has = k, more
		return nil
	})
}

// emit 记录并交付一个不一致键；开启 Fetch 时把胜出侧的键值流式交给 Sink。
func (r *Reconciler) emit(ctx context.Context, c Change, st *Stats, sink Sink) error {
	st.Inconsistent++
	var src Snapshot
	if c.Side == FromLocal {
		st.FromLocal++
		st.BytesFromLocal += recordBytes(c.Key)
		src = r.local
	} else {
		st.FromRemote++
		st.BytesFromRemote += recordBytes(c.Key)
		src = r.remote
	}
	if !r.opt.Fetch || c.Key.Deleted {
		return sink.Apply(ctx, c, nil)
	}
	var rc io.ReadCloser
	if err := r.io(ctx, r.opt.NodeCost, func() (err error) {
		rc, _, err = src.Read(c.Key.Name)
		return err
	}); err != nil {
		return err
	}
	defer rc.Close()
	return sink.Apply(ctx, c, &meterReader{ctx: ctx, r: rc, lim: r.opt.Limiter, st: st})
}

func recordBytes(k Key) int64 {
	n := int64(len(k.Name))
	if !k.Deleted {
		n += k.Size
	}
	return n
}

// meterReader 把实际读取的字节数计入统计，并按字节过限流器。
type meterReader struct {
	ctx context.Context
	r   io.Reader
	lim *Limiter
	st  *Stats
}

func (m *meterReader) Read(p []byte) (int, error) {
	var n int
	err := m.lim.Do(m.ctx, int64(len(p)), func() error {
		var rerr error
		n, rerr = m.r.Read(p)
		return rerr
	})
	m.st.Fetched += int64(n)
	return n, err
}

// io 通过限流器执行一次快照 IO；未配置限流器时直接执行。
func (r *Reconciler) io(ctx context.Context, cost int64, fn func() error) error {
	return r.opt.Limiter.Do(ctx, cost, fn)
}
