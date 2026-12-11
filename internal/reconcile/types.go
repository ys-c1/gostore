// Package reconcile 做有界内存、按需下钻的两副本反熵对账。
//
// 对账不逐段读取全部键：两侧各自维护按前缀聚合的键范围摘要，先比较根摘要，
// 相同即整轮结束；不同则只对摘要不同的子区间继续下钻，最终只扫描并搬运真正
// 不一致的键。所有遍历都是流式的，常驻内存与键总数无关。
package reconcile

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
)

// Digest 是一段键范围的摘要。
type Digest [sha256.Size]byte

// ZeroDigest 是空区间的摘要，所有缺失节点都用它。
var ZeroDigest Digest

// Key 是一条键记录。版本或内容摘要变化都视为不一致；Deleted 表示墓碑。
// Sum 是键内容的校验摘要（如 xxh128），不包含键名与版本，二者单独参与比较。
type Key struct {
	Name    string
	Version uint64
	Deleted bool
	Size    int64
	Sum     [16]byte
}

// Same 判断两条键记录是否完全一致，包括名、版本、墓碑标记、长度与内容摘要。
func (k Key) Same(o Key) bool {
	return k.Name == o.Name && k.Version == o.Version &&
		k.Deleted == o.Deleted && k.Size == o.Size && k.Sum == o.Sum
}

// NodeInfo 是一个键范围（前缀区间）的摘要、键数与逻辑字节数。
type NodeInfo struct {
	Digest Digest
	Count  int64
	Bytes  int64
}

// Equal 判断两个区间摘要是否一致：摘要已覆盖键数与字节数，但仍显式比较。
func (n NodeInfo) Equal(o NodeInfo) bool {
	return n.Count == o.Count && n.Bytes == o.Bytes && n.Digest == o.Digest
}

// Child 是前缀区间的一个子区间。Exact 表示键名恰好等于前缀的单键区间，
// 否则区间内所有键在下一位都等于 Byte。
type Child struct {
	Exact bool
	Byte  byte
	Info  NodeInfo
}

// Iterator 按字典序流式返回键，不持有整段键集合。
type Iterator interface {
	Next() (Key, bool)
}

// Snapshot 是一个固定版本的只读视图。Info/Children/Lookup 只读摘要索引，
// Keys 只读区间内的键元数据，Read 只在真正修复不一致键时调用。
type Snapshot interface {
	// Epoch 标识视图版本；一轮对账开始与结束都必须相同，否则返回 ErrEpochChanged。
	Epoch() uint64
	// Info 返回所有以 prefix 开头的键的聚合信息，缺失时返回零值。
	Info(prefix string) (NodeInfo, error)
	// Children 按 Exact 优先、再按字节升序返回非空子区间。
	Children(prefix string) ([]Child, error)
	// Lookup 返回键名恰好为 name 的记录。
	Lookup(name string) (Key, bool, error)
	// Keys 按字典序返回所有以 prefix 开头的键。
	Keys(prefix string) (Iterator, error)
	// Read 流式读取键值。除对账判定为不一致的胜出键外，不应被调用。
	Read(name string) (io.ReadCloser, int64, error)
}

// Side 表示不一致键应由哪一侧修复。
type Side int

const (
	// Consistent 表示两侧一致，不会出现在 Change 中。
	Consistent Side = iota
	// FromLocal 表示本地版本胜出，需要写到对端。
	FromLocal
	// FromRemote 表示对端版本胜出，需要拉回本地。
	FromRemote
)

func (s Side) String() string {
	switch s {
	case FromLocal:
		return "local->remote"
	case FromRemote:
		return "remote->local"
	default:
		return "consistent"
	}
}

// Change 是一个不一致键及修复方向。Key 是胜出侧的记录。
type Change struct {
	Key  Key
	Side Side
}

// Sink 接收不一致键。data 为胜出侧的值；墓碑或未开启 Fetch 时为 nil。
// 调用方应流式消费，不得缓存整个键集合。
type Sink interface {
	Apply(ctx context.Context, c Change, data io.Reader) error
}

// SinkFunc 把函数适配成 Sink。
type SinkFunc func(ctx context.Context, c Change, data io.Reader) error

// Apply 实现 Sink。
func (f SinkFunc) Apply(ctx context.Context, c Change, data io.Reader) error {
	return f(ctx, c, data)
}

// Stats 是一轮对账的读放大与修复统计。
type Stats struct {
	EpochLocal      uint64
	EpochRemote     uint64
	NodesCompared   int64 // 比较过的区间摘要对数
	BucketsExpanded int64 // 下钻读取的子区间列表数
	KeysScanned     int64 // 为定位差异而流式扫描的键数
	Inconsistent    int64 // 不一致键数
	FromLocal       int64
	FromRemote      int64
	BytesFromLocal  int64 // 需要搬到对端的逻辑字节
	BytesFromRemote int64 // 需要拉回本地的逻辑字节
	Fetched         int64 // 开启 Fetch 后实际流式读取的字节
}

// Options 是单轮对账参数。
type Options struct {
	// LeafKeys 是停止下钻、直接扫描比较的区间键数阈值（两侧都不超过才扫描）。
	LeafKeys int64
	// MaxDepth 是前缀下钻的字节深度上限；达到上限时退化为扫描以保证正确性。
	MaxDepth int
	// NodeCost 是读取一次区间摘要列表计入限流器的字节数。
	NodeCost int64
	// KeyCost 是扫描一条键记录计入限流器的字节数。
	KeyCost int64
	// Fetch 为真时，对每个不一致键流式读取胜出侧的值交给 Sink。
	Fetch bool
	// Limiter 保护在线读，nil 表示不限流。
	Limiter *Limiter
}

// DefaultOptions 返回可直接使用的参数：叶子 512 键、深度上限 1024、不限流。
func DefaultOptions() Options {
	return Options{
		LeafKeys: 512,
		MaxDepth: 1024,
		NodeCost: 4096,
		KeyCost:  64,
		Limiter:  nil,
	}
}

func (o Options) withDefaults() Options {
	d := DefaultOptions()
	if o.LeafKeys <= 0 {
		o.LeafKeys = d.LeafKeys
	}
	if o.MaxDepth <= 0 {
		o.MaxDepth = d.MaxDepth
	}
	if o.NodeCost <= 0 {
		o.NodeCost = d.NodeCost
	}
	if o.KeyCost <= 0 {
		o.KeyCost = d.KeyCost
	}
	return o
}

var (
	// ErrNotFound 表示按名读取的键不存在。
	ErrNotFound = errors.New("reconcile: key not found")
	// ErrEpochChanged 表示对账期间视图发生切换，本轮结果不可用，调用方应重试。
	ErrEpochChanged = errors.New("reconcile: snapshot epoch changed during round")
	// ErrNilSnapshot 表示未提供快照。
	ErrNilSnapshot = errors.New("reconcile: nil snapshot")
)

// HashKeyRange 计算一个节点区间的摘要，供两侧快照以同一约定构树。
// exact 非空表示前缀本身是一条键；children 必须按字节升序。
// 单键区间的摘要必须与 HashKeyRecord 完全一致，否则两侧同一记录会算出不同摘要。
func HashKeyRange(count, bytes int64, exact *Key, children []Child) Digest {
	h := sha256.New()
	var b [16]byte
	putUint64(b[:8], uint64(count))
	putUint64(b[8:], uint64(bytes))
	h.Write(b[:])
	switch {
	case exact != nil:
		if len(children) == 0 {
			return HashKeyRecord(*exact)
		}
		h.Write([]byte{1})
		dk := HashKeyRecord(*exact)
		h.Write(dk[:])
	default:
		h.Write([]byte{0})
	}
	for _, c := range children {
		h.Write([]byte{c.Byte})
		h.Write(c.Info.Digest[:])
	}
	var out Digest
	copy(out[:], h.Sum(nil))
	return out
}

// HashKeyRecord 计算单条键记录的摘要。
func HashKeyRecord(k Key) Digest { return hashKey(k) }

func hashKey(k Key) Digest {
	h := sha256.New()
	var b [16]byte
	putUint64(b[:8], k.Version)
	putUint64(b[8:], uint64(k.Size))
	h.Write(b[:])
	h.Write(k.Sum[:])
	if k.Deleted {
		h.Write([]byte{1})
	} else {
		h.Write([]byte{0})
	}
	h.Write([]byte(k.Name))
	var out Digest
	copy(out[:], h.Sum(nil))
	return out
}

func putUint64(b []byte, v uint64) {
	for i := 0; i < 8; i++ {
		b[i] = byte(v >> (8 * i))
	}
}
