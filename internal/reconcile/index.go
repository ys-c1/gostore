package reconcile

import (
	"bytes"
	"io"
	"sort"
	"sync/atomic"
)

// Store 是一个内存键值容器，可生成固定版本快照。它用作参考实现：
// 生产环境的快照应由存储引擎自己的前缀索引与块校验直接提供。
type Store struct {
	epoch atomic.Uint64
	keys  map[string]Key
}

// NewStore 构造空容器。
func NewStore() *Store {
	s := &Store{keys: map[string]Key{}}
	s.epoch.Store(1)
	return s
}

// Put 写入或覆盖一条键记录。
func (s *Store) Put(k Key) {
	s.keys[k.Name] = k
	s.epoch.Add(1)
}

// Delete 写入墓碑。
func (s *Store) Delete(name string, version uint64) {
	s.keys[name] = Key{Name: name, Version: version, Deleted: true}
	s.epoch.Add(1)
}

// Get 按名读取记录。
func (s *Store) Get(name string) (Key, bool) {
	k, ok := s.keys[name]
	return k, ok
}

// Len 返回键数。
func (s *Store) Len() int { return len(s.keys) }

// Snapshot 生成当前版本的一致只读视图；之后对 Store 的修改不影响它。
func (s *Store) Snapshot() *MemSnapshot {
	epoch := s.epoch.Load()
	root := &idxNode{}
	for name, k := range s.keys {
		k := k
		root.insert([]byte(name), &k)
	}
	root.finish()
	return &MemSnapshot{epoch: epoch, root: root}
}

// MemSnapshot 是基于前缀树的内存快照。
type MemSnapshot struct {
	epoch uint64
	root  *idxNode
}

// Epoch 实现 Snapshot。
func (m *MemSnapshot) Epoch() uint64 { return m.epoch }

type idxNode struct {
	exact    *Key
	children map[byte]*idxNode
	info     NodeInfo
}

func (n *idxNode) insert(rest []byte, k *Key) {
	if len(rest) == 0 {
		n.exact = k
		return
	}
	if n.children == nil {
		n.children = map[byte]*idxNode{}
	}
	c := n.children[rest[0]]
	if c == nil {
		c = &idxNode{}
		n.children[rest[0]] = c
	}
	c.insert(rest[1:], k)
}

func (n *idxNode) finish() NodeInfo {
	inf := NodeInfo{}
	if n.exact != nil {
		inf.Count = 1
		inf.Bytes = recordBytes(*n.exact)
	}
	var kids []Child
	if len(n.children) > 0 {
		bs := make([]byte, 0, len(n.children))
		for b := range n.children {
			bs = append(bs, b)
		}
		sort.Slice(bs, func(i, j int) bool { return bs[i] < bs[j] })
		for _, b := range bs {
			ci := n.children[b].finish()
			inf.Count += ci.Count
			inf.Bytes += ci.Bytes
			kids = append(kids, Child{Byte: b, Info: ci})
		}
	}
	inf.Digest = HashKeyRange(inf.Count, inf.Bytes, n.exact, kids)
	n.info = inf
	return inf
}

func (n *idxNode) childList() []Child {
	out := make([]Child, 0, len(n.children)+1)
	if n.exact != nil {
		out = append(out, Child{Exact: true, Info: NodeInfo{
			Digest: HashKeyRecord(*n.exact), Count: 1, Bytes: recordBytes(*n.exact),
		}})
	}
	bs := make([]byte, 0, len(n.children))
	for b := range n.children {
		bs = append(bs, b)
	}
	sort.Slice(bs, func(i, j int) bool { return bs[i] < bs[j] })
	for _, b := range bs {
		out = append(out, Child{Byte: b, Info: n.children[b].info})
	}
	return out
}

func (n *idxNode) at(prefix []byte) *idxNode {
	for _, b := range prefix {
		if n.children == nil {
			return nil
		}
		next := n.children[b]
		if next == nil {
			return nil
		}
		n = next
	}
	return n
}

// Info 实现 Snapshot。
func (m *MemSnapshot) Info(prefix string) (NodeInfo, error) {
	n := m.root.at([]byte(prefix))
	if n == nil {
		return NodeInfo{}, nil
	}
	return n.info, nil
}

// Children 实现 Snapshot。
func (m *MemSnapshot) Children(prefix string) ([]Child, error) {
	n := m.root.at([]byte(prefix))
	if n == nil {
		return nil, nil
	}
	return n.childList(), nil
}

// Lookup 实现 Snapshot。
func (m *MemSnapshot) Lookup(name string) (Key, bool, error) {
	n := m.root.at([]byte(name))
	if n == nil || n.exact == nil {
		return Key{}, false, nil
	}
	return *n.exact, true, nil
}

// Keys 实现 Snapshot：按键名字典序惰性遍历，不预先生成结果集。
func (m *MemSnapshot) Keys(prefix string) (Iterator, error) {
	n := m.root.at([]byte(prefix))
	if n == nil {
		return emptyIter{}, nil
	}
	return &memIter{stack: []*idxNode{n}}, nil
}

// Read 实现 Snapshot：返回与该记录长度一致的确定性内容。
func (m *MemSnapshot) Read(name string) (io.ReadCloser, int64, error) {
	k, ok, err := m.Lookup(name)
	if err != nil {
		return nil, 0, err
	}
	if !ok || k.Deleted {
		return nil, 0, ErrNotFound
	}
	// 长度以记录中的 Size 为准：摘要种子不足以覆盖时用确定性填充补齐。
	seed := k.Sum[:]
	if int64(len(seed)) > k.Size {
		seed = seed[:k.Size]
	}
	rest := k.Size - int64(len(seed))
	return io.NopCloser(io.MultiReader(bytes.NewReader(seed), io.LimitReader(zeroReader{}, rest))), k.Size, nil
}

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0
	}
	return len(p), nil
}

// memIter 做非递归 DFS，显式栈深度只与键长相关。
type memIter struct {
	stack []*idxNode
}

func (it *memIter) Next() (Key, bool) {
	for len(it.stack) > 0 {
		top := len(it.stack) - 1
		n := it.stack[top]
		it.stack = it.stack[:top]
		// 先压入字节较大的子节点，保证弹出顺序为字典序。
		bs := make([]byte, 0, len(n.children))
		for b := range n.children {
			bs = append(bs, b)
		}
		sort.Slice(bs, func(i, j int) bool { return bs[i] > bs[j] })
		for _, b := range bs {
			it.stack = append(it.stack, n.children[b])
		}
		if n.exact != nil {
			return *n.exact, true
		}
	}
	return Key{}, false
}

type emptyIter struct{}

func (emptyIter) Next() (Key, bool) { return Key{}, false }
