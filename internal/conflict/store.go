// Package conflict 的并发收敛存储。
//
// Store 是按键的“最后写赢”寄存器集合：每次 Put 用 Resolve 把到来的
// 版本与已存版本归并，归并是全序且可交换的，因此不同副本无论以何种
// 顺序接收同一批版本，最终都会收敛到同一个值。Get/Snapshot 返回副本，
// 调用方无法修改内部状态。
//
// 所有方法并发安全。容量可设上限：达到上限后新键的 Put 被拒绝并计数，
// 已存在的键仍可继续归并，避免内存无界增长。
package conflict

import "sync"

// Store 是按键收敛的版本存储。
type Store struct {
	mu       sync.RWMutex
	versions map[string]Version
	maxKeys  int
	rejected int64
	applied  int64
}

// NewStore 返回不限制键数的存储。
func NewStore() *Store {
	return &Store{versions: map[string]Version{}}
}

// NewBoundedStore 返回最多容纳 maxKeys 个键的存储；maxKeys <= 0 表示不限。
func NewBoundedStore(maxKeys int) *Store {
	return &Store{versions: map[string]Version{}, maxKeys: maxKeys}
}

// Put 把 v 归并到 key 上，返回归并后的胜出者。
// 第二个返回值表示 v 是否被该存储接纳：容量已满且 key 是新键时为 false，
// 此时返回 v 本身且不写入。已有键的归并永远接纳（不增加键数）。
func (s *Store) Put(v Version) (Version, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.versions[v.Key]
	if !ok {
		if s.maxKeys > 0 && len(s.versions) >= s.maxKeys {
			s.rejected++
			return v, false
		}
		s.versions[v.Key] = v
		s.applied++
		return v, true
	}
	w := Resolve(cur, v)
	if w != cur {
		s.versions[v.Key] = w
		s.applied++
	}
	return w, true
}

// Get 返回 key 当前胜出的版本。
func (s *Store) Get(key string) (Version, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.versions[key]
	return v, ok
}

// Snapshot 返回所有键当前胜出版本的副本。
func (s *Store) Snapshot() map[string]Version {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]Version, len(s.versions))
	for k, v := range s.versions {
		out[k] = v
	}
	return out
}

// Len 返回已存储的键数。
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.versions)
}

// Rejected 返回因容量上限被拒绝的新键次数。
func (s *Store) Rejected() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.rejected
}

// Applied 返回成功写入/更新的次数。
func (s *Store) Applied() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.applied
}
