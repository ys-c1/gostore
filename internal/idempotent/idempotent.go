// Package idempotent 做幂等提交与重复请求识别。
package idempotent

// Store 记录已提交请求。
type Store struct {
	seen map[string]int
}

// New 建存储。
func New() *Store { return &Store{seen: map[string]int{}} }

// Submit 提交请求，重复返回首次结果与 true。
func (s *Store) Submit(key string, apply func() int) (int, bool) {
	if v, ok := s.seen[key]; ok {
		return v, true
	}
	v := apply()
	s.seen[key] = v
	return v, false
}

// Count 返回已提交数。
func (s *Store) Count() int { return len(s.seen) }
