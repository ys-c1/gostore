package leaseread

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// lrKey 生成事故场景使用的键名（三位序号，便于日志与断言）。
func lrKey(i int) string { return fmt.Sprintf("key-%03d", i) }

// sourceRec 是权威源里的一条记录。
type sourceRec struct {
	value   string
	version int64
	deleted bool
}

// memSource 是并发安全的内存权威存储，模拟已应用删除的副本状态机。
type memSource struct {
	mu    sync.Mutex
	recs  map[string]sourceRec
	calls atomic.Int64
}

func newMemSource() *memSource {
	return &memSource{recs: make(map[string]sourceRec)}
}

// Put 写入/覆盖一条 live 记录。
func (s *memSource) Put(key, value string, version int64) {
	s.mu.Lock()
	s.recs[key] = sourceRec{value: value, version: version}
	s.mu.Unlock()
}

// Delete 在权威侧登记删除（墓碑版本）。
func (s *memSource) Delete(key string, version int64) {
	s.mu.Lock()
	s.recs[key] = sourceRec{deleted: true, version: version}
	s.mu.Unlock()
}

// Load 实现 Source；键不存在按权威侧已删除处理。
func (s *memSource) Load(key string) (string, int64, bool, error) {
	s.calls.Add(1)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.recs[key]
	if !ok {
		return "", 0, true, nil
	}
	return rec.value, rec.version, rec.deleted, nil
}

// CallCount 返回 Load 被调用的次数。
func (s *memSource) CallCount() int64 { return s.calls.Load() }
