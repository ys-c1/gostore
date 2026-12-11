// Package replicaset 是读写法定人数的最小落地模型。
//
// 写入落到前 W 个副本，读取取后 R 个副本的版本最大值：
// 两侧下标集合 [0,W) 与 [N-R,N) 相交，当且仅当 W+R > N。
// 预检通过后这一不等式恒成立，因此任何一次读到的版本都不低于
// 此前已确认的写版本；预检若放过 W+R == N，两组下标恰好完全不相交，
// 读会稳定返回旧版本。
package replicaset

import (
	"sync"
	"sync/atomic"

	"gostore/internal/quorum"
)

// node 是一个副本，只保存版本号。
type node struct {
	version atomic.Uint64
}

// Cluster 是一组副本。
// cfg 在构造后不再改变，并发读写读取到的配置始终一致。
type Cluster struct {
	cfg   quorum.Config
	nodes []node

	// wmu 串行化写，保证版本按调用顺序落盘。
	wmu sync.Mutex
}

// New 做启动预检并建集群；预检不通过直接返回错误，不产生半初始化状态。
func New(cfg quorum.Config) (*Cluster, error) {
	if err := quorum.Validate(cfg); err != nil {
		return nil, err
	}
	return &Cluster{cfg: cfg, nodes: make([]node, cfg.Nodes)}, nil
}

// Config 返回预检通过的配置，并发调用一致。
func (c *Cluster) Config() quorum.Config { return c.cfg }

// Write 把 version 写到 W 个副本并返回，返回即视为已确认。
// 版本只增不减：同一副本上的旧值不会被更小的版本覆盖。
func (c *Cluster) Write(version uint64) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	for i := 0; i < c.cfg.W; i++ {
		raise(&c.nodes[i].version, version)
	}
}

// Read 从 R 个副本读版本，返回其中最大值。
// 预检保证读集合与任何写集合相交，因此结果不低于已确认的写版本。
func (c *Cluster) Read() uint64 {
	var best uint64
	for i := c.cfg.Nodes - c.cfg.R; i < c.cfg.Nodes; i++ {
		if v := c.nodes[i].version.Load(); v > best {
			best = v
		}
	}
	return best
}

// Versions 返回各副本当前版本，按副本下标排列，供诊断使用。
func (c *Cluster) Versions() []uint64 {
	out := make([]uint64, len(c.nodes))
	for i := range c.nodes {
		out[i] = c.nodes[i].version.Load()
	}
	return out
}

// raise 原子地把 *p 抬到至少 v，已有更大值则保持不动。
func raise(p *atomic.Uint64, v uint64) {
	for {
		cur := p.Load()
		if v <= cur {
			return
		}
		if p.CompareAndSwap(cur, v) {
			return
		}
	}
}
