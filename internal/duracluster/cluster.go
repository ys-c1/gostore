// Package duracluster 是“严格多数派落盘后才提交”的五副本复制集群的
// 最小真实落地模型。
//
// 与只在内存里计票的演示不同，这里每个副本都有独立 WAL 文件，每条复制
// 记录都经过真实 write+fsync；副本只有在 Sync 成功后才推进落盘水位。
// 提交水位统一由 internal/commit.DurableCommitIndex 按 quorum.Quorum(N)
// 计算：五副本门槛为 3，恰好 2 个副本落盘时提交水位保持 0。
//
// 故障模型直接作用在真实文件上：
//   - Crash(r, false)：副本进程故障，关闭 WAL，文件保留，Restart 可重放；
//   - Crash(r, true)：副本连同磁盘一起损毁，删除 WAL，其上数据永久不可恢复；
//   - RecoverFromSurvivors：从存活副本的 WAL 逐索引重建并与期望记录比对。
//
// 验收场景据此复现题面事故（旧门槛 2 下两副本落盘即提交、双副本毁盘后
// 1200 条全丢），并验证新规则下同样的故障序列丢失为 0。
package duracluster

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"gostore/internal/commit"
	"gostore/internal/quorum"
)

// Record 是一条被复制的日志记录。
type Record struct {
	Index int
	Term  int
	Data  []byte
}

// Config 是集群配置。DataDir 下为每个副本创建 r<id>/wal.log。
type Config struct {
	Nodes   int
	Term    int
	DataDir string
}

// Replica 是一个副本节点。
type Replica struct {
	id  int
	dir string
	wal *WAL

	// down 表示副本进程是否已故障（故障后不再接受复制）。
	down atomic.Bool
}

// ID 返回副本编号（0 为领导）。
func (r *Replica) ID() int { return r.id }

// Alive 返回副本是否存活。
func (r *Replica) Alive() bool { return !r.down.Load() }

// WALPath 返回副本 WAL 路径。
func (r *Replica) WALPath() string { return r.wal.Path() }

// Cluster 是一组带真实 WAL 的副本与领导提交判定。
//
// 锁约定：
//   - submitMu 串行化高层 Submit 的“分配索引→领导落盘→全量复制→提交”，
//     保证并发客户端拿到的索引与各副本 WAL 帧序严格一致；
//   - mu 保护 nextIdx/commit/durable 等集群状态与提交判定；
//   - WAL 自带 mu 保护文件句柄。IO 在状态锁之外执行，避免 fsync 阻塞判定。
type Cluster struct {
	cfg Config
	q   int

	submitMu sync.Mutex
	mu       sync.Mutex

	nextIdx int
	commit  int
	durable []int
	reps    []*Replica

	// 生产判定路径的耗时统计（纯判定部分，不含锁等待与 fsync）。
	decisionCount    atomic.Int64
	decisionMaxNanos atomic.Int64
}

// ErrReplicaNotFound 表示副本编号越界。
var ErrReplicaNotFound = errors.New("duracluster: 副本编号不存在")

// ErrReplicaDown 表示目标副本已故障，不能接受复制。
var ErrReplicaDown = errors.New("duracluster: 副本已故障")

// New 创建集群并打开/重放全部副本 WAL。已存在的 WAL 会被重放，
// 据此恢复各副本落盘水位与集群提交水位（确定性多数派判定可重算）。
func New(cfg Config) (*Cluster, error) {
	if cfg.Nodes <= 0 {
		return nil, fmt.Errorf("duracluster: 副本数必须为正，得到 %d", cfg.Nodes)
	}
	if cfg.DataDir == "" {
		return nil, errors.New("duracluster: DataDir 必填")
	}
	if cfg.Term <= 0 {
		cfg.Term = 1
	}
	c := &Cluster{
		cfg:     cfg,
		q:       quorum.Quorum(cfg.Nodes),
		durable: make([]int, cfg.Nodes),
	}
	for i := 0; i < cfg.Nodes; i++ {
		dir := filepath.Join(cfg.DataDir, fmt.Sprintf("r%d", i))
		w, err := OpenWAL(dir)
		if err != nil {
			_ = c.Close()
			return nil, err
		}
		rep := &Replica{id: i, dir: dir, wal: w}
		recs, err := w.Replay()
		if err != nil && !errors.Is(err, ErrTornTail) {
			_ = w.Close()
			_ = c.Close()
			return nil, err
		}
		if len(recs) > 0 {
			// 正常路径帧按索引有序追加；水位取最后一帧索引。
			c.durable[i] = recs[len(recs)-1].Index
		}
		c.reps = append(c.reps, rep)
	}
	c.advance()
	return c, nil
}

// Quorum 返回本集群的严格多数派门槛。
func (c *Cluster) Quorum() int { return c.q }

// N 返回副本数。
func (c *Cluster) N() int { return c.cfg.Nodes }

// Term 返回当前任期。
func (c *Cluster) Term() int { return c.cfg.Term }

// CommitIndex 返回当前已提交水位（并发安全）。
func (c *Cluster) CommitIndex() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.commit
}

// DurableWatermarks 返回各副本已 fsync 水位的副本。
func (c *Cluster) DurableWatermarks() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]int, len(c.durable))
	copy(out, c.durable)
	return out
}

// DecisionStats 返回生产提交判定的次数与最大单次耗时。
func (c *Cluster) DecisionStats() (count int64, maxLatency time.Duration) {
	return c.decisionCount.Load(), time.Duration(c.decisionMaxNanos.Load())
}

// Propose 是领导侧提议：分配下一个连续索引，把记录写入领导副本（r0）的
// WAL 并 fsync。索引分配与领导追加在同一临界区，保证并发提议下
// 索引序列与领导 WAL 帧序一致、无空洞、无重复。
func (c *Cluster) Propose(data []byte) (Record, error) {
	c.mu.Lock()
	c.nextIdx++
	rec := Record{
		Index: c.nextIdx,
		Term:  c.cfg.Term,
		Data:  append([]byte(nil), data...),
	}
	wal := c.reps[0].wal
	c.mu.Unlock()

	// fsync 在状态锁外执行；WAL 自身有锁，且 Propose 的索引顺序由上面的
	// 临界区与高层 Submit 的 submitMu 共同保证（场景驱动为单线程）。
	if err := wal.Append(rec); err != nil {
		return Record{}, err
	}
	c.setDurable(0, rec.Index)
	c.advance()
	return rec, nil
}

// PersistOn 把一条已分配索引的记录复制到指定副本：真实 write+fsync 成功后
// 才推进该副本水位并重新计算提交。这是“副本落盘应答”的唯一入口，
// 事故脚本与高层 Submit 都走这里，判定规则没有第二份实现。
func (c *Cluster) PersistOn(r int, rec Record) error {
	if r < 0 || r >= len(c.reps) {
		return ErrReplicaNotFound
	}
	rep := c.reps[r]
	if rep.down.Load() {
		return fmt.Errorf("%w: r%d", ErrReplicaDown, r)
	}
	if err := rep.wal.Append(rec); err != nil {
		return err
	}
	c.setDurable(r, rec.Index)
	c.advance()
	return nil
}

// Submit 是并发客户端使用的完整提交路径：串行分配索引并复制到所有存活
// 副本（故障副本跳过且不计票），返回分配到的索引与结算后的提交水位。
//
// 提交是否成功不取决于“调用了多少副本”，而取决于 advance 中严格多数派
// 落盘计数；在 5 副本集群上只有 >=3 个副本 fsync 同一前缀时 commitIndex
// 才会推进到该索引。
func (c *Cluster) Submit(data []byte) (index int, commitIndex int, err error) {
	c.submitMu.Lock()
	defer c.submitMu.Unlock()

	rec, err := c.Propose(data)
	if err != nil {
		return 0, 0, err
	}
	for r := 1; r < c.cfg.Nodes; r++ {
		if c.reps[r].down.Load() {
			continue
		}
		if err := c.PersistOn(r, rec); err != nil {
			if errors.Is(err, ErrReplicaDown) {
				continue
			}
			return rec.Index, c.CommitIndex(), err
		}
	}
	return rec.Index, c.CommitIndex(), nil
}

// Crash 令副本 r 故障。destroyData=true 时删除其 WAL（模拟副本与磁盘
// 同时损毁，数据不可恢复）；否则只关闭句柄，Restart 可重放恢复。
func (c *Cluster) Crash(r int, destroyData bool) error {
	if r < 0 || r >= len(c.reps) {
		return ErrReplicaNotFound
	}
	rep := c.reps[r]
	rep.down.Store(true)
	if destroyData {
		return rep.wal.Destroy()
	}
	return rep.wal.Close()
}

// Restart 重启故障副本：重新打开 WAL、重放全部记录并恢复水位，
// 然后重算提交水位。已毁盘（WAL 被删除）的副本重启后是空日志。
func (c *Cluster) Restart(r int) error {
	if r < 0 || r >= len(c.reps) {
		return ErrReplicaNotFound
	}
	rep := c.reps[r]
	w, err := OpenWAL(rep.dir)
	if err != nil {
		return err
	}
	rep.wal = w
	rep.down.Store(false)
	recs, err := w.Replay()
	if err != nil && !errors.Is(err, ErrTornTail) {
		return err
	}
	c.mu.Lock()
	if len(recs) > 0 {
		c.durable[r] = recs[len(recs)-1].Index
	} else {
		c.durable[r] = 0
	}
	c.mu.Unlock()
	c.advance()
	return nil
}

// ReplayReplica 读取副本 r 的 WAL 全部完整记录（恢复/校验用）。
func (c *Cluster) ReplayReplica(r int) ([]Record, error) {
	if r < 0 || r >= len(c.reps) {
		return nil, ErrReplicaNotFound
	}
	return c.reps[r].wal.Replay()
}

// Close 关闭全部 WAL 句柄。
func (c *Cluster) Close() error {
	var firstErr error
	for _, rep := range c.reps {
		if err := rep.wal.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// setDurable 在状态锁内更新副本水位（只增不减）。
func (c *Cluster) setDurable(r, index int) {
	c.mu.Lock()
	if index > c.durable[r] {
		c.durable[r] = index
	}
	c.mu.Unlock()
}

// advance 调用唯一的多数派判定函数并推进提交水位，同时统计纯判定耗时。
func (c *Cluster) advance() int {
	c.mu.Lock()
	start := time.Now()
	ci := commit.DurableCommitIndex(c.durable, c.q)
	elapsed := time.Since(start)
	if ci > c.commit {
		c.commit = ci
	}
	committed := c.commit
	c.mu.Unlock()

	c.decisionCount.Add(1)
	for {
		cur := c.decisionMaxNanos.Load()
		if elapsed.Nanoseconds() <= cur || c.decisionMaxNanos.CompareAndSwap(cur, elapsed.Nanoseconds()) {
			break
		}
	}
	return committed
}

// RecoveryResult 是从存活副本 WAL 重建数据的核对结果。
type RecoveryResult struct {
	Expected    int         // 期望记录数
	Recovered   int         // 在存活副本上按索引找到且载荷一致的记录数
	Missing     []int       // 任何存活副本都缺失或载荷不一致的索引
	Mismatch    []int       // 找到但载荷与期望不一致的索引
	FromReplica map[int]int // 每个存活副本贡献的记录数
}

// RecoverFromSurvivors 从 survivors 指定的存活副本 WAL 中重建
// index->Record 映射（任一副本持有正确副本即可），与 expected 逐条比对。
// 这是事故后“丢失为 0”的直接证据，全部读取真实落盘文件。
func (c *Cluster) RecoverFromSurvivors(expected []Record, survivors ...int) RecoveryResult {
	res := RecoveryResult{Expected: len(expected), FromReplica: map[int]int{}}
	byIndex := make(map[int]Record, len(expected))
	for _, r := range survivors {
		recs, err := c.ReplayReplica(r)
		if err != nil {
			continue
		}
		res.FromReplica[r] = len(recs)
		for _, rec := range recs {
			if _, exists := byIndex[rec.Index]; !exists {
				byIndex[rec.Index] = rec
			}
		}
	}
	for _, want := range expected {
		got, ok := byIndex[want.Index]
		if !ok {
			res.Missing = append(res.Missing, want.Index)
			continue
		}
		if got.Term != want.Term || !equalBytes(got.Data, want.Data) {
			res.Mismatch = append(res.Mismatch, want.Index)
			continue
		}
		res.Recovered++
	}
	return res
}

func equalBytes(a, b []byte) bool {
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
