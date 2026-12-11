// Package failback 做分片主节点抖动后的故障切换与确定性回流。
//
// 背景：无状态的亲和函数在主节点短暂不可用后把请求改投备节点，但主节点恢复
// 后没有任何机制把流量切回去，粘性永久压在备节点上，导致两边负载倾斜。本包
// 用一个有状态的状态机解决：
//
//   - 主节点连续 failThreshold 次探测失败才判定不可用（抑制 3 秒级抖动的误判窗口可控）；
//   - 不可用期间全部改投备节点，亲和结果对并发请求保持一致；
//   - 主节点连续 successThreshold 次探测成功即恢复，下一次 Pick 确定性回到主节点，
//     不做概率切换、不等待负载均衡器收敛；
//   - 主节点持续不可用时稳定停留在备节点，判定次数不回退，边界不退化。
//
// 所有状态由单一互斥锁保护，Pick 只读状态并做 O(1) 判定，无堆分配，满足
// 亚 0.05ms 的回退判定预算与常驻内存上限。
package failback

import (
	"sync"
	"sync/atomic"
	"time"
)

// State 是路由视角下的节点状态。
type State int

const (
	// StateHealthy 健康，可承接亲和流量。
	StateHealthy State = iota
	// StateUnhealthy 不可用，流量应切到对端。
	StateUnhealthy
)

func (s State) String() string {
	if s == StateUnhealthy {
		return "unhealthy"
	}
	return "healthy"
}

// Config 是路由器配置。零值不可用，请用 DefaultConfig 后按需覆盖。
type Config struct {
	// FailThreshold 连续探测失败多少次判定节点不可用，必须 > 0。
	FailThreshold int
	// SuccessThreshold 节点恢复需连续探测成功多少次，必须 > 0。
	SuccessThreshold int
	// History 每个节点保留的探测历史条数（环形、定长），必须 >= 两个阈值。
	History int
}

// DefaultConfig 是面向秒级抖动的保守默认值：3 次失败切换、2 次成功回流。
func DefaultConfig() Config {
	return Config{FailThreshold: 3, SuccessThreshold: 2, History: 8}
}

func (c Config) valid() bool {
	return c.FailThreshold > 0 && c.SuccessThreshold > 0 &&
		c.History >= c.FailThreshold && c.History >= c.SuccessThreshold
}

// Probe 是一次健康探测结果。
type Probe struct {
	OK      bool
	At      time.Time
	nodeIdx int
}

// node 是单个节点的健康状态机。判定完全由连续成功/失败计数驱动，确定性、无随机。
type node struct {
	state     State
	consecF   int // 当前连续失败次数
	consecS   int // 当前连续成功次数
	hist      []Probe
	histHead  int // 下一个写入位
	histCount int
}

func newNode(h int) node {
	return node{state: StateHealthy, hist: make([]Probe, h)}
}

// record 录入一次探测并推进状态机，返回状态是否发生翻转。
func (n *node) record(ok bool, at time.Time, failTh, succTh int) (flipped bool) {
	p := Probe{OK: ok, At: at}
	n.hist[n.histHead] = p
	n.histHead = (n.histHead + 1) % len(n.hist)
	if n.histCount < len(n.hist) {
		n.histCount++
	}

	prev := n.state
	if ok {
		n.consecF = 0
		n.consecS++
		if n.state == StateUnhealthy && n.consecS >= succTh {
			n.state = StateHealthy
			n.consecS = 0
		}
	} else {
		n.consecS = 0
		n.consecF++
		if n.state == StateHealthy && n.consecF >= failTh {
			n.state = StateUnhealthy
			n.consecF = 0
		}
	}
	return prev != n.state
}

// history 返回时间顺序的探测历史（旧 -> 新），长度不超过 Config.History。
func (n *node) history() []Probe {
	out := make([]Probe, 0, n.histCount)
	start := (n.histHead - n.histCount + len(n.hist)) % len(n.hist)
	for i := 0; i < n.histCount; i++ {
		out = append(out, n.hist[(start+i)%len(n.hist)])
	}
	return out
}

// Router 是单个分片（主/备一对节点）的亲和路由器，并发安全。
type Router struct {
	mu       sync.RWMutex
	cfg      Config
	primary  int
	backup   int
	primaryN node
	backupN  node

	// 观测计数：每次 Pick 实际选中节点的次数，用于回流率与负载偏差核算。
	// 用原子计数保证 Pick 全程只持读锁、无写锁竞争。
	picksPrimary atomic.Int64
	picksBackup  atomic.Int64
}

// NewRouter 创建路由器。primary、backup 为节点标识且不能相同；配置非法返回错误。
func NewRouter(primary, backup int, cfg Config) (*Router, error) {
	if primary == backup {
		return nil, errSameNode
	}
	if !cfg.valid() {
		return nil, errBadConfig
	}
	return &Router{
		cfg:      cfg,
		primary:  primary,
		backup:   backup,
		primaryN: newNode(cfg.History),
		backupN:  newNode(cfg.History),
	}, nil
}

// RecordPrimary / RecordBackup 录入对应节点的一次探测结果，返回状态是否翻转。
func (r *Router) RecordPrimary(ok bool, at time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.primaryN.record(ok, at, r.cfg.FailThreshold, r.cfg.SuccessThreshold)
}

func (r *Router) RecordBackup(ok bool, at time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.backupN.record(ok, at, r.cfg.FailThreshold, r.cfg.SuccessThreshold)
}

// PrimaryState / BackupState 返回节点当前状态。
func (r *Router) PrimaryState() State {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.primaryN.state
}

func (r *Router) BackupState() State {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.backupN.state
}

// PrimaryID / BackupID 返回节点标识。
func (r *Router) PrimaryID() int { return r.primary }
func (r *Router) BackupID() int  { return r.backup }

// Pick 返回本次请求应发往的节点，规则确定性且无分配：
//
//  1. 主健康 -> 主（恢复后立即、100% 回流，不存在粘性滞留）；
//  2. 主不可用、备健康 -> 备；
//  3. 两者都不可用 -> 主（保持归属，避免在两个坏节点间来回漂移，等待主恢复）。
func (r *Router) Pick() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	switch {
	case r.primaryN.state == StateHealthy:
		r.picksPrimary.Add(1)
		return r.primary
	case r.backupN.state == StateHealthy:
		r.picksBackup.Add(1)
		return r.backup
	default:
		r.picksPrimary.Add(1)
		return r.primary
	}
}

// PrimaryPicks / BackupPicks 返回观测到的选路计数，用于验收口径核算。
func (r *Router) PrimaryPicks() int64 {
	return r.picksPrimary.Load()
}

func (r *Router) BackupPicks() int64 {
	return r.picksBackup.Load()
}

// ResetCounters 清零选路观测计数，用于开启新的度量窗口（如恢复后回流率统计）。
func (r *Router) ResetCounters() {
	r.picksPrimary.Store(0)
	r.picksBackup.Store(0)
}

// History 返回某节点时间顺序的探测历史快照；未知节点返回 nil。
func (r *Router) History(node int) []Probe {
	r.mu.RLock()
	defer r.mu.RUnlock()
	switch node {
	case r.primary:
		return r.primaryN.history()
	case r.backup:
		return r.backupN.history()
	default:
		return nil
	}
}

// ReflowRatio 返回观测窗口内主节点承接请求的比例，区间 [0,1]；无请求时为 0。
// 验收口径：主节点恢复后的窗口该值应 >= 0.9。
func (r *Router) ReflowRatio() float64 {
	pp, bp := r.picksPrimary.Load(), r.picksBackup.Load()
	total := pp + bp
	if total == 0 {
		return 0
	}
	return float64(pp) / float64(total)
}

// LoadDeviation 返回两节点负载相对均衡值的偏差比例，区间 [0,1]。
// 公式：|a-b| / (a+b)；无流量时为 0。对称双分片部署下该值即整体负载偏差。
func LoadDeviation(picksA, picksB int64) float64 {
	total := picksA + picksB
	if total == 0 {
		return 0
	}
	d := picksA - picksB
	if d < 0 {
		d = -d
	}
	return float64(d) / float64(total)
}
