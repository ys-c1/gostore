package failover

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrNodeUnavailable 表示一次请求失败的原因是节点级不可用
// （进程崩溃、连接拒绝、健康检查失败等），这类失败可以安全地
// 透明重试到备份节点。业务错误（如键不存在）不应包装成该错误。
var ErrNodeUnavailable = errors.New("failover: node unavailable")

// IsNodeFault 判断错误是否为节点级故障（支持 fmt.Errorf %w 包装）。
func IsNodeFault(err error) bool { return errors.Is(err, ErrNodeUnavailable) }

// Request 是被路由的一次请求。事故场景用 ID/Key 标识；
// 生产接入时它可以是任意幂等请求载荷。
type Request struct {
	ID  int64
	Key string
}

// NodeExecutor 在指定节点上执行请求。节点故障时必须返回
// 包裹 ErrNodeUnavailable 的错误；返回 nil 表示成功。
type NodeExecutor func(node int, req Request, atMs int64) error

// RouteState 表示当前流量所在的角色。
type RouteState int

const (
	// RoutePrimary 流量指向主节点。
	RoutePrimary RouteState = iota
	// RouteBackup 已故障切换到备份节点。
	RouteBackup
)

// Transition 记录一次路由角色变化，构成有界的决策轨迹。
type Transition struct {
	AtMs int64      `json:"atMs"`
	Kind string     `json:"kind"` // "failover" | "failback"
	From RouteState `json:"from"`
	To   RouteState `json:"to"`
}

// Counts 是控制器计数与状态的一致快照（在锁内拷贝）。
// 并发观测者拿到的每个快照都是某一时刻的完整一致视图，
// 切换计数只可能单调递增、不会丢失或重复。
type Counts struct {
	ActiveNode       int        `json:"activeNode"`
	State            RouteState `json:"state"`
	Failovers        int64      `json:"failovers"`
	Failbacks        int64      `json:"failbacks"`
	TotalSwitches    int64      `json:"totalSwitches"`
	RequestsServed   int64      `json:"requestsServed"`
	ClientFailures   int64      `json:"clientFailures"`
	AttemptFailures  int64      `json:"attemptFailures"`
	RetriedSuccesses int64      `json:"retriedSuccesses"`
	ProbeFailures    int64      `json:"probeFailures"`
	ProbeSuccesses   int64      `json:"probeSuccesses"`
	FailoverAtMs     int64      `json:"failoverAtMs"`
	FailbackAtMs     int64      `json:"failbackAtMs"`
}

// maxTrail 限制决策轨迹长度，保证常驻内存不随运行时长增长。
const maxTrail = 32

// Controller 是故障切换/切回的生产状态机。
//
// 设计要点（对应事故的三个缺陷）：
//   - 快速检测：连续 FailProbes 个失败信号即切换（默认约 100~200ms），
//     不再使用 10 秒单阈值；
//   - 零客户端失败：Serve 先打当前节点，遇到节点级故障立即在另一个
//     节点上透明重试，只有两个节点都失败才计一次客户端失败；
//   - 迟滞切回：切回要求连续 FailbackProbes 次健康且稳定满
//     FailbackSettleMs，恢复抖动期间保持在备份，最多切回一次；
//   - 并发一致：所有状态迁移与计数都在同一把互斥锁内边触发，
//     观察者通过 Counts 拿到一致快照；
//   - 内存有界：不按请求/探测累积切片，只有定长计数与最多 maxTrail
//     条迁移轨迹，也不为每个请求启动 goroutine。
type Controller struct {
	policy  Policy
	exec    NodeExecutor
	primary int
	backup  int

	mu sync.RWMutex

	state RouteState

	// 主节点健康检测器（流式计数，不保存探测历史）。
	failed        bool
	failSince     int64
	failStreak    int
	healthyStreak int
	healthySince  int64

	failovers        int64
	failbacks        int64
	requestsServed   int64
	clientFailures   int64
	attemptFailures  int64
	retriedSuccesses int64
	probeFailures    int64
	probeSuccesses   int64
	failoverAt       int64
	failbackAt       int64
	trail            []Transition
}

// NewController 构造双节点（primary/backup）控制器。exec 为节点执行器，
// 传 nil 时所有执行都返回节点不可用（仅用于状态机单测）。
func NewController(p Policy, exec NodeExecutor) *Controller {
	p = p.withDefaults()
	if exec == nil {
		exec = func(int, Request, int64) error { return ErrNodeUnavailable }
	}
	return &Controller{
		policy:     p,
		exec:       exec,
		primary:    PrimaryNodeID,
		backup:     BackupNodeID,
		state:      RoutePrimary,
		failoverAt: -1,
		failbackAt: -1,
	}
}

// Policy 返回生效策略（测试/驱动核对用）。
func (c *Controller) Policy() Policy { return c.policy }

// ActiveNode 返回当前承载流量的节点编号。
func (c *Controller) ActiveNode() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.activeNodeLocked()
}

func (c *Controller) activeNodeLocked() int {
	if c.state == RouteBackup {
		return c.backup
	}
	return c.primary
}

// State 返回当前路由角色。
func (c *Controller) State() RouteState {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.state
}

// Counts 返回当前计数与状态的一致快照。
func (c *Controller) Counts() Counts {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return Counts{
		ActiveNode:       c.activeNodeLocked(),
		State:            c.state,
		Failovers:        c.failovers,
		Failbacks:        c.failbacks,
		TotalSwitches:    c.failovers + c.failbacks,
		RequestsServed:   c.requestsServed,
		ClientFailures:   c.clientFailures,
		AttemptFailures:  c.attemptFailures,
		RetriedSuccesses: c.retriedSuccesses,
		ProbeFailures:    c.probeFailures,
		ProbeSuccesses:   c.probeSuccesses,
		FailoverAtMs:     c.failoverAt,
		FailbackAtMs:     c.failbackAt,
	}
}

// Transitions 返回最近的路由迁移轨迹拷贝（按时间升序，最多 maxTrail 条）。
func (c *Controller) Transitions() []Transition {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]Transition, len(c.trail))
	copy(out, c.trail)
	return out
}

func (c *Controller) appendTrailLocked(t Transition) {
	c.trail = append(c.trail, t)
	if len(c.trail) > maxTrail {
		c.trail = c.trail[len(c.trail)-maxTrail:]
	}
}

// ObserveProbe 喂入一次主节点健康探测结果，atMs 为该探测的逻辑时间
// （确定性仿真用虚拟时钟，生产用 time.Now().UnixMilli()）。
// 这是健康驱动的状态迁移入口。
func (c *Controller) ObserveProbe(ok bool, atMs int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ok {
		c.probeSuccesses++
		if c.failed {
			c.failed = false
			c.failStreak = 0
			c.failSince = 0
		}
		if c.healthyStreak == 0 {
			c.healthySince = atMs
		}
		c.healthyStreak++
	} else {
		c.probeFailures++
		if !c.failed {
			c.failed = true
			c.failSince = atMs
		}
		c.failStreak++
		c.healthyStreak = 0
		c.healthySince = 0
	}
	c.evaluateLocked(atMs)
}

// noteDataPlaneFailureLocked 把一次数据面节点失败作为失败信号并入检测器，
// 使请求路径本身也能推动快速切换（不必等下一次探测）。
// 调用方必须持有 c.mu（写锁）。
func (c *Controller) noteDataPlaneFailureLocked(node int, atMs int64) {
	c.attemptFailures++
	// 只有主节点的失败参与主节点故障判定；备份节点失败不改变主备角色。
	if node != c.primary {
		return
	}
	if !c.failed {
		c.failed = true
		c.failSince = atMs
	}
	c.failStreak++
	c.healthyStreak = 0
	c.healthySince = 0
	c.evaluateLocked(atMs)
}

// evaluateLocked 根据当前检测计数执行边触发的角色迁移。
// 所有迁移只在锁内、且仅在角色边界上发生一次，因此并发观测到的
// 切换计数严格一致。
func (c *Controller) evaluateLocked(atMs int64) {
	switch c.state {
	case RoutePrimary:
		if c.failed && c.failStreak >= c.policy.FailProbes &&
			atMs-c.failSince >= c.policy.DetectFloorMs {
			from := c.state
			c.state = RouteBackup
			c.failovers++
			if c.failoverAt < 0 {
				c.failoverAt = atMs
			}
			c.healthyStreak = 0
			c.healthySince = 0
			c.appendTrailLocked(Transition{AtMs: atMs, Kind: "failover", From: from, To: c.state})
		}
	case RouteBackup:
		if !c.failed && c.healthyStreak >= c.policy.FailbackProbes &&
			c.healthySince != 0 && atMs-c.healthySince >= c.policy.FailbackSettleMs {
			from := c.state
			c.state = RoutePrimary
			c.failbacks++
			c.failbackAt = atMs
			c.failStreak = 0
			c.failed = false
			c.failSince = 0
			c.appendTrailLocked(Transition{AtMs: atMs, Kind: "failback", From: from, To: c.state})
		}
	}
}

// alternateNode 返回除 node 外的另一个受管节点（双节点拓扑）。
func (c *Controller) alternateNode(node int) int {
	if node == c.primary {
		return c.backup
	}
	return c.primary
}

// ServeAt 在逻辑时间 atMs 路由并执行一次请求。
//
// 成功路径只打当前活跃节点；若当前节点返回节点级故障且策略允许重试，
// 立即在另一节点重试一次。只有“所有尝试节点都失败”才增加
// ClientFailures 并把错误返回给调用方——这正是验收口径里的
// “失败请求”（客户端可见），被重试吸收的尝试失败只计入 AttemptFailures。
func (c *Controller) ServeAt(req Request, atMs int64) error {
	preferred := c.ActiveNode()

	err := c.exec(preferred, req, atMs)
	if err == nil {
		c.recordServed()
		return nil
	}
	if !IsNodeFault(err) || !c.policy.RetryOnNodeFailure {
		c.recordClientFailure()
		return err
	}

	// 节点级故障：把信号并入状态机（可能在此完成切换），然后透明重试。
	c.mu.Lock()
	c.noteDataPlaneFailureLocked(preferred, atMs)
	alt := c.alternateNode(preferred)
	c.mu.Unlock()

	err = c.exec(alt, req, atMs)
	if err == nil {
		c.recordRetriedSuccess()
		return nil
	}

	// 重试仍失败（无论节点故障还是业务错误）都计一次客户端可见失败；
	// 节点故障同时并入检测器。
	c.mu.Lock()
	if IsNodeFault(err) {
		c.noteDataPlaneFailureLocked(alt, atMs)
	}
	c.clientFailures++
	c.mu.Unlock()
	return err
}

// Serve 使用真实墙钟时间作为逻辑时间，供生产代码与实时演练使用。
func (c *Controller) Serve(req Request) error {
	return c.ServeAt(req, time.Now().UnixMilli())
}

func (c *Controller) recordServed() {
	c.mu.Lock()
	c.requestsServed++
	c.mu.Unlock()
}

func (c *Controller) recordClientFailure() {
	c.mu.Lock()
	c.clientFailures++
	c.mu.Unlock()
}

func (c *Controller) recordRetriedSuccess() {
	c.mu.Lock()
	c.retriedSuccesses++
	c.requestsServed++
	c.mu.Unlock()
}

// ProbeFunc 执行一次主节点健康探测，返回是否健康。
type ProbeFunc func(ctx context.Context) bool

// ProbeLoop 以 interval 为周期持续探测主节点并喂入控制器，
// 直到 ctx 取消。启动时立即探测一次，缩短首个故障信号的等待。
// 它只启动一个 goroutine，停止后不会泄漏。
func (c *Controller) ProbeLoop(ctx context.Context, interval time.Duration, probe ProbeFunc) {
	if interval <= 0 {
		interval = 100 * time.Millisecond
	}
	probeOnce := func() {
		ok := probe(ctx)
		c.ObserveProbe(ok, time.Now().UnixMilli())
	}
	probeOnce()
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			probeOnce()
		}
	}
}
