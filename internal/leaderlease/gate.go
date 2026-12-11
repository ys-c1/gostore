package leaderlease

import (
	"context"
	"errors"
	"sync"
	"time"
)

// 写准入判定的三类拒绝原因。调用方用 errors.Is 分类，
// 验收门禁据此精确统计“过期拒绝 / 任期栅栏拒绝 / 无租约”。
var (
	// ErrNoLease 闸门从未被授予租约，或租约已被显式撤销。
	ErrNoLease = errors.New("leaderlease: gate has no active lease")
	// ErrLeaseExpired 判定时刻已到达/越过租约到期点（now >= UntilMS）。
	ErrLeaseExpired = errors.New("leaderlease: lease expired at or before the checked time")
	// ErrFenced 本领导已被更高任期的新领导栅栏（fencing），即使其租约尚未到期也不得写。
	ErrFenced = errors.New("leaderlease: leadership fenced by a newer term")
	// ErrRenewExpired 试图续约一份已经过期的租约；过期领导必须重新选举，不能自续。
	ErrRenewExpired = errors.New("leaderlease: cannot renew an expired lease")
)

// Snapshot 是闸门在某一时刻的一致只读视图。所有字段在 Gate 互斥锁内
// 一次性拷贝，并发观察者不会读到撕裂的租约状态。
type Snapshot struct {
	LeaderID      int
	Term          int64
	UntilMS       int64
	NowMS         int64
	Active        bool
	Valid         bool
	Expired       bool
	Fenced        bool
	Renewals      int
	Checks        int64
	Accepted      int64
	RejExpired    int64
	RejFenced     int64
	RejNoLease    int64
	DetectLatency time.Duration
}

// Gate 是单个领导身份的权威租约写闸门。
//
// 修复前的骨架只有一个不可变 Lease 值和一个纯函数 Valid：写路径若不
// 在每次写入时调用它，旧领导就能在租约过期 8 秒后继续写（题面事故）。
// Gate 把“当前租约状态 + 任期栅栏 + 写准入判定 + 到期事件”收敛到同一把
// 锁后：
//
//   - 每次写都必须经过 Admit/Commit，在临界区内按严格边界
//     nowMS < UntilMS 判定（恰好在到期点即过期，与骨架 Valid 语义一致）；
//   - 新领导选出后调用 StepDown 安装更高任期栅栏，旧闸门在租约仍有效时
//     也会被 ErrFenced 拒绝（fencing token 防御）；
//   - WatchExpiry 在到期点由定时器精确唤醒并锁存过期事件，检测延迟为
//     调度量级（远小于 100ms 门禁），不依赖粗轮询。
//
// Gate 的零值不可用，请用 NewGate 构造。
type Gate struct {
	clock    Clock
	mu       sync.Mutex
	leaderID int

	term     int64
	until    int64
	active   bool
	expired  bool
	fenced   bool
	renewals int

	expireCh chan struct{} // 租约到期锁存后关闭，仅关闭一次
	fenceCh  chan struct{} // StepDown 栅栏后关闭，仅关闭一次

	deadlineReal  time.Time     // Grant 时按真实时间记录的到期点，用于检测延迟量化
	detectLatency time.Duration // 到期检测器首次锁存耗时

	checks     int64
	accepted   int64
	rejExpired int64
	rejFenced  int64
	rejNone    int64
}

// NewGate 创建绑定到 leaderID 的闸门；clock 为 nil 时使用 SystemClock。
func NewGate(leaderID int, clock Clock) *Gate {
	if clock == nil {
		clock = SystemClock{}
	}
	return &Gate{
		clock:    clock,
		leaderID: leaderID,
		expireCh: make(chan struct{}),
		fenceCh:  make(chan struct{}),
	}
}

// LeaderID 返回闸门绑定的领导编号。
func (g *Gate) LeaderID() int { return g.leaderID }

// Clock 返回闸门使用的时钟。
func (g *Gate) Clock() Clock { return g.clock }

// NowMS 读取闸门时钟的当前毫秒时间。
func (g *Gate) NowMS() int64 { return g.clock.NowMS() }

// Grant 在赢得选举后安装一份新租约。nowMS 为授约时刻，ttlMS 为租期；
// 与骨架 Renew 一致，ttlMS <= 0 返回空租约并使闸门处于无租约状态。
// 每次 Grant 都会重置过期/栅栏锁存与事件通道，代表一个新的领导任期周期。
func (g *Gate) Grant(term int64, nowMS, ttlMS int64) Lease {
	g.mu.Lock()
	defer g.mu.Unlock()
	if ttlMS <= 0 {
		g.active = false
		g.until = 0
		g.expired = false
		g.fenced = false
		g.expireCh = make(chan struct{})
		g.fenceCh = make(chan struct{})
		return Lease{}
	}
	g.term = term
	g.until = nowMS + ttlMS
	g.active = true
	g.expired = false
	g.fenced = false
	g.renewals = 0
	g.expireCh = make(chan struct{})
	g.fenceCh = make(chan struct{})
	g.deadlineReal = time.Now().Add(time.Duration(ttlMS) * time.Millisecond)
	g.detectLatency = 0
	return Lease{UntilMS: int(g.until), Renewed: 1}
}

// Term 返回当前任期（加锁读取）。
func (g *Gate) Term() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.term
}

// UntilMS 返回当前到期毫秒（加锁读取）。
func (g *Gate) UntilMS() int64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.until
}

// Renew 在租约有效期内续约，返回新的租约值。过期租约不可续约
// （必须重新走选举），被栅栏的闸门不可续约。
func (g *Gate) Renew(nowMS, ttlMS int64) (Lease, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.active {
		g.rejNone++
		return Lease{}, ErrNoLease
	}
	if g.fenced {
		g.rejFenced++
		return Lease{}, ErrFenced
	}
	if nowMS >= g.until {
		g.rejExpired++
		g.latchExpiredLocked()
		return Lease{}, ErrRenewExpired
	}
	if ttlMS <= 0 {
		return Lease{}, nil
	}
	g.until = nowMS + ttlMS
	g.renewals++
	g.deadlineReal = time.Now().Add(time.Duration(ttlMS) * time.Millisecond)
	return Lease{UntilMS: int(g.until), Renewed: g.renewals + 1}, nil
}

// StepDown 安装更高任期栅栏：新领导已选出时调用。此后即使本闸门的租约
// 按时钟仍未到期，所有写准入都返回 ErrFenced。重复/更低任期的调用幂等。
func (g *Gate) StepDown(newTerm int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if newTerm > g.term {
		g.term = newTerm
	}
	if !g.fenced {
		g.fenced = true
		close(g.fenceCh)
	}
}

// Expired 返回租约到期事件通道：到期锁存后关闭（每次 Grant 重置）。
func (g *Gate) Expired() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.expireCh
}

// Fenced 返回任期栅栏事件通道：StepDown 后关闭（每次 Grant 重置）。
func (g *Gate) Fenced() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.fenceCh
}

// ValidAt 报告给定时刻租约是否有效，边界语义与骨架 Lease.Valid 完全一致：
// nowMS < UntilMS 有效；nowMS == UntilMS 即过期。
func (g *Gate) ValidAt(nowMS int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.active && !g.fenced && nowMS < g.until
}

// Admit 执行一次纯写准入判定并更新计数。它是写路径的强制入口：
// 返回 nil 才允许把记录落入共享日志。
func (g *Gate) Admit(nowMS int64) error {
	g.mu.Lock()
	err := g.authorizeLocked(nowMS)
	if err == nil {
		g.accepted++
	}
	g.mu.Unlock()
	return err
}

// Commit 在闸门临界区内完成“租约判定 + 提交回调”，使准入决策与日志
// 线性化点成为同一个不可分割的关键段，消除判定与落盘之间的 TOCTOU 窗口。
// commit 通常是 Log.Append；它在持锁期间执行，因此同一闸门的写严格串行。
func (g *Gate) Commit(nowMS int64, commit func() (int64, error)) (int64, error) {
	g.mu.Lock()
	if err := g.authorizeLocked(nowMS); err != nil {
		g.mu.Unlock()
		return 0, err
	}
	seq, err := commit()
	if err != nil {
		g.mu.Unlock()
		return 0, err
	}
	g.accepted++
	g.mu.Unlock()
	return seq, nil
}

// authorizeLocked 必须在持有 g.mu 时调用。判定顺序刻意把“租约过期”
// 放在最前：题面事故的首要口径是过期即拒写；任期栅栏是独立的纵深防御。
func (g *Gate) authorizeLocked(nowMS int64) error {
	g.checks++
	if !g.active {
		g.rejNone++
		return ErrNoLease
	}
	if nowMS >= g.until {
		g.rejExpired++
		g.latchExpiredLocked()
		return ErrLeaseExpired
	}
	if g.fenced {
		g.rejFenced++
		return ErrFenced
	}
	return nil
}

// latchExpiredLocked 锁存到期并关闭事件通道（幂等）。
func (g *Gate) latchExpiredLocked() {
	if g.expired {
		return
	}
	g.expired = true
	close(g.expireCh)
}

// Evaluate 由到期检测器调用：若时钟已到/越过到期点则锁存过期，
// 并记录相对 Grant 时真实到期点的检测延迟。返回闸门是否已处于过期锁存状态。
func (g *Gate) Evaluate(nowMS int64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.active && !g.expired && nowMS >= g.until {
		g.latchExpiredLocked()
		if !g.deadlineReal.IsZero() {
			g.detectLatency = time.Since(g.deadlineReal)
		}
	}
	return g.expired
}

// DetectionLatency 返回到期检测器首次锁存距 Grant 记录的真实到期点的耗时；
// 未发生锁存时返回 0。量化门禁据此核对 100ms 检测延迟上限。
func (g *Gate) DetectionLatency() time.Duration {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.detectLatency
}

// Snapshot 返回闸门的一致状态快照。
func (g *Gate) Snapshot() Snapshot {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.clock.NowMS()
	expired := g.expired || (g.active && now >= g.until)
	return Snapshot{
		LeaderID:      g.leaderID,
		Term:          g.term,
		UntilMS:       g.until,
		NowMS:         now,
		Active:        g.active,
		Valid:         g.active && !g.fenced && now < g.until,
		Expired:       expired,
		Fenced:        g.fenced,
		Renewals:      g.renewals,
		Checks:        g.checks,
		Accepted:      g.accepted,
		RejExpired:    g.rejExpired,
		RejFenced:     g.rejFenced,
		RejNoLease:    g.rejNone,
		DetectLatency: g.detectLatency,
	}
}

// WatchExpiry 启动后台到期检测器：在租约到期点用定时器精确唤醒，
// 另有 safetyInterval 的兜底 tick（防止极端调度下定时器丢失语义）。
// 检测器在 ctx 取消时退出；到期事件通过 Expired() 通道广播。
// safetyInterval <= 0 时使用 10ms。
func (g *Gate) WatchExpiry(ctx context.Context, safetyInterval time.Duration) {
	if safetyInterval <= 0 {
		safetyInterval = 10 * time.Millisecond
	}
	g.mu.Lock()
	remaining := time.Duration(g.until-g.clock.NowMS()) * time.Millisecond
	g.mu.Unlock()
	if remaining < 0 {
		remaining = 0
	}
	go func() {
		timer := time.NewTimer(remaining)
		defer timer.Stop()
		ticker := time.NewTicker(safetyInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				g.Evaluate(g.clock.NowMS())
				timer.Stop()
			case <-ticker.C:
				g.Evaluate(g.clock.NowMS())
			}
		}
	}()
}
