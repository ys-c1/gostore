package crossdc

import (
	"fmt"
	"hash/fnv"

	"gostore/internal/failover"
	"gostore/internal/health"
	"gostore/internal/lagmon"
	"gostore/internal/pipe"
	"gostore/internal/replicate"
)

// Entry 是跨地域复制日志中的一条操作。字段刻意紧凑：验收要求常驻内存
// 16MiB 以内，演练规模上万条时不能给每条记录挂大缓冲或 map。
type Entry struct {
	Seq           uint64 // 连续序号，从 1 开始，与 leaderLog 下标差 1
	CommittedAtMs int64  // 主端提交时刻（虚拟时钟，毫秒）
	Key           string
	Value         string
}

// LogChecksum 按序号顺序对整段日志做 FNV-1a 64 校验。切换前用它比对
// 主端与候选副本的日志内容，作为序号连续性之外的第二道闸门。
func LogChecksum(log []Entry) uint64 {
	h := fnv.New64a()
	for _, e := range log {
		fmt.Fprintf(h, "%d|%d|%s|%s\n", e.Seq, e.CommittedAtMs, e.Key, e.Value)
	}
	return h.Sum64()
}

// Config 是修复后复制架构的参数。时间为确定性虚拟毫秒；OneWayMs 取
// 跨地域链路的典型量级（单向 80ms、RTT 160ms），容量参数保证批量
// 流水线的排水能力远大于写入速率。
type Config struct {
	OneWayMs       int64 // 链路单向传播时延；批次 ACK 时刻 = 发送 + 2*OneWayMs
	BatchMax       int   // 单批最多条数（批量合并）
	WindowBatches  int   // 在途批次滑动窗口大小（流水线深度）
	ProbeThreshold int   // 链路探测连续失败多少次判不健康
	MaxSampleAgeMs int64 // 健康闸门采样新鲜度上限
}

// DefaultConfig 返回验收默认参数。
func DefaultConfig() Config {
	return Config{
		OneWayMs:       80,
		BatchMax:       256,
		WindowBatches:  16,
		ProbeThreshold: 3,
		MaxSampleAgeMs: MaxSampleAgeMs,
	}
}

// batch 是一个在途复制批次。
type batch struct {
	id     uint64
	first  uint64 // 批次首条序号
	last   uint64 // 批次末条序号
	sendAt int64
	ackAt  int64 // 主端收到远端 ACK 的虚拟时刻
}

// SwitchOutcome 是一次零丢失切换尝试的结果。
type SwitchOutcome struct {
	Promoted      bool
	CaughtUp      bool
	Missing       uint64
	DrainMs       int64
	CommitSeq     uint64
	AppliedSeq    uint64
	Contiguous    bool
	ChecksumMatch bool
	Decision      failover.PromoteDecision
}

// Engine 是修复后的跨地域复制引擎（确定性虚拟时间模型）。
//
// 它把事故中缺失的四件事做成可执行机制：
//   - 批量合并 + 滑动窗口流水线：不再一条一 RPC 停等；
//   - 每 tick 在同一结算点发布一份完整 lagmon.Reading，观测方永远
//     不会读到主/从两个计数器的拼接快照；
//   - 链路中断时丢弃在途批次并把发送游标退回到已应用位置，恢复后
//     从断点重发（at-least-once + 序号连续应用），日志只增不丢；
//   - 切换前走排水屏障，并用 failover.CanPromote 做追平/连续/校验和
//     三重闸门，不满足就拒绝提升。
//
// Engine 本身按单线程事件循环使用（Tick 由驱动串行调用）；它持有的
// lagmon.Gauge / health.Gate 自身是并发安全的，可被任意观测 goroutine 读取。
type Engine struct {
	cfg Config
	now int64

	leaderLog []Entry
	commitSeq uint64

	remoteLog  []Entry // 远端（候选副本）已连续应用的日志
	appliedSeq uint64

	nextSendSeq uint64 // 已送入批次的最高序号
	nextBatchID uint64
	inflight    []*batch
	held        map[uint64]*batch // 先到但序号不连续的批次

	linkUp      bool
	partitionAt int64

	gauge  *lagmon.Gauge
	gate   *health.Gate
	alerts *lagmon.AlertTracker
	window replicate.Pipeline

	// 实测极值（验收指标的数据源，全部来自运行而非预设）。
	MaxLagMs     int64
	MaxPending   int
	MaxHeadAgeMs int64
	MaxInFlight  int
	BatchesSent  int64
	EntriesSent  int64

	promoted bool
}

// NewEngine 创建一个链路初始连通的引擎。
func NewEngine(cfg Config) *Engine {
	if cfg.BatchMax <= 0 {
		cfg.BatchMax = 256
	}
	if cfg.WindowBatches <= 0 {
		cfg.WindowBatches = 16
	}
	if cfg.ProbeThreshold <= 0 {
		cfg.ProbeThreshold = 3
	}
	return &Engine{
		cfg:    cfg,
		linkUp: true,
		held:   map[uint64]*batch{},
		gauge:  lagmon.NewGauge(),
		gate:   health.NewGate(cfg.ProbeThreshold, cfg.MaxSampleAgeMs),
		alerts: lagmon.NewAlertTracker(LagLimitMs, 2),
		window: replicate.Pipeline{Max: cfg.WindowBatches},
	}
}

// Gauge 返回滞后仪表，供并发观测者读取。
func (e *Engine) Gauge() *lagmon.Gauge { return e.gauge }

// Gate 返回链路健康闸门。
func (e *Engine) Gate() *health.Gate { return e.gate }

// AlertTracker 返回连续越限告警器。
func (e *Engine) AlertTracker() *lagmon.AlertTracker { return e.alerts }

// Now 返回引擎当前虚拟时刻。
func (e *Engine) Now() int64 { return e.now }

// CommitSeq 返回主端已提交序号。
func (e *Engine) CommitSeq() uint64 { return e.commitSeq }

// AppliedSeq 返回远端已连续应用序号。
func (e *Engine) AppliedSeq() uint64 { return e.appliedSeq }

// LinkUp 返回链路状态。
func (e *Engine) LinkUp() bool { return e.linkUp }

// Promote 报告切换是否已被允许。
func (e *Engine) Promoted() bool { return e.promoted }

// LeaderLog 暴露主端日志（校验/取证用）。
func (e *Engine) LeaderLog() []Entry { return e.leaderLog }

// RemoteLog 暴露远端已应用日志。
func (e *Engine) RemoteLog() []Entry { return e.remoteLog }

// Produce 在虚拟时刻 nowMs 追加一条客户端已确认提交的写。
// 主端在该模型里是权威日志，生产即提交。
func (e *Engine) Produce(nowMs int64, key, value string) Entry {
	e.now = nowMs
	e.commitSeq++
	en := Entry{Seq: e.commitSeq, CommittedAtMs: nowMs, Key: key, Value: value}
	e.leaderLog = append(e.leaderLog, en)
	return en
}

// SetPartition 模拟跨地域链路中断（on=true）与恢复（on=false）。
// 中断瞬间：在途批次的 ACK 永远不会回来，按“批次丢失”处理——清空
// 在途表，把发送游标退到远端已连续应用的位置；主端日志完整保留，
// 恢复后从断点重发。这正是“网络中断边界上不退化”的数据面保证。
func (e *Engine) SetPartition(on bool, atMs int64) {
	e.now = atMs
	if on {
		e.linkUp = false
		e.partitionAt = atMs
		e.inflight = nil
		e.held = map[uint64]*batch{}
		e.nextSendSeq = e.appliedSeq
		e.window.InFlight = 0
		return
	}
	e.linkUp = true
}

// PartitionAt 返回中断开始时刻（未中断过为 0）。
func (e *Engine) PartitionAt() int64 { return e.partitionAt }

// Tick 把虚拟时钟推进 1ms 的结算：先到期 ACK 应用，再按窗口发送新批，
// 最后发布一份一致读数并更新健康/告警状态。
func (e *Engine) Tick(nowMs int64) lagmon.Reading {
	e.now = nowMs
	e.pumpAcks(nowMs)
	if e.linkUp {
		e.sendBatches(nowMs)
	}
	return e.publish(nowMs)
}

// pumpAcks 结算所有到期批次。
func (e *Engine) pumpAcks(nowMs int64) {
	kept := e.inflight[:0]
	for _, b := range e.inflight {
		if b.ackAt <= nowMs {
			e.applyBatch(b)
			e.window.OnAck(1)
		} else {
			kept = append(kept, b)
		}
	}
	e.inflight = kept
}

// applyBatch 把一个 ACK 回来的批次按序号连续地应用到远端日志；
// 若批次先于前序到达，先放入 held，等空洞补上后顺序结算。
func (e *Engine) applyBatch(b *batch) {
	if b.last <= e.appliedSeq {
		return // 重复 ACK / 重发批次的幂等收敛
	}
	if b.first == e.appliedSeq+1 {
		e.appendRange(b.first, b.last)
		e.drainHeld()
		return
	}
	if b.first > e.appliedSeq+1 {
		e.held[b.first] = b
		return
	}
	// b.first <= appliedSeq+1 但 b.last > appliedSeq：部分重叠
	// （重发场景），只应用尚未应用的尾部。
	e.appendRange(e.appliedSeq+1, b.last)
	e.drainHeld()
}

func (e *Engine) appendRange(first, last uint64) {
	for seq := first; seq <= last; seq++ {
		en := e.leaderLog[seq-1]
		if en.Seq != seq {
			panic(fmt.Sprintf("crossdc: leader log 序号错位 want %d got %d", seq, en.Seq))
		}
		e.remoteLog = append(e.remoteLog, en)
		e.appliedSeq = seq
	}
}

func (e *Engine) drainHeld() {
	for {
		b, ok := e.held[e.appliedSeq+1]
		if !ok {
			return
		}
		delete(e.held, b.first)
		e.appendRange(b.first, b.last)
	}
}

// sendBatches 在滑动窗口内尽量把未发送条目打成批发出。
func (e *Engine) sendBatches(nowMs int64) {
	e.window.Max = e.cfg.WindowBatches
	for {
		e.window.InFlight = len(e.inflight)
		if !e.window.CanSend() {
			return
		}
		pending := int(e.commitSeq - e.nextSendSeq)
		if pending <= 0 {
			return
		}
		// pipe.Batch 是仓库既有的批大小策略：积压不足一批时按实际条数。
		n := pipe.Batch(pending, e.cfg.BatchMax)
		if n <= 0 {
			return
		}
		first := e.nextSendSeq + 1
		last := e.nextSendSeq + uint64(n)
		e.nextSendSeq = last
		e.nextBatchID++
		b := &batch{
			id:     e.nextBatchID,
			first:  first,
			last:   last,
			sendAt: nowMs,
			ackAt:  nowMs + 2*e.cfg.OneWayMs,
		}
		e.inflight = append(e.inflight, b)
		e.BatchesSent++
		e.EntriesSent += int64(n)
		if len(e.inflight) > e.MaxInFlight {
			e.MaxInFlight = len(e.inflight)
		}
	}
}

// publish 在同一把结算点构造完整读数并发布，更新极值与闸门。
func (e *Engine) publish(nowMs int64) lagmon.Reading {
	lagMs := int64(0)
	if e.appliedSeq > 0 {
		lagMs = nowMs - e.leaderLog[e.appliedSeq-1].CommittedAtMs
	} else if e.commitSeq > 0 {
		// 第一条已提交但尚未应用：以首条提交年龄作为滞后下界。
		lagMs = nowMs - e.leaderLog[0].CommittedAtMs
	}
	if lagMs < 0 {
		lagMs = 0
	}
	headAge := int64(0)
	if e.appliedSeq < e.commitSeq {
		headAge = nowMs - e.leaderLog[e.appliedSeq].CommittedAtMs
		if headAge < 0 {
			headAge = 0
		}
	}
	pending := replicate.Lag(int(e.commitSeq), int(e.appliedSeq))

	r := lagmon.Reading{
		AtMs:       nowMs,
		CommitSeq:  e.commitSeq,
		AppliedSeq: e.appliedSeq,
		SentSeq:    e.nextSendSeq,
		LagMs:      lagMs,
		Pending:    pending,
		LinkUp:     e.linkUp,
	}
	e.gauge.Publish(r)
	e.alerts.Observe(int(lagMs))

	if int64(pending) > int64(e.MaxPending) {
		e.MaxPending = pending
	}
	if lagMs > e.MaxLagMs {
		e.MaxLagMs = lagMs
	}
	if headAge > e.MaxHeadAgeMs {
		e.MaxHeadAgeMs = headAge
	}
	e.gate.Observe(nowMs, e.linkUp)
	return r
}

// Verdict 用验收口径对当前读数做健康裁决（采样时刻即当前时刻，
// 新鲜度由调用方在需要时用 Evaluate 单独验证陈旧分支）。
func (e *Engine) Verdict(nowMs int64) Verdict {
	r, _ := e.gauge.Snapshot()
	return Evaluate(Stat{LagMs: int(r.LagMs), Pending: r.Pending}, nowMs, r.AtMs,
		LagLimitMs, PendingLimit, e.cfg.MaxSampleAgeMs)
}

// RemoteContiguous 校验远端日志序号从 1 连续。
func (e *Engine) RemoteContiguous() bool {
	if uint64(len(e.remoteLog)) != e.appliedSeq {
		return false
	}
	for i, en := range e.remoteLog {
		if en.Seq != uint64(i+1) {
			return false
		}
	}
	return true
}

// DrainBarrier 推进事件循环直到远端追平主端提交或超过 deadlineMs。
// 调用期间不应再 Produce（切换语义：主端已故障、停止接收新写）。
func (e *Engine) DrainBarrier(deadlineMs int64) (caught bool, drainMs int64) {
	start := e.now
	end := start + deadlineMs
	for e.now < end && e.appliedSeq < e.commitSeq {
		e.Tick(e.now + 1)
	}
	return e.appliedSeq >= e.commitSeq, e.now - start
}

// PromoteZeroLoss 执行切换的排水屏障 + 三重提升闸门。任何一条不满足
// 都返回 Promoted=false（调用方应保留原主/重试，而不是提升落后副本）。
func (e *Engine) PromoteZeroLoss(deadlineMs int64) SwitchOutcome {
	caught, drainMs := e.DrainBarrier(deadlineMs)
	missing := e.commitSeq - e.appliedSeq
	contig := e.RemoteContiguous()
	sumLeader := LogChecksum(e.leaderLog)
	sumRemote := LogChecksum(e.remoteLog)
	match := sumLeader == sumRemote
	decision := failover.CanPromote(e.appliedSeq, e.commitSeq, contig, match)
	out := SwitchOutcome{
		Promoted:      decision.Allow,
		CaughtUp:      caught,
		Missing:       missing,
		DrainMs:       drainMs,
		CommitSeq:     e.commitSeq,
		AppliedSeq:    e.appliedSeq,
		Contiguous:    contig,
		ChecksumMatch: match,
		Decision:      decision,
	}
	if decision.Allow {
		e.promoted = true
	}
	return out
}

// PromoteCurrent 不做排水，只按当前状态过闸门（用于“中断中尝试切换
// 必须被拒绝”的边界演练）。
func (e *Engine) PromoteCurrent() SwitchOutcome {
	contig := e.RemoteContiguous()
	match := LogChecksum(e.leaderLog) == LogChecksum(e.remoteLog)
	decision := failover.CanPromote(e.appliedSeq, e.commitSeq, contig, match)
	return SwitchOutcome{
		Promoted:      decision.Allow,
		CaughtUp:      e.appliedSeq >= e.commitSeq,
		Missing:       e.commitSeq - e.appliedSeq,
		CommitSeq:     e.commitSeq,
		AppliedSeq:    e.appliedSeq,
		Contiguous:    contig,
		ChecksumMatch: match,
		Decision:      decision,
	}
}
