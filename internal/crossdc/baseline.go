package crossdc

import "fmt"

// 事故现场的监控读数与切换记录（题面给定的事故口径）。
const (
	IncidentLagMs            = 8000  // 滞后 8 秒
	IncidentPending          = 12000 // 积压 12000 条
	IncidentBurstEntries     = 12000
	IncidentBurstDuration    = 8000  // 突发持续 8 秒
	IncidentBurstRatePerSec  = 1500  // 12000 条 / 8s
	IncidentPromotionApplied = 11700 // 旧切换提升点副本已应用位置
	IncidentLost             = 300   // 切换后丢失 300 条
)

// IncidentStat 是事故采样点的滞后统计。
var IncidentStat = Stat{LagMs: IncidentLagMs, Pending: IncidentPending}

// OldHealthyGate 复刻修复前的健康判定路径：健康检查只看跨地域链路/复制
// 进程是否在线（linkUp 来自 TCP 心跳与进程存活探测），完全不把
// LagMs/Pending 纳入裁决。事故里链路没有完全中断，心跳正常，所以
// 滞后 8s、积压 12000 仍被判健康。
func OldHealthyGate(linkUp bool, _ Stat) bool { return linkUp }

// LegacyPromoteWithoutBarrier 复刻旧切换流程的提升动作：不做排水屏障、
// 不校验序号连续与内容校验和，直接把候选副本当前应用位置提升为新主。
// 返回切换后丢失的条数（主端已提交但候选未应用的尾部）。
func LegacyPromoteWithoutBarrier(committed, appliedAtPromotion uint64) int {
	if committed <= appliedAtPromotion {
		return 0
	}
	return int(committed - appliedAtPromotion)
}

// MakeBurstEntries 按平均速率 ratePerSec 在 durationMs 个虚拟毫秒内
// 生成 n 条写入及其提交时刻。用整数累加器摊分速率（1500/s 时每 2ms
// 落 3 条），不引入浮点，保证事故规模可确定性复现。
func MakeBurstEntries(n int, durationMs int64, ratePerSec int, keyPrefix string) []Entry {
	entries := make([]Entry, 0, n)
	acc := 0
	var seq uint64
	for t := int64(0); t < durationMs && len(entries) < n; t++ {
		acc += ratePerSec
		k := acc / 1000
		acc -= k * 1000
		for i := 0; i < k && len(entries) < n; i++ {
			seq++
			entries = append(entries, Entry{
				Seq:           seq,
				CommittedAtMs: t,
				Key:           fmt.Sprintf("%s-%06d", keyPrefix, seq),
				Value:         fmt.Sprintf("v-%06d", seq),
			})
		}
	}
	return entries
}

// oldStopWaitFeeder 是修复前复制管道的极简确定性模型：一个复制 goroutine、
// 一条 RPC 只带一条记录、停等 ACK；没有超时与重试。突发开始时第一条
// RPC 遭遇跨地域链路黑洞（请求丢失），发送方永久阻塞在第一条上，
// 后续 12000 条全部堆在队列里，队首记录到检查点时恰好老了 8000ms。
// 该模型只用于验收对照，不在生产路径上。
type oldStopWaitFeeder struct {
	entries      []Entry
	checkpoint   int64
	sentSeq      int
	appliedSeq   int
	blocked      bool
	blackholeSet bool
}

func newOldStopWaitFeeder(entries []Entry, checkpoint int64) *oldStopWaitFeeder {
	return &oldStopWaitFeeder{entries: entries, checkpoint: checkpoint}
}

// run 逐毫秒推进旧管道，返回检查点的（已应用条数、积压条数、队首年龄）。
func (f *oldStopWaitFeeder) run() (applied, queue int, headAgeMs int64) {
	// 生产节奏已经写在每条 Entry.CommittedAtMs 里；这里只推进发送侧。
	ackRTTMs := int64(40)
	var ackAt int64 // 当前停等 RPC 的预计 ACK 时刻
	inFlight := false
	for t := int64(0); t <= f.checkpoint; t++ {
		if f.blocked {
			break // 无超时的停等发送被黑洞永久卡死
		}
		if inFlight && t >= ackAt {
			// 正常 ACK 回来（黑洞的第一条除外：它在发出时就被标记丢失）。
			f.appliedSeq = f.sentSeq
			inFlight = false
		}
		if !inFlight && f.sentSeq < len(f.entries) {
			f.sentSeq++
			if !f.blackholeSet && f.sentSeq == 1 {
				// 第一条突发 RPC 被链路黑洞吞掉：旧代码没有超时重传。
				f.blackholeSet = true
				f.blocked = true
				break
			}
			inFlight = true
			ackAt = t + ackRTTMs
		}
	}
	applied = f.appliedSeq
	queue = len(f.entries) - applied
	if applied < len(f.entries) {
		headAgeMs = f.checkpoint - f.entries[applied].CommittedAtMs
		if headAgeMs < 0 {
			headAgeMs = 0
		}
	}
	return
}

// BaselineResult 是“修复前架构”在同一事故脚本上的对照结果。
type BaselineResult struct {
	CheckpointLagMs    int   `json:"checkpointLagMs"`
	CheckpointPending  int   `json:"checkpointPending"`
	BurstEntries       int   `json:"burstEntries"`
	BurstDurationMs    int64 `json:"burstDurationMs"`
	OldFeederApplied   int   `json:"oldFeederApplied"`
	OldFeederQueue     int   `json:"oldFeederQueue"`
	OldHeadAgeMs       int64 `json:"oldHeadAgeMs"`
	OldHealthyVerdict  bool  `json:"oldHealthyVerdict"`
	OldSwitchPromoted  bool  `json:"oldSwitchPromoted"`
	OldLost            int   `json:"oldLost"`
	FixedDrainMs       int64 `json:"fixedDrainMs"`
	FixedPromoted      bool  `json:"fixedPromoted"`
	FixedLost          int   `json:"fixedLost"`
	FixedDrainWithin1s bool  `json:"fixedDrainWithin1s"`
}

// RunBaselineIncident 确定性复刻事故并让修复后引擎处理同一份 12000 条
// 突发队列，形成“旧逻辑复现事故 / 新逻辑零丢失排水”的对照。
func RunBaselineIncident() BaselineResult {
	entries := MakeBurstEntries(IncidentBurstEntries, IncidentBurstDuration, IncidentBurstRatePerSec, "incident")
	f := newOldStopWaitFeeder(entries, IncidentBurstDuration)
	applied, queue, headAge := f.run()

	// 旧健康闸门对事故读数的裁决：链路在线 -> 健康（误判）。
	oldHealthy := OldHealthyGate(true, IncidentStat)
	// 旧切换无屏障提升事故检查点的副本位置 -> 300 条丢失。
	oldLost := LegacyPromoteWithoutBarrier(IncidentBurstEntries, IncidentPromotionApplied)

	// 同一份条目交给修复后引擎：直接灌入主端日志（全部未复制），
	// 走真实的批量流水线 + 排水屏障 + 三重提升闸门。
	e := NewEngine(DefaultConfig())
	e.seedLeader(entries)
	out := e.PromoteZeroLoss(10000)

	return BaselineResult{
		CheckpointLagMs:    IncidentLagMs,
		CheckpointPending:  IncidentPending,
		BurstEntries:       len(entries),
		BurstDurationMs:    IncidentBurstDuration,
		OldFeederApplied:   applied,
		OldFeederQueue:     queue,
		OldHeadAgeMs:       headAge,
		OldHealthyVerdict:  oldHealthy,
		OldSwitchPromoted:  true,
		OldLost:            oldLost,
		FixedDrainMs:       out.DrainMs,
		FixedPromoted:      out.Promoted,
		FixedLost:          int(out.Missing),
		FixedDrainWithin1s: out.Promoted && out.DrainMs <= LagLimitMs,
	}
}

// seedLeader 把预置日志直接放入引擎主端（对照演练用）。
func (e *Engine) seedLeader(entries []Entry) {
	e.leaderLog = append(e.leaderLog, entries...)
	e.commitSeq = uint64(len(entries))
}
