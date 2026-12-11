// Package failover 做故障切换与切回判定。
package failover

import "errors"

// Health 是节点健康。
type Health struct {
	ID     int
	Failed bool
	Since  int
}

// Switch 判断是否应切换到备份节点。
func Switch(h Health, nowMs, threshold int) bool {
	if !h.Failed || threshold <= 0 {
		return false
	}
	return nowMs-h.Since >= threshold
}

// Failback 判断能否切回原节点。
func Failback(h Health) bool { return !h.Failed }

// ErrNotCaughtUp 表示候选副本尚未追平主端提交，拒绝提升以保证零丢失。
var ErrNotCaughtUp = errors.New("failover: replica has not caught up to leader commit")

// PromoteDecision 是一次提升裁决。
type PromoteDecision struct {
	Allow   bool
	Missing uint64 // 主端已提交但候选尚未应用的条数
	Reason  string
}

// CanPromote 是“切换零丢失”的硬性闸门，纯策略函数，供切换协调器在
// 排水屏障结束后调用：
//   - applied >= committed：候选包含主端全部已提交条目；
//   - contiguous：候选日志序号从 1 连续，没有空洞（oplog.Gap 口径）；
//   - checksumMatch：候选日志与主端 committed 区间的校验和一致，
//     防止序号连续但内容损坏/分叉。
//
// 任一条件不满足都拒绝提升。旧事故里切换流程只按节点 Failed 时长
// （Switch）就直接提升远端，不做追平与校验，于是尾部 300 条丢失。
func CanPromote(applied, committed uint64, contiguous, checksumMatch bool) PromoteDecision {
	missing := uint64(0)
	if committed > applied {
		missing = committed - applied
	}
	switch {
	case applied < committed:
		return PromoteDecision{Allow: false, Missing: missing, Reason: ErrNotCaughtUp.Error()}
	case !contiguous:
		return PromoteDecision{Allow: false, Missing: missing, Reason: "failover: replica log has sequence gaps"}
	case !checksumMatch:
		return PromoteDecision{Allow: false, Missing: missing, Reason: "failover: replica log checksum mismatch"}
	default:
		return PromoteDecision{Allow: true, Missing: 0, Reason: "caught up, contiguous and checksum verified"}
	}
}
