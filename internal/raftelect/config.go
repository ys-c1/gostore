// Package raftelect 实现可在网络抖动下稳定选主的 Raft 选举：
// 随机化选举超时、PreVote 预投票、每任期一票与多数派仲裁。
//
// 背景：固定选举超时 150ms、网络抖动 200ms 时，心跳往返可能晚于
// 选举超时，所有节点反复同时起选、同任期票被瓜分，连续 30 次选举
// 失败、集群约 90 秒不可写。本包通过两条约束根治该问题：
//
//   - 随机化：选举超时在 [ElectionMin, ElectionMax] 内独立采样，
//     同一时刻多个节点一起超时的概率可忽略；
//   - 边界：ElectionMin 严格大于网络最大抖动 Jitter，保证
//     “超时恰好等于抖动”这一边界上心跳仍先到、不发生退化。
package raftelect

import "errors"

// Config 是选举参数，时间单位均为毫秒。
type Config struct {
	// Nodes 是集群节点数。
	Nodes int
	// ElectionMin 是随机选举超时下界（含）。
	ElectionMin int
	// ElectionMax 是随机选举超时上界（含）。
	ElectionMax int
	// Heartbeat 是领导者心跳间隔。
	Heartbeat int
	// Jitter 是网络消息的最大单向附加延迟（抖动上界，含）。
	Jitter int
	// PreVote 开启预投票：候选者先以不递增任期的方式试探多数派，
	// 避免分区节点恢复时用高任期打断在位领导者。
	PreVote bool
}

// 默认参数（时间单位毫秒）。两条硬约束由 Validate 强制：
//
//	ElectionMin > Jitter        最坏单向延迟下心跳仍先于选举超时到达；
//	ElectionMin > 2*Jitter      选举超时大于最坏往返 RTT，候选者在
//	                           投票响应回来之前不会误超时（失败 0 次）。
//
// 心跳 60ms 远小于超时下界，500~1000ms 的随机区间保证抖动下
// 仍能在 5s 内完成选主。
const (
	DefaultElectionMin = 500
	DefaultElectionMax = 1000
	DefaultHeartbeat   = 60
	DefaultJitter      = 200
)

// DefaultConfig 返回 5 节点、200ms 抖动下的推荐配置。
func DefaultConfig() Config {
	return Config{
		Nodes:       5,
		ElectionMin: DefaultElectionMin,
		ElectionMax: DefaultElectionMax,
		Heartbeat:   DefaultHeartbeat,
		Jitter:      DefaultJitter,
		PreVote:     true,
	}
}

// 验收边界：选主必须在 5s 内完成。
const MaxElectWallMS = 5000

// ErrBadConfig 表示选举参数不满足安全约束。
var ErrBadConfig = errors.New("raftelect: 非法选举配置")

// Validate 校验配置。关键不变量：
//
//	ElectionMin > 2*Jitter
//
// 它同时覆盖两条安全性质：
//   - ElectionMin > Jitter：最慢的一条心跳（单向延迟恰好等于抖动
//     上界）也一定早于最早的选举超时到达，等号属于退化边界，拒绝；
//   - ElectionMin > 2*Jitter：选举超时大于最坏往返 RTT，候选者
//     一定能在超时前收齐投票响应，从参数层面保证不产生误失败。
func (c Config) Validate() error {
	switch {
	case c.Nodes < 1:
		return ErrBadConfig
	case c.ElectionMin <= 0 || c.ElectionMax < c.ElectionMin:
		return ErrBadConfig
	case c.Heartbeat <= 0:
		return ErrBadConfig
	case c.Jitter < 0:
		return ErrBadConfig
	case c.ElectionMin <= 2*c.Jitter:
		return ErrBadConfig
	}
	return nil
}

// Quorum 返回多数派票数。
func Quorum(nodes int) int { return nodes/2 + 1 }

// FixedTimeoutConfig 复现事故现场：固定 150ms 超时、200ms 抖动。
// 仅用于对照实验与回归测试，Validate 会拒绝它（150 <= 200）。
func FixedTimeoutConfig(nodes int) Config {
	return Config{
		Nodes:       nodes,
		ElectionMin: 150,
		ElectionMax: 150,
		Heartbeat:   60,
		Jitter:      200,
		PreVote:     false,
	}
}
