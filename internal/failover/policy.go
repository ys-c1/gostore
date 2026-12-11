package failover

// 题面事故与验收口径的固定常量。所有数字都来自事故叙述，
// 验收驱动与测试共用同一份常量，避免“测试里一套、演示里一套”。
const (
	// AcceptSwitchDeadlineMs 是验收硬门限：故障切换必须在 3 秒内完成。
	AcceptSwitchDeadlineMs int64 = 3000

	// LegacyDetectThresholdMs 是事故中缺陷实现的故障检测阈值：10 秒。
	// 旧逻辑用单一时间阈值且探测/判定周期过粗，节点故障 10 秒后才切换。
	LegacyDetectThresholdMs int64 = 10000

	// IncidentRequestCount 是 10 秒检测窗口内打到故障主节点的请求数
	// （120 QPS × 10s = 1200），旧路径不做重试，这些请求全部成为
	// 客户端可见失败。
	IncidentRequestCount = 1200

	// IncidentWindowMs 是上述 1200 个请求所在的检测窗口长度。
	IncidentWindowMs int64 = 10000

	// LegacyFlapFailbacks 是旧实现“恢复即切回、无迟滞”造成的切回抖动次数。
	LegacyFlapFailbacks = 5

	// MaxAcceptableFailbacks 是验收允许的切回次数上限（不超过 1）。
	MaxAcceptableFailbacks = 1

	// MemoryLimitBytes 是常驻内存硬门限：16 MiB。
	MemoryLimitBytes int64 = 16 << 20

	// PrimaryNodeID / BackupNodeID 是最简双节点拓扑的固定编号。
	PrimaryNodeID = 0
	BackupNodeID  = 1
)

// Policy 是快速故障切换 + 迟滞切回的策略参数。
//
// 检测侧用“连续失败探测次数”做快速判定（远比 10s 时间阈值灵敏），
// 切回侧用“连续健康次数 + 稳定窗口”双重迟滞，杜绝恢复抖动被
// 逐个放大成切回。数据面请求打到故障节点时允许透明重试到备份，
// 把检测窗口内的失败尝试吸收掉，做到客户端可见失败为 0。
type Policy struct {
	// FailProbes：连续多少次失败信号才判定主节点故障并切换。
	// 信号既包括周期健康探测，也包括数据面请求的节点级失败。
	FailProbes int

	// DetectFloorMs：从首次失败到允许切换的最短持续时间（时间下界）。
	// 0 表示只按连续失败次数判定；保留该字段以支持纯时间门限策略。
	DetectFloorMs int64

	// FailbackProbes：切回原主节点需要的连续健康探测次数。
	FailbackProbes int

	// FailbackSettleMs：主节点必须持续健康这么久才允许切回（稳定窗口），
	// 用于吸收恢复过程中的反复抖动。
	FailbackSettleMs int64

	// RetryOnNodeFailure：请求在当前节点遇到节点级故障时，
	// 是否透明重试到另一个节点。
	RetryOnNodeFailure bool
}

// DefaultPolicy 是事故验收场景使用的生产策略。
//
// 按 100ms 探测周期折算：第 2 次连续失败（约 100~200ms）即完成切换，
// 相对 3000ms 门限有 15 倍以上余量；切回要求连续 21 次健康探测且
// 稳定满 2000ms（二者在 100ms 周期下同时满足），足以吞掉
// 恢复序列中每次仅 1500ms 的假恢复窗口。
func DefaultPolicy() Policy {
	return Policy{
		FailProbes:         2,
		DetectFloorMs:      0,
		FailbackProbes:     21,
		FailbackSettleMs:   2000,
		RetryOnNodeFailure: true,
	}
}

// FastPolicy 用于真实时钟的并发/实时演练：25ms 探测周期下
// 约 25~75ms 完成切换，切回稳定窗口 200ms，整段演练秒级结束，
// 即便在 -race 与共享宿主高负载下相对 3000ms 门限仍有数十倍余量。
func FastPolicy() Policy {
	return Policy{
		FailProbes:         2,
		DetectFloorMs:      0,
		FailbackProbes:     9,
		FailbackSettleMs:   200,
		RetryOnNodeFailure: true,
	}
}

// withDefaults 补齐零值字段，保证 Controller 不会因为零值策略
// （例如 FailProbes=0 导致每次信号都切换）进入退化行为。
func (p Policy) withDefaults() Policy {
	d := DefaultPolicy()
	if p.FailProbes <= 0 {
		p.FailProbes = d.FailProbes
	}
	if p.FailbackProbes <= 0 {
		p.FailbackProbes = d.FailbackProbes
	}
	if p.FailbackSettleMs <= 0 {
		p.FailbackSettleMs = d.FailbackSettleMs
	}
	// DetectFloorMs 允许显式为 0；RetryOnNodeFailure 的零值 false
	// 在构造时由 NewController 按“未显式关闭则开启”处理不了，
	// 因此这里不覆盖布尔值，由调用方使用 DefaultPolicy/FastPolicy。
	return p
}
