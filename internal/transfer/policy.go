package transfer

import "time"

// 题面事故与验收口径的固定常量。所有数字都来自事故叙述，
// 验收测试、量化驱动与演示共用同一份常量，避免“测试里一套、演示里一套”。
const (
	// LegacyTimeoutMs 是事故中旧转移逻辑的超时口径：发起后 30 秒
	// 仍没有收到确认，State.Done 只能在 TimeoutMs 到达后按超时判完成，
	// Acked 始终为 false——转移确认实际上从未成功。
	LegacyTimeoutMs int64 = 30000

	// LegacyIncompleteProbeMs 是“30 秒仍未完成”的观测时刻：
	// 比超时早 1ms，旧谓词 Done 必须仍是 false。
	LegacyIncompleteProbeMs int64 = 29999

	// IncidentWritesPerSide 是事故中两处各自写入的条数：旧领导 300、
	// 新上任领导 300。
	IncidentWritesPerSide = 300

	// IncidentWriteStepMs 是确定性对照回放里每对写请求的逻辑间隔：
	// 300 对请求均匀落在 [0, 29900]ms，与 30s 事故窗口同量级。
	IncidentWriteStepMs int64 = 100

	// AcceptDeadlineMs 是验收硬门限：修复后的领导转移必须在 2 秒内完成。
	AcceptDeadlineMs int64 = 2000

	// MemoryLimitBytes 是常驻内存硬门限：16 MiB。
	MemoryLimitBytes int64 = 16 << 20

	// OldLeaderNode 是事故初始旧领导编号；TargetNode 是转移目标编号。
	// 与既有骨架测试 CanTransfer(1,1)=false、CanTransfer(1,2)=true
	// 使用同一套节点编号口径。
	OldLeaderNode = 1
	TargetNode    = 2

	// InitialTerm 是集群初始任期。每次成功的协调式转移把任期单调 +1，
	// 新任期的唯一领导就是转移目标；旧领导在 fence 阶段看到更高任期即降级。
	InitialTerm = 1
)

// Policy 是安全领导转移的执行参数。
//
// 协议本身是严格有序的四步握手（追赶日志 → fence 旧领导 →
// 提升目标并发布新任期 → 确认），每一步之间用 Clock.Sleep 模拟
// 一次同步消息往返的耗时；生产时钟下这个延迟只是毫秒级，
// 虚拟时钟下用于给出确定性的逻辑时间线。
type Policy struct {
	// RPCLatencyMs 是每个协议消息步的模拟往返延迟（毫秒）。
	RPCLatencyMs int64

	// RetryMax 是客户端遇到领导类拒绝时的最大尝试次数（含首次），
	// 是重试循环的硬上限。
	RetryMax int

	// RetryDeadlineMs 是单个逻辑写请求内部透明重试的总时长预算；
	// 超过后才向调用方返回 ErrRetryBudget。毫秒级转移在该预算内
	// 必然收敛到新领导。
	RetryDeadlineMs int64

	// RetryBackoffMs 是每次领导类拒绝后的退避（毫秒），
	// 保证切换间隙的重试不会无睡眠高速空转。
	RetryBackoffMs int64

	// PinnedRetries 是钉住端点的客户端在“目标尚未上任”阶段
	// 连续重试同一端点的次数上限。
	PinnedRetries int

	// WavePaceMs 是事故两波写负载在实时演练中的逐条发压间隔，
	// 用来把 600 条请求均匀铺在转移窗口上，保证负载与切换真实重叠。
	WavePaceMs int64
}

// DefaultPolicy 是确定性/普通使用的默认策略：消息步 5ms，
// 一次转移逻辑耗时约 20ms，相对 2000ms 门限有百倍余量。
func DefaultPolicy() Policy {
	return Policy{
		RPCLatencyMs:    5,
		RetryMax:        1000,
		RetryDeadlineMs: 1000,
		RetryBackoffMs:  1,
		PinnedRetries:   64,
		WavePaceMs:      1,
	}
}

// LivePolicy 用于真实墙钟 + 真实 goroutine 的事故演练：消息步 2ms，
// 单次转移实测为十毫秒量级；发压节奏 1ms/条，两波各 300 条
// 横跨整个转移窗口。
func LivePolicy() Policy {
	p := DefaultPolicy()
	p.RPCLatencyMs = 2
	return p
}

// StormPolicy 用于高并发转移 + 写风暴：消息步 1ms，退避 1ms，
// 让数十次串行转移与上千写请求在秒级内完成；重试预算放宽到
// 2000ms/2000 次，覆盖串行转移队列的完整时长。
func StormPolicy() Policy {
	p := DefaultPolicy()
	p.RPCLatencyMs = 1
	p.RetryMax = 2000
	p.RetryDeadlineMs = 2000
	p.PinnedRetries = 8
	return p
}

// withDefaults 补齐零值字段，避免零值策略导致重试预算为 0 等退化行为。
func (p Policy) withDefaults() Policy {
	d := DefaultPolicy()
	if p.RPCLatencyMs < 0 {
		p.RPCLatencyMs = d.RPCLatencyMs
	}
	if p.RetryMax <= 0 {
		p.RetryMax = d.RetryMax
	}
	if p.RetryDeadlineMs <= 0 {
		p.RetryDeadlineMs = d.RetryDeadlineMs
	}
	if p.RetryBackoffMs <= 0 {
		p.RetryBackoffMs = d.RetryBackoffMs
	}
	if p.PinnedRetries <= 0 {
		p.PinnedRetries = d.PinnedRetries
	}
	if p.WavePaceMs <= 0 {
		p.WavePaceMs = d.WavePaceMs
	}
	return p
}

// rpcDelay 返回一个协议步的延迟时长。
func (p Policy) rpcDelay() time.Duration {
	return time.Duration(p.RPCLatencyMs) * time.Millisecond
}

// backoff 返回重试退避时长。
func (p Policy) backoff() time.Duration {
	return time.Duration(p.RetryBackoffMs) * time.Millisecond
}
