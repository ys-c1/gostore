package failover

// LegacyRouter 是题面事故中旧切换逻辑的忠实复刻，只用于在同一份
// 事故时序上复现缺陷指标（10 秒才切换、1200 次请求失败、5 次切回
// 抖动），作为验收负载“有区分度”的对照模型。它不是生产实现，
// 也不参与任何正确路径的计数。
//
// 缺陷行为直接由包内既有骨架谓词 Switch / Failback 组合而成：
//   - 故障切换使用 LegacyDetectThresholdMs=10000 的单一时间阈值，
//     节点故障满 10 秒才把流量切到备份；
//   - 请求路径没有透明重试，切换前打到故障主节点的请求全部计为
//     客户端可见失败；
//   - 切回判定就是 Failback(h)=!h.Failed：只要一次探测恢复健康，
//     立刻切回主节点，没有连续确认、没有稳定窗口（迟滞），
//     于是恢复序列中的每一次假恢复都会被放大成一次切回抖动。
//
// 该模型按单 goroutine 顺序驱动（确定性仿真在一个事件循环里调用），
// 因此不自带锁；生产并发路径使用 Controller。
type LegacyRouter struct {
	// Primary 是主节点健康状态（沿用骨架 Health 结构）。
	Primary Health

	// Active 是当前承载流量的节点：PrimaryNodeID 或 BackupNodeID。
	Active int

	// Failovers 旧逻辑完成的主→备切换次数。
	Failovers int64
	// Failbacks 旧逻辑完成的备→主切回次数（事故口径：抖动 5 次）。
	Failbacks int64
	// SwitchAtMs 第一次切换发生的逻辑时间；-1 表示从未切换。
	SwitchAtMs int64
	// LastFailbackAtMs 最近一次切回时间。
	LastFailbackAtMs int64
}

// NewLegacyRouter 构造初始在主节点上、主节点健康的旧路由。
func NewLegacyRouter() *LegacyRouter {
	return &LegacyRouter{
		Primary:          Health{ID: PrimaryNodeID},
		Active:           PrimaryNodeID,
		SwitchAtMs:       -1,
		LastFailbackAtMs: -1,
	}
}

// ObserveProbe 喂入一次主节点探测结果并按旧规则做路由决策。
func (l *LegacyRouter) ObserveProbe(ok bool, atMs int64) {
	if ok {
		// 旧健康模型：一次成功即恢复（Since 保留旧值无妨，Failback 只看 Failed）。
		l.Primary.Failed = false
	} else if !l.Primary.Failed {
		// 仅在“健康→故障”边沿记录故障起点，持续失败时 Since 不重置，
		// 这样 Switch 的时长口径与事故“故障持续 10 秒”一致。
		// 骨架谓词沿用 int 毫秒刻度；事故虚拟时间线数值远小于 int 范围。
		l.Primary.Failed = true
		l.Primary.Since = int(atMs)
	}

	if l.Active == PrimaryNodeID {
		// 慢检测：必须持续故障满 10000ms。
		if Switch(l.Primary, int(atMs), int(LegacyDetectThresholdMs)) {
			l.Active = BackupNodeID
			l.Failovers++
			if l.SwitchAtMs < 0 {
				l.SwitchAtMs = atMs
			}
		}
		return
	}

	// 已在备份：旧逻辑对恢复零迟滞，单次健康探测立即切回。
	if Failback(l.Primary) {
		l.Active = PrimaryNodeID
		l.Failbacks++
		l.LastFailbackAtMs = atMs
	}
}

// Serve 以旧数据面路径执行请求：直接打当前活跃节点，
// 不做任何重试；执行器返回节点故障即计一次失败。
func (l *LegacyRouter) Serve(req Request, atMs int64, exec NodeExecutor) error {
	return exec(l.Active, req, atMs)
}
