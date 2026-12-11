package migrate

// AdaptivePacer 根据前台（在线请求）延迟反馈自动调节搬迁速率：
// 前台延迟超过目标就按比例降速，持续健康再缓慢恢复，形成闭环，
// 避免人工估的限速值在负载变化时失准。所有方法并发安全由
// Limiter 自身的锁保证，Pacer 本身只在单反馈循环里使用。
type AdaptivePacer struct {
	limiter *Limiter

	minRate     int64 // 降速地板，0 表示可以完全暂停
	maxRate     int64 // 恢复天花板
	targetMs    int64 // 前台延迟目标，例如 p99 50ms
	cutStepPct  int64 // 每次降速的下调比例百分比，如 25 表示降到 75%
	needHealthy int   // 连续多少次健康样本才允许升一档

	rate    int64 // 当前下发给限速器的速率
	healthy int   // 当前连续健康样本数
}

// NewAdaptivePacer 创建自适应降速器。limiter 不能为 nil；
// targetMs 是前台延迟目标（毫秒）；min/max 是速率地板与天花板（字节/秒）。
func NewAdaptivePacer(limiter *Limiter, targetMs, minRate, maxRate int64) *AdaptivePacer {
	p := &AdaptivePacer{
		limiter:     limiter,
		minRate:     minRate,
		maxRate:     maxRate,
		targetMs:    targetMs,
		cutStepPct:  25,
		needHealthy: 10,
	}
	p.rate = limiter.Rate()
	if maxRate > 0 && (p.rate <= 0 || p.rate > maxRate) {
		p.rate = maxRate
		limiter.SetRate(p.rate)
	}
	return p
}

// Observe 喂入一次前台请求的延迟（毫秒）。超过目标立即降一档，
// 并清零健康计数；在目标 80% 余量以内则累计健康样本，连续
// needHealthy 次才上调一档（升速比降速慢，稳定优先）。
// 返回调节后的速率。
func (p *AdaptivePacer) Observe(latencyMs int64) int64 {
	if latencyMs > p.targetMs {
		p.healthy = 0
		p.cut()
		return p.rate
	}
	// 留有 20% 余量才算健康，避免在目标线附近抖动反复调速。
	if latencyMs <= p.targetMs*4/5 {
		p.healthy++
		if p.healthy >= p.needHealthy {
			p.healthy = 0
			p.recover()
		}
	}
	return p.rate
}

// cut 下调一档，并保证不低于地板。
func (p *AdaptivePacer) cut() {
	next := p.rate * (100 - p.cutStepPct) / 100
	// 小速率下整数除法的降幅可能为 0（如 rate=1 时 1*75/100=0），
	// 而 apply 对“速率没变”是跳过的，这里强制每轮严格减 1，
	// 保证向地板收敛，地板为 0 时最终能归零完全暂停。
	if next >= p.rate {
		next = p.rate - 1
	}
	if next < p.minRate {
		next = p.minRate
	}
	p.apply(next)
}

// recover 上调一档（10%），不超过天花板。
func (p *AdaptivePacer) recover() {
	next := p.rate * 110 / 100
	if p.maxRate > 0 && next > p.maxRate {
		next = p.maxRate
	}
	p.apply(next)
}

func (p *AdaptivePacer) apply(next int64) {
	if next == p.rate {
		return
	}
	p.rate = next
	p.limiter.SetRate(next)
}

// Rate 返回当前下发的速率。
func (p *AdaptivePacer) Rate() int64 {
	return p.rate
}
