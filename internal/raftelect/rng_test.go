package raftelect

// maxRand 是测试辅助随机源：Mod63 恒返回 n-1。
// 对 netDelay（Mod63(Jitter+1)）而言即每条消息都承受最坏抖动 Jitter；
// 对超时采样（Mod63(span)）而言恒取区间上界，把系统钉在边界条件上。
type maxRand struct{}

func newMaxRNG(_ int) maxRand { return maxRand{} }

func (maxRand) Mod63(n int64) int64 {
	if n <= 0 {
		return 0
	}
	return n - 1
}

var _ randSource = maxRand{}
