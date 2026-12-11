//go:build !linux

package split

// ProcessRSS 在非 Linux 平台无法读取 /proc/self/status，返回 ok=false。
// 验收门禁据此显式失败，而不是伪造一个通过值。
func ProcessRSS() (rssBytes, hwmBytes int64, ok bool) {
	return 0, 0, false
}
