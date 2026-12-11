//go:build !race

package transfer

// RaceEnabled 表示当前测试二进制是否以 -race 构建。
// race 构建下内存口径不同（运行时插桩显著抬高 RSS/HWM），
// 16MB 硬门由非竞态的 cmd/transferverify 与普通 go test 复测。
const RaceEnabled = false
