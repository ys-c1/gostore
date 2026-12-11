//go:build race

package merge

// RaceEnabled 在以 -race 构建时为 true。竞态检测器自身的内存开销
// 与普通运行口径不同，16MB 常驻内存门控在 race 构建下由测试跳过，
// 由非竞态的 cmd/mergeverify 驱动测量。
const RaceEnabled = true
