//go:build race

package failover

// RaceEnabled 在以 -race 构建时为 true。竞态检测器自身的内存开销
// 与普通运行口径不同，16MB 内存门控测试在 race 构建下显式跳过，
// 由 cmd/failoververify 的非竞态精简驱动测量。
const RaceEnabled = true
