//go:build race

package xcluster

// RaceEnabled 在以 -race 构建时为 true。竞态检测器自身的内存开销
// 与普通运行口径不同，内存门控测试在 race 构建下显式跳过，
// 32MB 常驻内存由非竞态的 cmd/xsyncverify 驱动测量。
const RaceEnabled = true
