//go:build !race

package tomb

// raceEnabled 在 -race 构建下为 true（见 race_on_test.go）。
const raceEnabled = false
