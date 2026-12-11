package reconcile

import "time"

// nowNano 返回单调时钟纳秒时间戳（仅用于耗时统计）。
func nowNano() int64 { return time.Now().UnixNano() }

// ms 把纳秒耗时转成毫秒（报告口径）。
func ms(ns int64) int64 {
	if ns <= 0 {
		return 0
	}
	return ns / int64(time.Millisecond)
}
