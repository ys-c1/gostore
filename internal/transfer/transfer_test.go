package transfer

import "testing"

func TestTransfer(t *testing.T) {
	if CanTransfer(1, 1) {
		t.Fatal("不能转给自己")
	}
	if !CanTransfer(1, 2) {
		t.Fatal("应可转移")
	}
	if !Done(State{Acked: true}, 0) {
		t.Fatal("已确认应完成")
	}
	if Done(State{TimeoutMs: 100}, 50) {
		t.Fatal("未超时不应完成")
	}
	if !Done(State{TimeoutMs: 100}, 100) {
		t.Fatal("超时应完成")
	}
}
