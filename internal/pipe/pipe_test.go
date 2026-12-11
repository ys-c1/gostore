package pipe

import "testing"

func TestPipe(t *testing.T) {
	if Batch(10, 100) != 10 {
		t.Fatal("积压小于上限应全取")
	}
	if Batch(500, 100) != 100 {
		t.Fatal("应封顶到上限")
	}
	if !Backpressure(100, 100) {
		t.Fatal("达上限应背压")
	}
	if Backpressure(50, 100) {
		t.Fatal("未达上限不应背压")
	}
}
