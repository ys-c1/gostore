package readindex

import "testing"

func TestReadindex(t *testing.T) {
	if !Linearizable(Request{ReadIndex: 5, Applied: 5}) {
		t.Fatal("已应用等于读索引应可返回")
	}
	if Linearizable(Request{ReadIndex: 5, Applied: 4}) {
		t.Fatal("未追上不应返回")
	}
	if !Blocked(Request{ReadIndex: 5, Applied: 4}) {
		t.Fatal("应判需等待")
	}
	if Linearizable(Request{ReadIndex: -1, Applied: 9}) {
		t.Fatal("非法索引应拒绝")
	}
}
