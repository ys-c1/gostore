package term

import (
	"sync"
	"testing"
)

// TestConcurrentSameTermSingleVote 验证：同一任期内，多个 goroutine
// 持不同候选并发投票时，只有一个候选能拿到票，且最终状态与唯一成功者一致。
// 这正是事故中“第 3 节点同任期把票同时给了两个自投节点”的根因防线。
func TestConcurrentSameTermSingleVote(t *testing.T) {
	const iterations = 200
	const contenders = 16
	for iter := 0; iter < iterations; iter++ {
		s := New(1)
		var wg sync.WaitGroup
		var grantMu sync.Mutex
		granted := map[int]int{} // candidate -> 成功次数（每候选只调一次，应为 0/1）
		for c := 1; c <= contenders; c++ {
			candidate := c // 每个 goroutine 代表一个不同候选
			wg.Add(1)
			go func() {
				defer wg.Done()
				if Vote(s, candidate, 1) {
					grantMu.Lock()
					granted[candidate]++
					grantMu.Unlock()
				}
			}()
		}
		wg.Wait()

		if len(granted) != 1 {
			t.Fatalf("iter=%d 同任期应只有一个候选获票，实际获票候选：%v", iter, granted)
		}
		var winner int
		for cand, n := range granted {
			if n != 1 {
				t.Fatalf("iter=%d 候选 %d 获票次数异常：%d", iter, cand, n)
			}
			winner = cand
		}
		if gotTerm, voted := Snapshot(s); gotTerm != 1 || voted != winner {
			t.Fatalf("iter=%d 最终状态应为 term=1 votedFor=%d，实际 term=%d votedFor=%d",
				iter, winner, gotTerm, voted)
		}
	}
}

// TestConcurrentEqualTermBoundary 专门压“请求任期 == 本地任期”这一边界：
// 已投票后，不同候选的并发改投必须全部被拒，选票不发生摇摆。
func TestConcurrentEqualTermBoundary(t *testing.T) {
	s := New(5)
	if !Vote(s, 7, 5) {
		t.Fatal("首次同任期投票应成功")
	}
	var wg sync.WaitGroup
	for i := 0; i < 64; i++ {
		candidate := 100 + i
		wg.Add(1)
		go func() {
			defer wg.Done()
			Vote(s, candidate, 5) // 全部是相等任期、不同候选
		}()
	}
	wg.Wait()
	if _, voted := Snapshot(s); voted != 7 {
		t.Fatalf("相等任期边界上选票被篡改：votedFor=%d，应为 7", voted)
	}
	// 同候选的重复 RPC 重试仍应幂等允许。
	if !Vote(s, 7, 5) {
		t.Fatal("同一候选的重复投票请求应幂等成功")
	}
}

// TestStepDownConcurrent 验证降级与投票并发时状态一致、无数据竞争。
func TestStepDownConcurrent(t *testing.T) {
	s := New(1)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				Vote(s, i+1, 1)
			} else {
				StepDown(s, 10)
			}
		}(i)
	}
	wg.Wait()
	termNow, voted := Snapshot(s)
	if termNow < 1 || termNow > 10 {
		t.Fatalf("任期越界：%d", termNow)
	}
	if termNow == 10 && voted != -1 {
		t.Fatalf("降级到 10 后应清票，实际 votedFor=%d", voted)
	}
}
