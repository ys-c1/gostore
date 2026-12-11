package failover

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// ConcurrentStormResult 是“并发故障观测”演练的证据。
// 多个流量协程在故障期间持续请求（含透明重试），多个观测协程
// 并发轮询切换计数；结束时所有观测者的最终快照必须与控制器
// 一致，且全流程客户端失败为 0、切换计数恰为 1 次主→备与
// 1 次备→主。
type ConcurrentStormResult struct {
	Workers              int    `json:"workers"`
	RequestsPerWorker    int    `json:"requestsPerWorker"`
	Requests             int64  `json:"requests"`
	ClientFailures       int64  `json:"clientFailures"`
	RetriedSuccesses     int64  `json:"retriedSuccesses"`
	AttemptFailures      int64  `json:"attemptFailures"`
	Observers            int    `json:"observers"`
	ObserverMismatches   int64  `json:"observerMismatches"`
	ObserverFinalMatch   bool   `json:"observerFinalMatch"`
	Final                Counts `json:"final"`
	LiveDetectMs         int64  `json:"liveDetectMs"`
	LiveFailbackMs       int64  `json:"liveFailbackMs"`
	DetectWithinDeadline bool   `json:"detectWithinDeadline"`
	FailbackCountOK      bool   `json:"failbackCountOK"`
}

// ObserverSnapshot 是观测者在收尾时拿到的切换计数一致视图。
type ObserverSnapshot struct {
	Failovers  int64      `json:"failovers"`
	Failbacks  int64      `json:"failbacks"`
	ActiveNode int        `json:"activeNode"`
	State      RouteState `json:"state"`
}

// RunConcurrentFaultStorm 以真实墙钟与真实 goroutine 跑一次并发故障
// 观测演练。整个演练通常在 1 秒内结束；所有时间门限都有数十倍余量，
// 可在 -race 与共享宿主高负载下重复运行。
func RunConcurrentFaultStorm() ConcurrentStormResult {
	const (
		workers           = 32
		requestsPerWorker = 100
		observerCount     = 8
		probeInterval     = 25 * time.Millisecond
		faultHold         = 300 * time.Millisecond
		waitDeadline      = 3 * time.Second
		pollInterval      = time.Millisecond
	)

	var down atomic.Bool
	exec := func(node int, _ Request, _ int64) error {
		if node == PrimaryNodeID && down.Load() {
			return fmt.Errorf("%w: primary down in live concurrent storm", ErrNodeUnavailable)
		}
		return nil
	}
	c := NewController(FastPolicy(), exec)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.ProbeLoop(ctx, probeInterval, func(context.Context) bool { return !down.Load() })

	// 并发观测者：故障前启动，轮询一致快照并检查单调性/角色自洽；
	// 停止时再取一次最终快照用于严格比对。
	stopObservers := make(chan struct{})
	var obsWG sync.WaitGroup
	var snapMu sync.Mutex
	finalSnaps := make([]ObserverSnapshot, 0, observerCount)
	var mismatches atomic.Int64
	for o := 0; o < observerCount; o++ {
		obsWG.Add(1)
		go func() {
			defer obsWG.Done()
			var last ObserverSnapshot
			for {
				select {
				case <-stopObservers:
					cs := c.Counts()
					snap := ObserverSnapshot{cs.Failovers, cs.Failbacks, cs.ActiveNode, cs.State}
					snapMu.Lock()
					finalSnaps = append(finalSnaps, snap)
					snapMu.Unlock()
					return
				default:
				}
				cs := c.Counts()
				cur := ObserverSnapshot{cs.Failovers, cs.Failbacks, cs.ActiveNode, cs.State}
				if cur.Failovers < last.Failovers || cur.Failbacks < last.Failbacks {
					mismatches.Add(1) // 计数倒退：违反单调一致
				}
				if (cur.State == RouteBackup) != (cur.ActiveNode == BackupNodeID) {
					mismatches.Add(1) // 状态与活跃节点不自洽
				}
				last = cur
				runtime.Gosched()
			}
		}()
	}

	// 让探测循环完成启动后的首次健康探测与若干周期。
	time.Sleep(50 * time.Millisecond)

	// 注入故障并同时发起并发流量，随即等待切换完成（真实检测时延）。
	faultStart := time.Now()
	down.Store(true)

	var clientErrs atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < requestsPerWorker; i++ {
				req := Request{ID: int64(w*requestsPerWorker + i), Key: "storm"}
				if err := c.Serve(req); err != nil {
					clientErrs.Add(1)
				}
			}
		}(w)
	}

	// 切换计数到达 1 即返回；waitTransition 的返回值是真实等待毫秒，
	// 这才是“故障→切换”的实测时延（数据面信号或探测驱动，约 0~75ms）。
	liveDetectMs := waitTransition(c, func(cs Counts) bool { return cs.Failovers >= 1 }, waitDeadline, pollInterval)
	if liveDetectMs < 0 {
		liveDetectMs = AcceptSwitchDeadlineMs + 1 // 超时标记，门控据此失败
	}

	// 保持故障到至少 faultHold，覆盖检测窗口与并发流量的重叠期。
	if d := faultHold - time.Since(faultStart); d > 0 {
		time.Sleep(d)
	}
	recoverAt := time.Now()
	down.Store(false)
	wg.Wait()

	// 等待迟滞切回完成（FastPolicy 约 200ms 稳定窗口）。
	_ = waitTransition(c, func(cs Counts) bool { return cs.Failbacks >= 1 }, waitDeadline, pollInterval)
	liveFailbackMs := time.Since(recoverAt).Milliseconds()

	// 收尾观测者并取消探测循环。
	close(stopObservers)
	obsWG.Wait()
	cancel()
	// 给 ProbeLoop 一点时间退出，避免与后续读取产生无关竞态（锁本身已安全）。
	time.Sleep(5 * time.Millisecond)

	final := c.Counts()
	match := true
	for _, s := range finalSnaps {
		if s.Failovers != final.Failovers || s.Failbacks != final.Failbacks ||
			s.ActiveNode != final.ActiveNode || s.State != final.State {
			match = false
		}
	}

	return ConcurrentStormResult{
		Workers:              workers,
		RequestsPerWorker:    requestsPerWorker,
		Requests:             int64(workers * requestsPerWorker),
		ClientFailures:       clientErrs.Load(),
		RetriedSuccesses:     final.RetriedSuccesses,
		AttemptFailures:      final.AttemptFailures,
		Observers:            observerCount,
		ObserverMismatches:   mismatches.Load(),
		ObserverFinalMatch:   match && len(finalSnaps) == observerCount,
		Final:                final,
		LiveDetectMs:         liveDetectMs,
		LiveFailbackMs:       liveFailbackMs,
		DetectWithinDeadline: liveDetectMs <= AcceptSwitchDeadlineMs && final.Failovers == 1,
		FailbackCountOK:      final.Failbacks <= MaxAcceptableFailbacks && final.Failbacks == 1,
	}
}

// waitTransition 轮询控制器快照直到 pred 成立或超过 deadline；
// 返回实际等待毫秒（超时返回 -1）。
func waitTransition(c *Controller, pred func(Counts) bool, deadline, interval time.Duration) int64 {
	start := time.Now()
	deadlineCh := time.After(deadline)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if pred(c.Counts()) {
			return time.Since(start).Milliseconds()
		}
		select {
		case <-deadlineCh:
			return -1
		case <-ticker.C:
		}
	}
}
