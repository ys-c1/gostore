package failover

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

// 本文件把题面验收口径逐条落成可判定测试：
//
//	1. 事故对照模型必须在同一时间线上真实复现“10 秒才切换 /
//	   1200 次请求失败 / 5 次切回抖动”，证明场景有区分度；
//	2. 修复后的控制器切换时延 ≤ 3000ms（确定性虚拟时钟下约 100ms，
//	   另有真实墙钟并发演练给出实测）；
//	3. 同样的 1200 个请求客户端可见失败为 0（失败尝试被透明重试吸收）；
//	4. 完整抖动恢复序列下切回次数恰为 1（≤ 1）；
//	5. 并发故障观测下所有观测者的切换计数一致、无竞态（配合 -race）；
//	6. 故障持续时间为 0 的边界不切换、不失败、不退化；
//	7. 测试进程峰值常驻内存 VmHWM ≤ 16MiB（race 构建跳过，
//	   16MB 硬门由 cmd/failoververify 非竞态驱动复测）。

// TestSwitchPredicateBoundary 锁定既有骨架谓词 Switch 的边界语义，
// 尤其是“故障持续 0”这一边界：阈值为正时 0 时长绝不切换，
// 恰好等于阈值时按 >= 切换；非法阈值一律不切换。
func TestSwitchPredicateBoundary(t *testing.T) {
	// 持续时间为 0：Since == now。
	h0 := Health{ID: PrimaryNodeID, Failed: true, Since: 1000}
	if Switch(h0, 1000, 1) {
		t.Fatal("故障持续 0ms 不应触发切换（即使阈值仅 1ms）")
	}
	if Switch(h0, 1000, 0) || Switch(h0, 1000, -1) {
		t.Fatal("阈值非法（<=0）不应切换")
	}
	if Switch(Health{ID: 1, Failed: false, Since: 0}, 99999, 10) {
		t.Fatal("节点未故障不应切换")
	}
	// 恰好达到阈值：>= 边界必须切换（旧事故阈值 10000ms 的切换点）。
	h := Health{ID: PrimaryNodeID, Failed: true, Since: 0}
	if Switch(h, int(LegacyDetectThresholdMs-1), int(LegacyDetectThresholdMs)) {
		t.Fatal("差 1ms 未达阈值不应切换")
	}
	if !Switch(h, int(LegacyDetectThresholdMs), int(LegacyDetectThresholdMs)) {
		t.Fatal("恰好等于 10000ms 应切换（>= 语义）")
	}
	// Failback 仍是“一次健康即可切回”的旧谓词——缺陷对照依赖它，
	// 生产 Controller 用迟滞策略取代了这种零确认行为。
	if Failback(Health{ID: 1, Failed: true}) {
		t.Fatal("故障中不应可切回")
	}
	if !Failback(Health{ID: 1}) {
		t.Fatal("健康节点应可切回（旧谓词语义保持不变）")
	}
}

// TestIncidentLegacyReproducesReportedNumbers 先证明对照模型复现了
// 题面的三个坏指标，否则后续“修复达标”没有区分度。
func TestIncidentLegacyReproducesReportedNumbers(t *testing.T) {
	res := RunIncident()

	if got := res.LegacySwitchAtMs; got != LegacyDetectThresholdMs {
		t.Fatalf("旧逻辑首次切换时刻=%dms want %dms（10 秒延迟未复现）",
			got, LegacyDetectThresholdMs)
	}
	if got := res.LegacyWave.Requests; got != IncidentRequestCount {
		t.Fatalf("事故请求数=%d want %d", got, IncidentRequestCount)
	}
	if got := res.LegacyWave.ClientFailures; got != int64(IncidentRequestCount) {
		t.Fatalf("旧路径 10 秒窗口内失败请求=%d want %d（1200 失败未复现）",
			got, IncidentRequestCount)
	}
	if got := res.LegacyFailbacks; got != int64(LegacyFlapFailbacks) {
		t.Fatalf("旧逻辑切回抖动次数=%d want %d（5 次未复现）",
			got, LegacyFlapFailbacks)
	}
	if res.LegacyFailovers < int64(LegacyFlapFailbacks) {
		t.Fatalf("旧逻辑主→备切换=%d，至少应覆盖 5 次切回对应的再切换", res.LegacyFailovers)
	}
	t.Logf("对照复现：切换@%dms，失败请求=%d/%d，切回=%d，主备切换=%d",
		res.LegacySwitchAtMs, res.LegacyWave.ClientFailures, res.LegacyWave.Requests,
		res.LegacyFailbacks, res.LegacyFailovers)
}

// TestFixedFailoverMeetsAllGates 在同一份事故时间线上验证修复后的
// 全部硬指标：3 秒内切换、1200 请求零客户端失败、切回至多 1 次。
func TestFixedFailoverMeetsAllGates(t *testing.T) {
	res := RunIncident()

	// 门 1：切换在 3 秒内完成（确定性探测流实测约 100ms）。
	if res.FixedSwitchDelayMs < 0 {
		t.Fatal("新控制器在事故时间线上从未完成切换")
	}
	if res.FixedSwitchDelayMs > AcceptSwitchDeadlineMs {
		t.Fatalf("切换时延=%dms 超过验收门限 %dms",
			res.FixedSwitchDelayMs, AcceptSwitchDeadlineMs)
	}
	if res.FixedHealth.Failovers != 1 {
		t.Fatalf("健康驱动的主→备切换次数=%d want 1", res.FixedHealth.Failovers)
	}
	if res.FixedHealth.Failbacks != MaxAcceptableFailbacks {
		t.Fatalf("迟滞策略下切回次数=%d want %d（5 次抖动必须被吸收为 1 次）",
			res.FixedHealth.Failbacks, MaxAcceptableFailbacks)
	}
	if res.FixedHealth.FailbackAtMs != 67500 {
		t.Fatalf("唯一一次切回应发生在最终稳定窗口满 2000ms 的 67500ms，实际 %d",
			res.FixedHealth.FailbackAtMs)
	}

	// 门 2：同样的 1200 个请求走修复路径，客户端可见失败为 0。
	w := res.FixedWaveSummary
	if w.Requests != IncidentRequestCount {
		t.Fatalf("请求数=%d want %d", w.Requests, IncidentRequestCount)
	}
	if w.ClientFailures != 0 {
		t.Fatalf("修复后客户端失败请求=%d，验收要求 0（AttemptFailures=%d）",
			w.ClientFailures, w.AttemptFailures)
	}
	if w.RetriedSuccesses == 0 && w.AttemptFailures == 0 {
		t.Fatal("没有任何请求实际遇到故障节点：零失败可能是负载没打到故障，场景无区分度")
	}
	if w.ServedOK != int64(IncidentRequestCount) {
		t.Fatalf("成功服务请求数=%d want %d（含重试成功）", w.ServedOK, IncidentRequestCount)
	}
	// 门 3：完整抖动序列下最终切回次数不超过 1（流量运行同样只切回一次）。
	if res.FixedWave.Failbacks > MaxAcceptableFailbacks {
		t.Fatalf("带流量运行切回次数=%d，超过上限 %d",
			res.FixedWave.Failbacks, MaxAcceptableFailbacks)
	}
	if res.FixedWave.Failovers != 1 || res.FixedWave.Failbacks != 1 {
		t.Fatalf("带流量运行最终计数异常：failovers=%d failbacks=%d",
			res.FixedWave.Failovers, res.FixedWave.Failbacks)
	}
	t.Logf("修复达标：切换时延=%dms（门限 %d）；1200 请求客户端失败=0，"+
		"节点尝试失败=%d 被重试吸收=%d；切回=1（旧模型=5）",
		res.FixedSwitchDelayMs, AcceptSwitchDeadlineMs,
		w.AttemptFailures, w.RetriedSuccesses)
}

// TestZeroDurationFaultBoundary 覆盖题面点名的边界：故障持续时间为 0
// 时不退化——不切换、不产生失败请求、同一毫秒的失败/恢复观测不触发迁移。
func TestZeroDurationFaultBoundary(t *testing.T) {
	b := RunZeroDurationBoundary()

	if !b.SameTimestampNoSwitch {
		t.Fatal("同一毫秒内失败后立即恢复（时长 0）不应触发任何切换")
	}
	if b.Failovers != 0 || b.Failbacks != 0 {
		t.Fatalf("零时长时间线发生切换：failovers=%d failbacks=%d", b.Failovers, b.Failbacks)
	}
	if b.ClientFailures != 0 {
		t.Fatalf("零时长边界出现 %d 个失败请求", b.ClientFailures)
	}
	if len(b.Transitions) != 0 {
		t.Fatalf("零时长边界不应留下迁移轨迹：%+v", b.Transitions)
	}

	// 直接构造“单次失败探测 + 立即健康”的流式序列（DefaultPolicy 需连续 2 次失败）。
	c := NewController(DefaultPolicy(), func(int, Request, int64) error { return nil })
	c.ObserveProbe(false, 10)
	c.ObserveProbe(true, 10)
	cc := c.Counts()
	if cc.Failovers != 0 || cc.Failbacks != 0 || cc.ActiveNode != PrimaryNodeID {
		t.Fatalf("单失败脉冲后立即恢复不应改变路由：%+v", cc)
	}

	// 零时长故障区间上的请求执行器语义：区间为空，任何时刻都不算故障。
	tl := BuildZeroDurationTimeline()
	tr := NewTimelineTransport(tl)
	if err := tr.Call(PrimaryNodeID, Request{ID: 1}, 1000); err != nil {
		t.Fatalf("零长度区间边界时刻不应判定节点故障：%v", err)
	}
}

// TestSubThresholdFlapAbsorbed 用一串单探测级别的快速抖动验证
// 连续失败阈值与切回迟滞共同吸收抖动：全程不发生路由迁移；
// 抖动期间的请求走健康执行器全部成功。请求级故障驱动的快速切换
// 由 TestControllerConcurrentSnapshotAndServe 与并发风暴覆盖。
func TestSubThresholdFlapAbsorbed(t *testing.T) {
	c := NewController(DefaultPolicy(), func(int, Request, int64) error { return nil })
	// 5 轮“一次失败 + 三次健康”的快速抖动，时间戳按 100ms 推进。
	at := int64(0)
	for cycle := 0; cycle < 5; cycle++ {
		c.ObserveProbe(false, at)
		at += 100
		for k := 0; k < 3; k++ {
			c.ObserveProbe(true, at)
			at += 100
		}
	}
	cc := c.Counts()
	if cc.Failovers != 0 || cc.Failbacks != 0 {
		t.Fatalf("亚阈值快速抖动不应触发切换：%+v", cc)
	}
	for i := 0; i < 20; i++ {
		if err := c.ServeAt(Request{ID: int64(i)}, at); err != nil {
			t.Fatalf("抖动期间请求 %d 不应失败：%v", i, err)
		}
	}
	if got := c.Counts(); got.ClientFailures != 0 || got.Failovers != 0 {
		t.Fatalf("抖动流量后计数异常：%+v", got)
	}
}

// TestConcurrentFaultObservationsConsistent 跑真实墙钟并发故障风暴：
// 32 个流量协程 + 8 个观测协程，验证切换计数在并发观测下一致、
// 零客户端失败、切换计数恰为 1/1，且实测切换远低于 3 秒。
// 配合 `go test -race` 同时验证无数据竞争。
func TestConcurrentFaultObservationsConsistent(t *testing.T) {
	r := RunConcurrentFaultStorm()

	t.Logf("并发风暴：requests=%d clientFailures=%d retried=%d attemptFailures=%d；"+
		"观测者=%d 不一致=%d 最终一致=%v；实测切换=%dms 切回=%dms；final=%+v",
		r.Requests, r.ClientFailures, r.RetriedSuccesses, r.AttemptFailures,
		r.Observers, r.ObserverMismatches, r.ObserverFinalMatch,
		r.LiveDetectMs, r.LiveFailbackMs, r.Final)

	if r.ClientFailures != 0 {
		t.Fatalf("并发故障期间客户端失败请求=%d，要求 0", r.ClientFailures)
	}
	if r.ObserverMismatches != 0 {
		t.Fatalf("并发观测发现 %d 次计数倒退/状态不自洽", r.ObserverMismatches)
	}
	if !r.ObserverFinalMatch {
		t.Fatal("所有并发观测者的最终切换计数快照必须与控制器一致")
	}
	if !r.DetectWithinDeadline {
		t.Fatalf("实测切换时延=%dms 或切换计数异常，未满足 3 秒门限（final=%+v）",
			r.LiveDetectMs, r.Final)
	}
	if !r.FailbackCountOK {
		t.Fatalf("并发风暴切回次数=%d，要求恰好 1 且不超过 %d",
			r.Final.Failbacks, MaxAcceptableFailbacks)
	}
	if r.Final.Failovers != 1 {
		t.Fatalf("并发风暴主→备切换次数=%d want 1（切换计数必须全局一致）", r.Final.Failovers)
	}
	if r.Final.ActiveNode != PrimaryNodeID || r.Final.State != RoutePrimary {
		t.Fatalf("稳定恢复后应回到主节点：active=%d state=%d", r.Final.ActiveNode, r.Final.State)
	}
	if r.Requests != int64(r.Workers*r.RequestsPerWorker) {
		t.Fatalf("请求总数异常：%d", r.Requests)
	}
}

// TestControllerConcurrentSnapshotAndServe 是更密集的锁压力测试：
// 16 个协程并发 Serve（含节点故障重试），8 个读协程持续取一致快照，
// 全程不得有客户端失败或竞争（-race 下验证）。
func TestControllerConcurrentSnapshotAndServe(t *testing.T) {
	var down atomic.Bool
	exec := func(node int, _ Request, _ int64) error {
		if node == PrimaryNodeID && down.Load() {
			return fmt.Errorf("%w: hammer", ErrNodeUnavailable)
		}
		return nil
	}
	c := NewController(FastPolicy(), exec)

	stop := make(chan struct{})
	var readers sync.WaitGroup
	var violations atomic.Int64
	for r := 0; r < 8; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				cs := c.Counts()
				if cs.Failovers < 0 || cs.Failbacks < 0 ||
					(cs.State == RouteBackup) != (cs.ActiveNode == BackupNodeID) {
					violations.Add(1)
				}
				runtime.Gosched()
			}
		}()
	}

	const writers, per = 16, 200
	var wg sync.WaitGroup
	var errs atomic.Int64
	down.Store(true)
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if err := c.Serve(Request{ID: int64(w*per + i)}); err != nil {
					errs.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	down.Store(false)
	// 给探测循环（若有）无关；这里没有启动 ProbeLoop，切换由数据面信号驱动，
	// FastPolicy 连续 2 个失败信号即切换，之后请求全部走备份重试成功。
	close(stop)
	readers.Wait()

	if errs.Load() != 0 {
		t.Fatalf("并发 Serve 出现 %d 次客户端失败", errs.Load())
	}
	if violations.Load() != 0 {
		t.Fatalf("并发快照出现 %d 次不一致", violations.Load())
	}
	cc := c.Counts()
	if cc.ClientFailures != 0 {
		t.Fatalf("控制器计数客户端失败=%d", cc.ClientFailures)
	}
	if cc.Failovers != 1 {
		t.Fatalf("数据面并发故障下切换次数=%d want 1（互斥边触发不得重复切换）", cc.Failovers)
	}
}

// TestServeNonNodeErrorDoesNotRetry 确保业务错误不会被当成节点故障
// 盲目重试/切换。
func TestServeNonNodeErrorDoesNotRetry(t *testing.T) {
	businessErr := errors.New("business: key not found")
	calls := atomic.Int32{}
	c := NewController(DefaultPolicy(), func(node int, _ Request, _ int64) error {
		calls.Add(1)
		return businessErr
	})
	err := c.ServeAt(Request{Key: "k"}, 1)
	if !errors.Is(err, businessErr) {
		t.Fatalf("应原样返回业务错误，got %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("业务错误不应触发重试，执行次数=%d want 1", calls.Load())
	}
	if got := c.Counts(); got.ClientFailures != 1 || got.Failovers != 0 {
		t.Fatalf("业务错误只计客户端失败、不触发切换：%+v", got)
	}
}

// TestDecisionLatencySampled 对核心谓词/决策做采样计时，
// 证明状态判定是纯内存整数操作（纳秒级），3 秒门限有数量级余量。
func TestDecisionLatencySampled(t *testing.T) {
	h := Health{ID: 1, Failed: true, Since: 0}
	var sink bool
	st := MeasureLatency(50000, func() { sink = Switch(h, 100, 50) })
	t.Logf("Switch 采样 samples=%d p50=%dns p99=%dns max=%dns mean=%.1fns",
		st.Samples, st.P50Ns, st.P99Ns, st.MaxNs, st.MeanNs)
	if !sink {
		t.Fatal("latency sink 未消费结果")
	}
	if st.P99Ns > 1_000_000 { // 1ms 的宽松 sanity 门限
		t.Fatalf("Switch p99=%dns 异常慢", st.P99Ns)
	}
}

// TestResidentMemoryUnder16MB 直接读取本测试进程真实 RSS 高水位。
// race 构建下检测器自身占用另一个口径，显式跳过；16MB 门控由
// cmd/failoververify 的非竞态精简驱动（-trimpath -ldflags=-s -w）
// 在报告里硬判定。
func TestResidentMemoryUnder16MB(t *testing.T) {
	if RaceEnabled {
		t.Skip("race 构建内存口径不同；16MB 门控由 cmd/failoververify 非竞态驱动测量")
	}
	// 先跑完整事故回放与并发风暴，让工作集包含真实负载而非空进程基线。
	_ = RunIncident()
	_ = RunZeroDurationBoundary()
	_ = RunConcurrentFaultStorm()
	runtime.GC()
	rss, hwm, err := ProcessMemory()
	if err != nil {
		t.Fatalf("读取进程内存失败，不能把缺失读数当作通过：%v", err)
	}
	t.Logf("常驻内存 RSS=%.2fMiB VmHWM=%.2fMiB（上限 16MiB）",
		float64(rss)/1048576, float64(hwm)/1048576)
	if hwm <= 0 {
		t.Fatal("VmHWM 读数为 0")
	}
	if hwm > MemoryLimitBytes {
		t.Fatalf("峰值常驻内存 %.2fMiB 超过 16MiB", float64(hwm)/1048576)
	}
}

func TestProcessMemoryReaderWorks(t *testing.T) {
	if RaceEnabled {
		t.Skip("race 构建下验证 proc 读取意义不大")
	}
	rss, hwm, err := ProcessMemory()
	if err != nil {
		t.Fatal(err)
	}
	if rss <= 0 || hwm <= 0 || hwm < rss {
		t.Fatalf("内存读数不合理 rss=%d hwm=%d", rss, hwm)
	}
}

// BenchmarkSwitch 供 `go test -bench=Switch -benchmem` 取单次谓词开销。
func BenchmarkSwitch(b *testing.B) {
	h := Health{ID: 1, Failed: true, Since: 0}
	var sink bool
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		sink = Switch(h, 100, 50)
	}
	if !sink {
		b.Fatal("compiler eliminated Switch")
	}
}
