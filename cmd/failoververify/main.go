// Command failoververify 是节点故障切换事故的一键量化验收驱动。
//
// 题面事故：节点故障后旧逻辑 10 秒才切换，期间 1200 个请求全部失败；
// 恢复后零迟滞立即切回，抖动 5 次。验收口径：
//
//	切换 3 秒内完成；失败请求为 0；切回次数不超过 1；
//	常驻内存 16MB 以内；并发故障观测的切换计数一致；
//	故障持续时间为 0 的边界不退化。
//
// 驱动不使用替身结论：事故对照走 internal/failover 的 LegacyRouter
// （组合既有 Switch/Failback 骨架谓词的缺陷复刻），修复路径走生产
// Controller；并发演练用真实 goroutine 与墙钟；内存直接读
// /proc/self/status 的 VmHWM。每条口径落成 Check 写入 JSON，
// 任一硬门失败则以非零码退出。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"gostore/internal/failover"
)

const defaultJobUID = "reczz28kBH0VYgI3"

// Check 是一条验收项的机器可读结果。
type Check struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Value  any    `json:"value,omitempty"`
	Limit  any    `json:"limit,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// MemoryReport 是进程内存口径。
type MemoryReport struct {
	RSSBytes   int64 `json:"rssBytes"`
	HWMBytes   int64 `json:"hwmBytes"`
	LimitBytes int64 `json:"limitBytes"`
	HeapAlloc  int64 `json:"heapAllocBytes"`
	HeapSys    int64 `json:"heapSysBytes"`
}

// Report 是落盘的完整验收报告。
type Report struct {
	UID           string                          `json:"uid"`
	GeneratedAt   string                          `json:"generatedAt"`
	Pass          bool                            `json:"pass"`
	Checks        []Check                         `json:"checks"`
	Incident      *failover.IncidentResult        `json:"incident"`
	Boundary      *failover.BoundaryResult        `json:"boundary"`
	Concurrent    *failover.ConcurrentStormResult `json:"concurrent"`
	SwitchLatency failover.LatencyStats           `json:"switchLatency"`
	Memory        MemoryReport                    `json:"memory"`
}

func main() {
	out := flag.String("out", "artifacts/failover-report.json", "JSON 报告输出路径")
	uid := flag.String("uid", defaultJobUID, "作业 UID（写入报告）")
	samples := flag.Int("latency-samples", 50000, "Switch 决策延迟采样数")
	flag.Parse()

	if *out == "" || *uid == "" || *samples <= 0 {
		fmt.Fprintln(os.Stderr, "参数非法：out/uid 不能为空，latency-samples 必须为正")
		os.Exit(2)
	}

	fmt.Println("================ 节点故障切换事故验收报告 ================")
	fmt.Printf("作业 UID：%s　生成时间：%s\n", *uid, time.Now().Format(time.RFC3339))
	fmt.Printf("口径：切换≤%dms；失败请求=0；切回≤%d；内存≤%dMiB；并发计数一致；零时长边界不退化\n\n",
		failover.AcceptSwitchDeadlineMs, failover.MaxAcceptableFailbacks, failover.MemoryLimitBytes>>20)

	rep := &Report{
		UID:         *uid,
		GeneratedAt: time.Now().Format(time.RFC3339),
		Checks:      []Check{},
	}
	passAll := true
	add := func(c Check) {
		rep.Checks = append(rep.Checks, c)
		if !c.Pass {
			passAll = false
		}
		mark := "[PASS] "
		if !c.Pass {
			mark = "[FAIL] "
		}
		fmt.Printf("%s%s\n", mark, c.Name)
		if c.Detail != "" {
			fmt.Printf("        %s\n", c.Detail)
		}
	}

	// ---- 1) 事故回放：旧模型必须精确复现三个坏指标 -----------------------
	inc := failover.RunIncident()
	rep.Incident = &inc
	legacyOK := inc.LegacySwitchAtMs == failover.LegacyDetectThresholdMs &&
		inc.LegacyWave.Requests == failover.IncidentRequestCount &&
		inc.LegacyWave.ClientFailures == int64(failover.IncidentRequestCount) &&
		inc.LegacyFailbacks == int64(failover.LegacyFlapFailbacks)
	add(Check{
		ID:   "legacy_incident_reproduced",
		Name: "事故对照复现：旧逻辑 10s 切换、1200 请求失败、5 次切回抖动",
		Pass: legacyOK,
		Value: map[string]any{
			"switchAtMs":     inc.LegacySwitchAtMs,
			"failedRequests": inc.LegacyWave.ClientFailures,
			"failbacks":      inc.LegacyFailbacks,
			"failovers":      inc.LegacyFailovers,
			"requestCount":   inc.LegacyWave.Requests,
		},
		Limit: map[string]any{"switchAtMs": failover.LegacyDetectThresholdMs, "failedRequests": failover.IncidentRequestCount, "failbacks": failover.LegacyFlapFailbacks},
		Detail: fmt.Sprintf("LegacyRouter 首次切换@%dms（阈值 %d）；1200 个请求客户端失败=%d；恢复序列切回=%d（主备切换 %d）",
			inc.LegacySwitchAtMs, failover.LegacyDetectThresholdMs, inc.LegacyWave.ClientFailures,
			inc.LegacyFailbacks, inc.LegacyFailovers),
	})

	// ---- 2) 切换 3 秒内完成（确定性虚拟时钟，健康驱动） ------------------
	switchOK := inc.FixedSwitchDelayMs >= 0 && inc.FixedSwitchDelayMs <= failover.AcceptSwitchDeadlineMs &&
		inc.FixedHealth.Failovers == 1
	add(Check{
		ID:    "fixed_switch_within_3s",
		Name:  "修复后故障切换在 3 秒内完成",
		Pass:  switchOK,
		Value: inc.FixedSwitchDelayMs,
		Limit: failover.AcceptSwitchDeadlineMs,
		Detail: fmt.Sprintf("DefaultPolicy（100ms 探测、连续 2 次失败）下首次切换@%dms，相对 3000ms 门限余量 %.0f 倍；健康驱动切换计数=%d",
			inc.FixedSwitchDelayMs, float64(failover.AcceptSwitchDeadlineMs)/maxF(inc.FixedSwitchDelayMs, 1), inc.FixedHealth.Failovers),
	})

	// ---- 3) 1200 请求零客户端失败（重试吸收尝试失败） --------------------
	w := inc.FixedWaveSummary
	zeroOK := w.Requests == failover.IncidentRequestCount && w.ClientFailures == 0 &&
		w.ServedOK == int64(failover.IncidentRequestCount) &&
		(w.RetriedSuccesses > 0 || w.AttemptFailures > 0)
	add(Check{
		ID:   "fixed_zero_failed_requests",
		Name: "同一 1200 请求负载下客户端可见失败为 0",
		Pass: zeroOK,
		Value: map[string]any{
			"requests":         w.Requests,
			"clientFailures":   w.ClientFailures,
			"attemptFailures":  w.AttemptFailures,
			"retriedSuccesses": w.RetriedSuccesses,
			"servedOK":         w.ServedOK,
		},
		Limit: 0,
		Detail: fmt.Sprintf("1200 请求全部成功（含透明重试）：节点尝试失败=%d 次被备份重试吸收=%d 次；客户端失败=%d；旧路径同负载失败=1200",
			w.AttemptFailures, w.RetriedSuccesses, w.ClientFailures),
	})

	// ---- 4) 切回次数不超过 1（迟滞吸收 5 次抖动） ------------------------
	fbOK := inc.FixedHealth.Failbacks <= failover.MaxAcceptableFailbacks &&
		inc.FixedWave.Failbacks <= failover.MaxAcceptableFailbacks
	add(Check{
		ID:   "fixed_failback_at_most_1",
		Name: "恢复抖动序列下切回次数不超过 1",
		Pass: fbOK,
		Value: map[string]any{
			"healthRunFailbacks":  inc.FixedHealth.Failbacks,
			"trafficRunFailbacks": inc.FixedWave.Failbacks,
			"failbackAtMs":        inc.FixedHealth.FailbackAtMs,
			"legacyFailbacks":     inc.LegacyFailbacks,
		},
		Limit: failover.MaxAcceptableFailbacks,
		Detail: fmt.Sprintf("5 个被打断的假恢复窗口（各 1500ms < 2000ms 稳定窗口）全部被迟滞吸收；最终稳定恢复后唯一一次切回@%dms；对照旧逻辑切回=%d",
			inc.FixedHealth.FailbackAtMs, inc.LegacyFailbacks),
	})

	// ---- 5) 零时长故障边界不退化 ----------------------------------------
	b := failover.RunZeroDurationBoundary()
	rep.Boundary = &b
	boundaryOK := b.SameTimestampNoSwitch && b.Failovers == 0 && b.Failbacks == 0 &&
		b.ClientFailures == 0 && len(b.Transitions) == 0
	add(Check{
		ID:    "zero_duration_boundary",
		Name:  "故障持续时间为 0 的边界上不切换、不失败、不退化",
		Pass:  boundaryOK,
		Value: map[string]any{"failovers": b.Failovers, "failbacks": b.Failbacks, "clientFailures": b.ClientFailures, "sameTimestampNoSwitch": b.SameTimestampNoSwitch},
		Limit: "0 switches / 0 failures",
		Detail: fmt.Sprintf("零长度区间[%d,%d)与同一毫秒失败/恢复观测均未触发迁移；%d 个边界请求客户端失败=%d",
			b.Timeline.Episodes[0].StartMs, b.Timeline.Episodes[0].EndMs, b.Requests, b.ClientFailures),
	})

	// ---- 6) 并发故障观测计数一致（真实 goroutine + 墙钟） ---------------
	cs := failover.RunConcurrentFaultStorm()
	rep.Concurrent = &cs
	concurrentOK := cs.ClientFailures == 0 && cs.ObserverMismatches == 0 && cs.ObserverFinalMatch &&
		cs.Final.Failovers == 1 && cs.Final.Failbacks <= failover.MaxAcceptableFailbacks &&
		cs.DetectWithinDeadline
	add(Check{
		ID:   "concurrent_counts_consistent",
		Name: "并发故障观测下切换计数一致且零失败",
		Pass: concurrentOK,
		Value: map[string]any{
			"workers":            cs.Workers,
			"requests":           cs.Requests,
			"clientFailures":     cs.ClientFailures,
			"observers":          cs.Observers,
			"observerMismatches": cs.ObserverMismatches,
			"observerFinalMatch": cs.ObserverFinalMatch,
			"failovers":          cs.Final.Failovers,
			"failbacks":          cs.Final.Failbacks,
			"liveDetectMs":       cs.LiveDetectMs,
			"liveFailbackMs":     cs.LiveFailbackMs,
		},
		Limit: map[string]any{"clientFailures": 0, "observerMismatches": 0, "failovers": 1, "failbacksMax": 1, "detectMsMax": failover.AcceptSwitchDeadlineMs},
		Detail: fmt.Sprintf("%d 协程 %d 请求 + %d 观测者：客户端失败=%d，观测不一致=%d，终态快照全部一致=%v；"+
			"计数 failover=%d/failback=%d；实测切换=%dms、迟滞切回=%dms",
			cs.Workers, cs.Requests, cs.Observers, cs.ClientFailures, cs.ObserverMismatches,
			cs.ObserverFinalMatch, cs.Final.Failovers, cs.Final.Failbacks, cs.LiveDetectMs, cs.LiveFailbackMs),
	})

	// ---- 7) 核心决策延迟采样（纳秒级，佐证 3s 门限余量） -----------------
	h := failover.Health{ID: failover.PrimaryNodeID, Failed: true, Since: 0}
	sink := false
	lat := failover.MeasureLatency(*samples, func() { sink = failover.Switch(h, 100, 50) })
	rep.SwitchLatency = lat
	latOK := sink && lat.P99Ns < 1_000_000
	add(Check{
		ID:    "decision_latency_sanity",
		Name:  "切换谓词决策为纳秒级纯内存操作",
		Pass:  latOK,
		Value: map[string]any{"samples": lat.Samples, "p50Ns": lat.P50Ns, "p99Ns": lat.P99Ns, "maxNs": lat.MaxNs, "meanNs": lat.MeanNs},
		Limit: "p99 < 1,000,000ns",
		Detail: fmt.Sprintf("Switch 采样 %d 次：p50=%dns p99=%dns max=%dns mean=%.1fns",
			lat.Samples, lat.P50Ns, lat.P99Ns, lat.MaxNs, lat.MeanNs),
	})

	// ---- 8) 常驻内存 ≤ 16MiB（本驱动进程真实 VmHWM） --------------------
	runtime.GC()
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	rss, hwm, memErr := failover.ProcessMemory()
	if memErr != nil {
		fmt.Fprintf(os.Stderr, "读取进程内存失败：%v\n", memErr)
		os.Exit(1)
	}
	rep.Memory = MemoryReport{
		RSSBytes:   rss,
		HWMBytes:   hwm,
		LimitBytes: failover.MemoryLimitBytes,
		HeapAlloc:  int64(memStats.HeapAlloc),
		HeapSys:    int64(memStats.HeapSys),
	}
	memOK := hwm > 0 && hwm <= failover.MemoryLimitBytes
	add(Check{
		ID:    "resident_memory_16mb",
		Name:  "驱动进程峰值常驻内存 VmHWM ≤ 16MiB",
		Pass:  memOK,
		Value: hwm,
		Limit: failover.MemoryLimitBytes,
		Detail: fmt.Sprintf("VmRSS=%.2fMiB VmHWM=%.2fMiB（上限 16MiB）HeapAlloc=%.2fMiB",
			float64(rss)/1048576, float64(hwm)/1048576, float64(memStats.HeapAlloc)/1048576),
	})

	// ---- 落盘 JSON 报告 --------------------------------------------------
	rep.Pass = passAll
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "创建报告目录失败：%v\n", err)
		os.Exit(1)
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "序列化报告失败：%v\n", err)
		os.Exit(1)
	}
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "写入报告失败：%v\n", err)
		os.Exit(1)
	}

	fmt.Println("\n--------------------------------------------------------")
	if passAll {
		fmt.Printf("OVERALL PASS：全部 %d 项验收门通过；证据已写入 %s\n", len(rep.Checks), *out)
		os.Exit(0)
	}
	fmt.Printf("OVERALL FAIL：%d/%d 项未通过；证据已写入 %s\n", countFailed(rep.Checks), len(rep.Checks), *out)
	os.Exit(1)
}

func countFailed(cs []Check) int {
	n := 0
	for _, c := range cs {
		if !c.Pass {
			n++
		}
	}
	return n
}

func maxF(a, b int64) float64 {
	if a > b {
		return float64(a)
	}
	return float64(b)
}
