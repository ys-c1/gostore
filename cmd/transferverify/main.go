// Command transferverify 是领导者转移事故的一键量化验收驱动。
//
// 题面事故：领导转移发起后 30 秒仍未完成，旧领导还在收写，
// 新领导已上任，两处各写 300 条（同任期双领导、600 条双写）。
// 验收口径：
//
//	转移在 2 秒内完成；双写为 0；转移期间请求失败为 0；
//	常驻内存 16MB 以内；并发转移观测到的任期一致；
//	目标即自身这一边界上不退化。
//
// 驱动不使用替身结论：事故对照走 internal/transfer 的
// RunLegacyIncident（骨架 State.Done 超时语义 + 无 fence 缺陷模型），
// 修复路径走生产 Cluster 四步握手与带重试的 Client；并发演练用
// 真实 goroutine 与墙钟；内存直接读 /proc/self/status 的 VmHWM。
// 每条口径落成 Check 写入 JSON，任一硬门失败则以非零码退出。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"gostore/internal/transfer"
)

const defaultJobUID = "reczz28kBH0VXyil"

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
	UID             string                         `json:"uid"`
	GeneratedAt     string                         `json:"generatedAt"`
	Pass            bool                           `json:"pass"`
	Checks          []Check                        `json:"checks"`
	Legacy          *transfer.LegacyIncidentResult `json:"legacy"`
	Incident        *transfer.IncidentResult       `json:"incident"`
	Boundary        *transfer.BoundaryResult       `json:"boundary"`
	Concurrent      *transfer.ConcurrentResult     `json:"concurrent"`
	DecisionLatency transfer.LatencyStats          `json:"decisionLatency"`
	Memory          MemoryReport                   `json:"memory"`
}

func main() {
	out := flag.String("out", "artifacts/transfer-report.json", "JSON 报告输出路径")
	uid := flag.String("uid", defaultJobUID, "作业 UID（写入报告）")
	samples := flag.Int("latency-samples", 50000, "CanTransfer 决策延迟采样数")
	flag.Parse()

	if *out == "" || *uid == "" || *samples <= 0 {
		fmt.Fprintln(os.Stderr, "参数非法：out/uid 不能为空，latency-samples 必须为正")
		os.Exit(2)
	}

	fmt.Println("================ 领导者转移事故验收报告 ================")
	fmt.Printf("作业 UID：%s　生成时间：%s\n", *uid, time.Now().Format(time.RFC3339))
	fmt.Printf("口径：转移≤%dms；双写=0；请求失败=0；内存≤%dMiB；并发任期一致；目标=自身不退化\n\n",
		transfer.AcceptDeadlineMs, transfer.MemoryLimitBytes>>20)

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

	// ---- 1) 事故对照：旧模型必须精确复现 30s/300/300/600 双写 --------
	legacy := transfer.RunLegacyIncident()
	rep.Legacy = &legacy
	legacyOK := legacy.TimeoutMs == transfer.LegacyTimeoutMs &&
		legacy.IncompleteBeforeTimeout &&
		legacy.CompletedAtMs == transfer.LegacyTimeoutMs &&
		legacy.CompletedByTimeout && !legacy.Acked &&
		legacy.OldWrites == int64(transfer.IncidentWritesPerSide) &&
		legacy.NewWrites == int64(transfer.IncidentWritesPerSide) &&
		legacy.DualConflictingTerms == 1 &&
		legacy.DualViolationWrites == int64(2*transfer.IncidentWritesPerSide)
	add(Check{
		ID:   "legacy_incident_reproduced",
		Name: "事故对照复现：旧转移 30s 超时无确认、旧/新领导各写 300、同任期双写 600",
		Pass: legacyOK,
		Value: map[string]any{
			"completedAtMs":        legacy.CompletedAtMs,
			"completedByTimeout":   legacy.CompletedByTimeout,
			"acked":                legacy.Acked,
			"oldWrites":            legacy.OldWrites,
			"newWrites":            legacy.NewWrites,
			"dualConflictingTerms": legacy.DualConflictingTerms,
			"dualViolationWrites":  legacy.DualViolationWrites,
		},
		Limit: map[string]any{
			"timeoutMs": transfer.LegacyTimeoutMs, "perSideWrites": transfer.IncidentWritesPerSide,
			"dualViolationWrites": 2 * transfer.IncidentWritesPerSide,
		},
		Detail: fmt.Sprintf("旧模型 t=%dms 仍未完成（t=%d 谓词=false），@%dms 仅靠超时判完成且 Acked=%v；"+
			"旧领导写=%d、目标自封领导后写=%d；term=1 两个接受节点，双写=%d 条",
			legacy.ProbeBeforeTimeoutMs, legacy.ProbeBeforeTimeoutMs, legacy.CompletedAtMs, legacy.Acked,
			legacy.OldWrites, legacy.NewWrites, legacy.DualViolationWrites),
	})

	// ---- 2) 修复后事故演练：2 秒内完成（真实墙钟） --------------------
	inc := transfer.RunTransferIncident()
	rep.Incident = &inc
	transferOK := inc.TransferErr == "" && inc.Transfer != nil && inc.WithinDeadline
	elapsedMs := inc.TransferElapsedMs
	margin := 0.0
	if elapsedMs > 0 {
		margin = float64(transfer.AcceptDeadlineMs) / elapsedMs
	}
	logicalElapsed := int64(-1)
	newTerm := -1
	toNode := -1
	if inc.Transfer != nil {
		logicalElapsed = inc.Transfer.LogicalElapsedMs
		newTerm = inc.Transfer.NewTerm
		toNode = inc.Transfer.To
	}
	add(Check{
		ID:   "transfer_within_2s",
		Name: "修复后领导转移在 2 秒内完成（真实 goroutine 墙钟）",
		Pass: transferOK,
		Value: map[string]any{
			"elapsedMs":        elapsedMs,
			"elapsedNs":        inc.TransferElapsedNs,
			"logicalElapsedMs": logicalElapsed,
			"newTerm":          newTerm,
			"to":               toNode,
		},
		Limit: transfer.AcceptDeadlineMs,
		Detail: fmt.Sprintf("单次 1→2 四步握手实测 %.3fms（门限 %dms，余量约 %.0f 倍）；"+
			"逻辑时序 %dms（每消息步 2ms×4）；错误=%q",
			elapsedMs, transfer.AcceptDeadlineMs, margin, logicalElapsed, inc.TransferErr),
	})

	// ---- 3) 双写为 0（独立台账） ---------------------------------------
	dualOK := inc.DualClean && inc.Dual.ConflictingTerms == 0 && inc.Dual.ViolationWrites == 0 &&
		inc.Dual.AcceptedWrites == int64(2*transfer.IncidentWritesPerSide)
	add(Check{
		ID:   "dual_write_zero",
		Name: "300+300 对抗负载下双写为 0（任期-领导台账独立归因）",
		Pass: dualOK,
		Value: map[string]any{
			"acceptedWrites":   inc.Dual.AcceptedWrites,
			"conflictingTerms": inc.Dual.ConflictingTerms,
			"violationWrites":  inc.Dual.ViolationWrites,
			"termLeaders":      inc.Dual.TermLeaders,
		},
		Limit: 0,
		Detail: fmt.Sprintf("台账接受 %d 条（=600 个唯一请求，拒绝尝试不落账）；冲突任期=%d、双写条数=%d；"+
			"旧波 %d 条中 %d 条在 fence 前由旧领导 term=1 服务，其余被 fence 后透明换路",
			inc.Dual.AcceptedWrites, inc.Dual.ConflictingTerms, inc.Dual.ViolationWrites,
			inc.OldWave.Requests, inc.OldWave.ServedOnOldAtTerm1),
	})

	// ---- 4) 转移期间请求失败 0 -----------------------------------------
	failOK := inc.ClientFailures == 0 && inc.AllSucceeded &&
		inc.TotalSucceeded == int64(2*transfer.IncidentWritesPerSide) && inc.AbsorbedAttempts > 0
	add(Check{
		ID:   "zero_request_failures",
		Name: "转移期间 600 个请求客户端可见失败为 0（领导拒绝被透明重试吸收）",
		Pass: failOK,
		Value: map[string]any{
			"requests":         inc.TotalRequests,
			"succeeded":        inc.TotalSucceeded,
			"clientFailures":   inc.ClientFailures,
			"absorbedAttempts": inc.AbsorbedAttempts,
			"oldWaveFailures":  inc.OldWave.ClientFailures,
			"newWaveFailures":  inc.NewWave.ClientFailures,
			"oldWaveAttempts":  inc.OldWave.Attempts,
			"newWaveAttempts":  inc.NewWave.Attempts,
		},
		Limit: 0,
		Detail: fmt.Sprintf("旧端点波：%d 请求全部成功，内部尝试 %d 次、吸收领导拒绝 %d 次，终态分布 %v；"+
			"新端点波：%d 请求全部成功，吸收拒绝 %d 次，终态分布 %v；客户端失败合计=0",
			inc.OldWave.Requests, inc.OldWave.Attempts, inc.OldWave.RejectionsAbsorbed, inc.OldWave.FinalNodeCounts,
			inc.NewWave.Requests, inc.NewWave.RejectionsAbsorbed, inc.NewWave.FinalNodeCounts),
	})

	// ---- 5) 记录不丢不重（转移后两节点日志一致） ------------------------
	add(Check{
		ID:   "records_intact_after_transfer",
		Name: "转移后 600 条记录在两节点日志完整、无重复、集合一致",
		Pass: inc.RecordsIntact,
		Value: map[string]any{
			"expectedRecords":       inc.ExpectedRecords,
			"uniqueRequestIds":      inc.UniqueRequestIDs,
			"duplicateLogEntries":   inc.DuplicateLogEntries,
			"logLengthsEqual":       inc.LogLengthsEqual,
			"logRequestIdSetsEqual": inc.LogRequestIDSetsEqual,
			"nodeStates":            inc.NodeStates,
		},
		Limit: "600 unique / 0 duplicate / logs equal",
		Detail: fmt.Sprintf("唯一 RequestID=%d（期望 %d），重复日志条目=%d，两节点日志长度一致=%v、"+
			"RequestID 集合一致=%v；最终任期链=%s",
			inc.UniqueRequestIDs, inc.ExpectedRecords, inc.DuplicateLogEntries,
			inc.LogLengthsEqual, inc.LogRequestIDSetsEqual, formatChain(inc.Chain)),
	})

	// ---- 6) 并发转移任期一致 --------------------------------------------
	cs := transfer.RunConcurrentTransfers()
	rep.Concurrent = &cs
	concurrentOK := cs.UnexpectedErrors == 0 && cs.ReturnedTermBad == 0 &&
		cs.ObserverMismatches == 0 && cs.PairNotInChain == 0 && cs.ObserverFinalMatch &&
		cs.ChainConsistent && cs.NodesConverged && cs.Dual.Clean &&
		cs.ClientFailures == 0 &&
		cs.CompletedHandoffs > 0 && cs.SelfRejected > 0 && cs.TransferDeadlineOK
	add(Check{
		ID:   "concurrent_terms_consistent",
		Name: "并发转移下任期一致：链连续唯一、观测无冲突、终态收敛、零失败",
		Pass: concurrentOK,
		Value: map[string]any{
			"transferCalls":        cs.TransferCalls,
			"completedHandoffs":    cs.CompletedHandoffs,
			"selfRejected":         cs.SelfRejected,
			"unknownNodeCalls":     cs.UnknownNodeCalls,
			"unexpectedErrors":     cs.UnexpectedErrors,
			"observers":            cs.Observers,
			"observerSamples":      cs.ObserverSamples,
			"observerMismatches":   cs.ObserverMismatches,
			"pairNotInChain":       cs.PairNotInChain,
			"observerFinalMatch":   cs.ObserverFinalMatch,
			"chainLength":          len(cs.Chain),
			"chainConsistent":      cs.ChainConsistent,
			"nodesConverged":       cs.NodesConverged,
			"dualClean":            cs.Dual.Clean,
			"dualAcceptedWrites":   cs.Dual.AcceptedWrites,
			"dualViolationWrites":  cs.Dual.ViolationWrites,
			"clientFailures":       cs.ClientFailures,
			"maxTransferElapsedMs": float64(cs.MaxTransferElapsedNs) / 1e6,
			"observedPairs":        cs.ObservedPairs,
		},
		Limit: map[string]any{"termConflicts": 0, "dualWrites": 0, "clientFailures": 0, "maxTransferMs": transfer.AcceptDeadlineMs},
		Detail: fmt.Sprintf("%d 个并发转移协程：成功换手=%d、自身边界拒绝=%d、非法目标=%d、非预期错误=%d；"+
			"%d 个观测者采样 %d 次，任期倒退/链外配对=%d/%d，终态快照全部一致=%v；"+
			"链长=%d 连续唯一=%v，节点收敛=%v；台账双写=%d（接受 %d 条）；%d 写客户端失败=%d；最慢调用（含排队）=%.2fms",
			cs.TransferGoroutines, cs.CompletedHandoffs, cs.SelfRejected, cs.UnknownNodeCalls, cs.UnexpectedErrors,
			cs.Observers, cs.ObserverSamples, cs.ObserverMismatches, cs.PairNotInChain, cs.ObserverFinalMatch,
			len(cs.Chain), cs.ChainConsistent, cs.NodesConverged,
			cs.Dual.ViolationWrites, cs.Dual.AcceptedWrites,
			cs.TotalWrites, cs.ClientFailures, float64(cs.MaxTransferElapsedNs)/1e6),
	})

	// ---- 7) 目标即自身边界 ----------------------------------------------
	b := transfer.RunSelfBoundary()
	rep.Boundary = &b
	boundaryOK := b.PredicateSelfFalse && b.ValidateSentinel && b.DirectSentinel &&
		b.FastWithinDeadline && b.DirectElapsedNs <= 100_000_000 &&
		b.StressSentinel == int64(b.StressCalls) && b.StressOtherErrors == 0 &&
		b.ChainLen == 1 && b.Head.Term == transfer.InitialTerm && b.Head.Leader == transfer.OldLeaderNode &&
		b.LeaderWriteOK
	add(Check{
		ID:    "target_self_boundary",
		Name:  "目标即自身边界不退化：立即拒绝、不等待 30s、任期不变、原领导可写",
		Pass:  boundaryOK,
		Value: b,
		Limit: "ErrTargetIsSelf immediately / chain unchanged",
		Detail: fmt.Sprintf("骨架谓词 CanTransfer(1,1)=%v（边界口径要求 false；PredicateSelfFalse=%v）；"+
			"直接 Transfer(1) 命中哨兵=%v，耗时 %dns（%.3fms）；"+
			"%d 个并发自身调用哨兵命中=%d、其他错误=%d；链保持 term=%d leader=%d；边界后 node1 写成功=%v（term=%d）",
			transfer.CanTransfer(transfer.OldLeaderNode, transfer.OldLeaderNode), b.PredicateSelfFalse,
			b.DirectSentinel, b.DirectElapsedNs, float64(b.DirectElapsedNs)/1e6,
			b.StressCalls, b.StressSentinel, b.StressOtherErrors, b.Head.Term, b.Head.Leader,
			b.LeaderWriteOK, b.LeaderWriteTerm),
	})

	// ---- 8) 决策谓词延迟采样（纳秒级，佐证 2s 余量） ---------------------
	var sink bool
	lat := transfer.MeasureLatency(*samples, func() { sink = transfer.CanTransfer(transfer.OldLeaderNode, transfer.TargetNode) })
	rep.DecisionLatency = lat
	latOK := sink && lat.P99Ns < 1_000_000
	add(Check{
		ID:    "decision_latency_sanity",
		Name:  "CanTransfer 边界判定为纳秒级纯内存操作",
		Pass:  latOK,
		Value: map[string]any{"samples": lat.Samples, "p50Ns": lat.P50Ns, "p99Ns": lat.P99Ns, "maxNs": lat.MaxNs, "meanNs": lat.MeanNs},
		Limit: "p99 < 1,000,000ns",
		Detail: fmt.Sprintf("CanTransfer 采样 %d 次：p50=%dns p99=%dns max=%dns mean=%.1fns",
			lat.Samples, lat.P50Ns, lat.P99Ns, lat.MaxNs, lat.MeanNs),
	})

	// ---- 9) 常驻内存 ≤ 16MiB（本驱动进程真实 VmHWM） ---------------------
	runtime.GC()
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	rss, hwm, memErr := transfer.ProcessMemory()
	if memErr != nil {
		fmt.Fprintf(os.Stderr, "读取进程内存失败：%v\n", memErr)
		os.Exit(1)
	}
	rep.Memory = MemoryReport{
		RSSBytes:   rss,
		HWMBytes:   hwm,
		LimitBytes: transfer.MemoryLimitBytes,
		HeapAlloc:  int64(memStats.HeapAlloc),
		HeapSys:    int64(memStats.HeapSys),
	}
	memOK := hwm > 0 && hwm <= transfer.MemoryLimitBytes
	add(Check{
		ID:    "resident_memory_16mb",
		Name:  "验收驱动进程峰值常驻内存 VmHWM ≤ 16MiB",
		Pass:  memOK,
		Value: hwm,
		Limit: transfer.MemoryLimitBytes,
		Detail: fmt.Sprintf("跑完事故+并发+边界全部演练后：VmRSS=%.2fMiB VmHWM=%.2fMiB（上限 16MiB）"+
			"HeapAlloc=%.2fMiB HeapSys=%.2fMiB",
			float64(rss)/1048576, float64(hwm)/1048576,
			float64(memStats.HeapAlloc)/1048576, float64(memStats.HeapSys)/1048576),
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

func formatChain(chain []transfer.Epoch) string {
	out := ""
	for i, e := range chain {
		if i > 0 {
			out += " -> "
		}
		out += fmt.Sprintf("t%d:leader%d(%s)", e.Term, e.Leader, e.Kind)
	}
	return out
}
