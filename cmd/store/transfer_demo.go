package main

import (
	"fmt"
	"os"

	"gostore/internal/transfer"
)

// runTransferDemo 是 `go run ./cmd/store transfer` 的现场演示：
// 顺序跑事故对照、修复后 300+300 对抗负载、并发任期一致性与自身边界，
// 打印关键实测数字；任一硬门不达标则返回非零退出码。
func runTransferDemo() int {
	fmt.Println("================ gostore 领导者转移现场演示 ================")

	legacy := transfer.RunLegacyIncident()
	fmt.Printf("[对照-旧逻辑] 转移 %dms 仅超时完成（Acked=%v）；旧领导写=%d、新领导写=%d；"+
		"同任期双领导双写=%d\n",
		legacy.CompletedAtMs, legacy.Acked, legacy.OldWrites, legacy.NewWrites, legacy.DualViolationWrites)

	inc := transfer.RunTransferIncident()
	fmt.Printf("[修复-事故负载] 转移实测 %.3fms（门限 %dms）；请求=%d 成功=%d 客户端失败=%d；"+
		"吸收领导拒绝=%d；双写冲突=%d 双写条数=%d；记录完整=%v\n",
		inc.TransferElapsedMs, inc.DeadlineMs, inc.TotalRequests, inc.TotalSucceeded,
		inc.ClientFailures, inc.AbsorbedAttempts,
		inc.Dual.ConflictingTerms, inc.Dual.ViolationWrites, inc.RecordsIntact)
	fmt.Printf("               任期链：%s\n", formatDemoChain(inc.Chain))
	fmt.Printf("               旧端点波终态分布=%v（fence 前旧领导 term1 直接服务 %d 条）；新端点波终态分布=%v\n",
		inc.OldWave.FinalNodeCounts, inc.OldWave.ServedOnOldAtTerm1, inc.NewWave.FinalNodeCounts)

	b := transfer.RunSelfBoundary()
	fmt.Printf("[自身边界] 骨架 CanTransfer(1,1)=%v（应为 false）；直接转移自身 %dns 命中 ErrTargetIsSelf；"+
		"%d 并发自身调用全部拒绝=%v；链保持 t%d/leader%d；原领导写正常=%v\n",
		transfer.CanTransfer(transfer.OldLeaderNode, transfer.OldLeaderNode),
		b.DirectElapsedNs, b.StressCalls,
		b.StressSentinel == int64(b.StressCalls) && b.StressOtherErrors == 0,
		b.Head.Term, b.Head.Leader, b.LeaderWriteOK)

	cs := transfer.RunConcurrentTransfers()
	fmt.Printf("[并发一致性] 转移调用=%d 成功换手=%d 自身拒绝=%d；观测者=%d 采样=%d "+
		"任期冲突=%d 终态一致=%v；链连续唯一=%v 节点收敛=%v；台账双写=%d；写=%d 客户端失败=%d；最慢调用=%.2fms\n",
		cs.TransferCalls, cs.CompletedHandoffs, cs.SelfRejected,
		cs.Observers, cs.ObserverSamples,
		cs.ObserverMismatches+cs.PairNotInChain+cs.ReturnedTermBad+cs.UnexpectedErrors,
		cs.ObserverFinalMatch, cs.ChainConsistent, cs.NodesConverged,
		cs.Dual.ViolationWrites, cs.TotalWrites, cs.ClientFailures,
		float64(cs.MaxTransferElapsedNs)/1e6)

	rss, hwm, err := transfer.ProcessMemory()
	if err != nil {
		fmt.Fprintf(os.Stderr, "读取内存失败：%v\n", err)
		return 1
	}
	fmt.Printf("[内存] 本演示进程 VmRSS=%.2fMiB VmHWM=%.2fMiB（门限 16MiB）\n",
		float64(rss)/1048576, float64(hwm)/1048576)

	ok := legacy.DualViolationWrites == 600 &&
		inc.WithinDeadline && inc.ClientFailures == 0 && inc.Dual.Clean && inc.RecordsIntact &&
		b.DirectSentinel && b.StressSentinel == int64(b.StressCalls) && b.ChainLen == 1 &&
		cs.ChainConsistent && cs.ObserverFinalMatch && cs.NodesConverged && cs.Dual.Clean &&
		cs.ClientFailures == 0 && hwm <= transfer.MemoryLimitBytes
	if !ok {
		fmt.Println("TRANSFER DEMO FAIL：存在未达标口径，详见 go run ./cmd/transferverify")
		return 1
	}
	fmt.Println("TRANSFER DEMO OK：2s 内完成 / 双写 0 / 失败 0 / 内存≤16MiB / 并发任期一致 / 自身边界不退化")
	return 0
}

func formatDemoChain(chain []transfer.Epoch) string {
	out := ""
	for i, e := range chain {
		if i > 0 {
			out += " -> "
		}
		out += fmt.Sprintf("t%d#node%d(%s)", e.Term, e.Leader, e.Kind)
	}
	return out
}
