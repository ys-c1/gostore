package main

import (
	"fmt"
	"os"

	"gostore/internal/leaderlease"
	"gostore/internal/quorum"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore demo | lease")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "lease":
		os.Exit(runLeaseDemo())
	case "demo":
		runQuorumDemo()
	default:
		// 兼容骨架行为：任意未知子命令仍打印 quorum 演示。
		runQuorumDemo()
	}
}

func runQuorumDemo() {
	fmt.Println("quorum5", quorum.Quorum(5))
	fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
}

// runLeaseDemo 以题面时间线现场回放 300+300 事故与修复后行为。
// 退出码即结论：全部验收口径成立时为 0，否则为 1。
func runLeaseDemo() int {
	fmt.Println("================ 领导租约过期 / 双领导分叉 事故回放 ================")
	fmt.Printf("时间线：旧领导 L%d term=%d 租约 Until=%dms；事故时刻 now=%dms（逾期 %dms = 8s）；"+
		"新领导 L%d term=%d 在该时刻当选，租期 %dms\n",
		leaderlease.IncidentOldLeaderID, leaderlease.IncidentOldTerm, leaderlease.IncidentOldUntilMS,
		leaderlease.IncidentNowMS, leaderlease.IncidentOverdueMS,
		leaderlease.IncidentNewLeaderID, leaderlease.IncidentNewTerm, leaderlease.IncidentNewTTLMS)

	r := leaderlease.ReplayFixedIncident()

	fmt.Printf("\n[旧基线·无租约检查] L%d 写入 %d 条、L%d 写入 %d 条，同位置冲突分叉 = %d（事故复现）\n",
		leaderlease.IncidentOldLeaderID, len(r.BaselineOld),
		leaderlease.IncidentNewLeaderID, len(r.BaselineNew), r.BaselineForks)

	fmt.Printf("\n[修复后·权威租约闸门 + 共享日志]\n")
	fmt.Printf("  旧领导 L%d：尝试 %d，接受 %d，过期拒绝 %d（全部 ErrLeaseExpired），进入共享日志 %d 条\n",
		leaderlease.IncidentOldLeaderID, r.OldOutcome.Attempts, r.OldOutcome.Accepted,
		r.OldOutcome.Expired, len(r.OldAccepted))
	fmt.Printf("  新领导 L%d：尝试 %d，接受 %d，其他错误 %d\n",
		leaderlease.IncidentNewLeaderID, r.NewOutcome.Attempts, r.NewOutcome.Accepted, r.NewOutcome.OtherError)
	fmt.Printf("  共享日志：%d 帧，Seq 连续=%v，键唯一=%v，领导分布=%v，任期分布=%v，键载荷一致=%v\n",
		r.Log.Len(), r.Chain.SeqsContiguous, r.Chain.UniqueKeys,
		r.Chain.Leaders, r.Chain.Terms, r.KeyValueOK)

	ok := r.BaselineForks == leaderlease.IncidentWritesPerLeader &&
		r.OldOutcome.Accepted == 0 && r.OldOutcome.Expired == leaderlease.IncidentWritesPerLeader &&
		r.NewOutcome.Accepted == leaderlease.IncidentWritesPerLeader &&
		r.Log.Len() == leaderlease.IncidentWritesPerLeader &&
		r.Chain.SeqsContiguous && r.Chain.UniqueKeys &&
		r.Chain.StaleTermFrames == 0 && r.KeyValueOK && r.ReturnSeqOK

	if ok {
		fmt.Println("\n结论：租约过期即拒绝写 ✅  分叉=0 ✅  并发状态一致（见 go test -race）✅")
		fmt.Println("量化门禁：bash scripts/lease_verify.sh 或 ./bin/leasecheck")
		return 0
	}
	fmt.Println("\n结论：验收口径未通过 ❌")
	return 1
}
