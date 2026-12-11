package main

import (
	"fmt"
	"os"
	"time"

	"gostore/internal/jointcluster"
)

// runMemberDemo 是 3→5 联合共识切流事故的现场演示：
// 同一脚本时间线分别用旧闸门（只算新集合多数派）与修复后的联合闸门回放
// 300 条写入，打印对照数字。完整量化门禁见 cmd/memberverify。
func runMemberDemo() {
	fmt.Println("== 3→5 扩节点联合共识切流事故演示 ==")
	fmt.Println("事故形状：旧集合 {1,2,3}（多数派 2）扩到新集合 {1,2,3,4,5}（多数派 3）；")
	fmt.Println("决策点票集 {1,4,5}：协调节点 1 + 新节点 4、5；旧节点 2、3 未确认。")

	cfg := jointcluster.DefaultConfig()
	cfg.SlowAckDelay = 20 * time.Millisecond
	pair, err := jointcluster.RunPair(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "回放失败：%v\n", err)
		os.Exit(1)
	}

	l := pair.Legacy
	fmt.Printf("\n[旧逻辑·只算新集合多数派] %s\n", l.Detail)
	fmt.Printf("  早期判定：legacyCut=%v jointMet=%v；丢失 lost=%d（对账 missing=%d）\n",
		l.EarlyLegacyCut, l.Early.JointMet, l.Lost, l.Recovery.Missing)

	f := pair.Fixed
	fmt.Printf("\n[修复·联合共识两套多数派] %s\n", f.Detail)
	fmt.Printf("  早期切流被拒=%v；最终 JointMet=%v；丢失 lost=%d；变更耗时 %.2fms（门限 2000ms）\n",
		!f.EarlyJointCut, f.Final.JointMet, f.Lost, f.ChangeElapsedMS)

	if f.Lost == 0 && l.Lost == 300 && f.WithinDeadline {
		fmt.Println("\n演示结论：旧逻辑精确复现 300 条丢失；联合闸门零丢失且在 2 秒内完成 ✅")
		return
	}
	fmt.Println("\n演示结论：对照数字异常，请运行 bash scripts/acceptance.sh 排查 ❌")
	os.Exit(1)
}
