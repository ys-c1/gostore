package main

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gostore/internal/witnesscluster"
)

// runWitnessDemo 是题面事故的现场演示：2 个数据副本 + 1 个只旁听节点，
// 300 条写入，同一时间线分别用旧口径与修复口径回放真实 WAL/fsync。
func runWitnessDemo(args []string) error {
	writes := 300
	dataDir := ""
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--writes":
			if i+1 >= len(args) {
				return fmt.Errorf("--writes 需要参数")
			}
			if _, err := fmt.Sscan(args[i+1], &writes); err != nil {
				return err
			}
			i++
		case "--data-dir":
			if i+1 >= len(args) {
				return fmt.Errorf("--data-dir 需要参数")
			}
			dataDir = args[i+1]
			i++
		}
	}

	ownDir := false
	if dataDir == "" {
		d, err := os.MkdirTemp("", "gostore-witness-demo-*")
		if err != nil {
			return err
		}
		dataDir = d
		ownDir = true
	}
	if ownDir {
		defer os.RemoveAll(dataDir)
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return err
	}

	fmt.Println("============================================================")
	fmt.Printf(" 旁听节点不计票 · 300 条写事故现场（%d 条写入，真实 WAL+fsync）\n", writes)
	fmt.Println(" 拓扑：数据副本 d0(领导,ID=1) + d1(跟随,ID=2)，旁听节点 o(ID=3,不存数据)")
	fmt.Println(" 降级窗口：d1 不可用；只有 d0 落盘，旁听 o 照常投赞成")
	fmt.Println("============================================================")

	start := time.Now()
	pair, err := witnesscluster.RunIncidentPair(filepath.Join(dataDir, "replay"), writes)
	if err != nil {
		return err
	}
	elapsed := time.Since(start)

	leg := pair.Legacy
	fmt.Printf("\n[旧口径] 所有赞成票都算、分母=总节点 3 → 门槛 Quorum(3)=2\n")
	fmt.Printf("  d0 赞成(1 份落盘) + 旁听 o 赞成 → 判多数派，降级窗口确认 %d/%d 条\n",
		leg.Degraded.Acked, writes)
	fmt.Printf("  水位 d0=%d d1=%d；旁听投出 %d 票（本不该计）\n",
		leg.Degraded.DataWatermarks[0], leg.Degraded.DataWatermarks[1], leg.Degraded.ObserverGrants)
	fmt.Printf("  断电并损毁唯一持数据的 d0 磁盘后：从 d1 恢复 %d 条，missing=%d → 丢失 %d 条（题面事故复现）\n",
		leg.Recovery.SurvivorRecords, leg.Recovery.Missing, leg.Lost)

	fix := pair.Fixed
	fmt.Printf("\n[修复口径] 只按存数据成员算、分母=数据成员 2 → 门槛 Quorum(2)=2\n")
	fmt.Printf("  降级窗口只有 d0 一张数据赞成（DataYes=1 < 2）→ 确认 %d 条、拒绝 %d 条，不向客户端谎报持久化\n",
		fix.Degraded.Acked, fix.Degraded.Rejected)
	fmt.Printf("  d1 恢复后逐条复制 fsync，2/2 数据赞成才提交：补齐提交 %d 条\n", fix.FinalCommitted)
	fmt.Printf("  同样断电+毁 d0 盘后：从 d1 恢复 %d/%d 条，missing=%d mismatch=%d → 丢失 %d 条\n",
		fix.Recovery.SurvivorRecords, writes, fix.Recovery.Missing, fix.Recovery.Mismatch, fix.Lost)
	fmt.Printf("  生产计票最大耗时：降级阶段 %dns、补齐阶段 %dns（上限 50000ns）\n",
		fix.Degraded.DecisionMaxNS, fix.Repair.DecisionMaxNS)

	fmt.Printf("\n回放耗时 %s（含 %d 次 fsync 与文件删除/重放）\n", elapsed.Round(time.Millisecond), writes*3)
	if ownDir {
		fmt.Printf("演示数据目录（已清理）：%s\n", dataDir)
	} else {
		fmt.Printf("演示数据目录（保留）：%s\n", dataDir)
	}

	if fix.Lost != 0 || fix.Recovery.Missing != 0 || fix.FinalCommitted != writes {
		return fmt.Errorf("修复口径演示未达零丢失：lost=%d missing=%d committed=%d",
			fix.Lost, fix.Recovery.Missing, fix.FinalCommitted)
	}
	if leg.Lost != writes {
		return fmt.Errorf("旧口径对照未复现事故：lost=%d want %d", leg.Lost, writes)
	}
	fmt.Println("\n结论：旁听节点不参与计票后，同一时间线丢数据 = 0；旧口径完整复现", writes, "条丢失。")
	return nil
}
