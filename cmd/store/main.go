package main

import (
	"fmt"
	"os"
	"sort"
	"time"

	"gostore/internal/quorum"
	"gostore/internal/verify"
)

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "verify" {
		runVerifyDemo()
		return
	}
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore demo | verify")
		os.Exit(2)
	}
	fmt.Println("quorum5", quorum.Quorum(5))
	fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
}

// runVerifyDemo 用题面 8/3/5 事故口径做最小现场演示：
// 旧行为只报 3 处、5 处读出错误内容；修复后的校验路径 8/8 检出、错误内容 0。
// 完整分位耗时、内存、并发与流式门禁见 cmd/verifycheck 与 scripts/verify_verify.sh。
func runVerifyDemo() {
	s := verify.BuildAcceptanceScene()

	leg := verify.RunLegacyBaseline(s)
	fmt.Printf("[旧路径] 场景 %d 块注入 %d 处损坏：上报 %d 处 %v；错误读出 %d 处 %v\n",
		len(s.Disk), len(s.CorruptIDs), len(leg.Reported), leg.Reported, len(leg.WrongRead), leg.WrongRead)

	detected := verify.VerifyBlocks(s.Disk)
	ids := verify.CorruptIDs(detected)
	audit := verify.AuditReadPath(s)
	fmt.Printf("[新路径] 检出 %d/%d：%v\n", len(ids), len(s.CorruptIDs), ids)
	fmt.Printf("[新路径] 读路径：明确报错 %d 块，健康逐字节一致 %d 块，错误内容 %d 处\n",
		audit.ExplicitErrors, audit.HealthyExact, audit.WrongContent)

	// 零校验和边界现场：空块 Sum=0 合法；零标签损坏仍被检出。
	_, emptyOK := verify.VerifyBlock(verify.DataBlock{ID: verify.SceneZeroBoundaryID, Data: []byte{}, Checksum: 0})
	zeroDetected := 0
	byID := map[int]verify.Corruption{}
	for _, c := range detected {
		byID[c.ID] = c
	}
	for _, id := range s.ZeroTagIDs {
		if c, ok := byID[id]; ok && c.Stored == 0 {
			zeroDetected++
		}
	}
	fmt.Printf("[零和边界] 空块 CRC=0 判健康=%v；5 个校验和为 0 的损坏全部检出=%d/5\n", emptyOK, zeroDetected)

	// 现场耗时：单块 4KiB 校验 2001 次取 p95。
	b := s.Golden[0]
	for i := 0; i < 200; i++ {
		_, _ = verify.VerifyBlock(b)
	}
	durs := make([]time.Duration, 2001)
	for i := range durs {
		start := time.Now()
		_, _ = verify.VerifyBlock(b)
		durs[i] = time.Since(start)
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	p95 := durs[int(float64(len(durs)-1)*0.95)]
	fmt.Printf("[耗时] 单块 4KiB 校验 p95=%v（门槛 100µs）\n", p95)

	ok := len(ids) == len(s.CorruptIDs) &&
		audit.WrongContent == 0 && audit.ExplicitErrors == 8 &&
		len(leg.Reported) == 3 && len(leg.WrongRead) == 5 &&
		emptyOK && zeroDetected == 5 && p95 <= 100*time.Microsecond
	if !ok {
		fmt.Println("verify demo 未通过：存在未满足的验收口径")
		os.Exit(1)
	}
	fmt.Println("verify demo 通过：8 处损坏 100% 检出、错误内容 0、零和边界不退化、耗时远低于 0.1ms")
}
