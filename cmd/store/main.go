package main

import (
	"fmt"
	"os"
	"time"

	"gostore/internal/failback"
	"gostore/internal/quorum"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore <demo|failback>")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "demo":
		fmt.Println("quorum5", quorum.Quorum(5))
		fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
	case "failback":
		demoFailback()
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand: %s\n", os.Args[1])
		os.Exit(2)
	}
}

// demoFailback 复现“主节点抖动 3 秒 -> 全量改投备 -> 恢复后回流”的完整过程。
func demoFailback() {
	const primary, backup = 1, 2
	r, err := failback.NewRouter(primary, backup, failback.DefaultConfig())
	if err != nil {
		panic(err)
	}
	now := time.Unix(0, 0)
	tick := func(primaryOK, backupOK bool) {
		now = now.Add(time.Second)
		r.RecordPrimary(primaryOK, now)
		r.RecordBackup(backupOK, now)
	}
	route := func(n int) (p, b int) {
		for i := 0; i < n; i++ {
			if r.Pick() == primary {
				p++
			} else {
				b++
			}
		}
		return
	}

	// 稳态 3 秒。
	for i := 0; i < 3; i++ {
		tick(true, true)
	}
	p, b := route(1000)
	fmt.Printf("稳态:        主=%d 备=%d 主状态=%s\n", p, b, r.PrimaryState())

	// 主节点抖动 3 秒：连续失败达阈值后全部改投备节点。
	for i := 0; i < 3; i++ {
		tick(false, true)
	}
	r.ResetCounters()
	p, b = route(2000)
	fmt.Printf("抖动3秒:     主=%d 备=%d 主状态=%s（全部改投备节点）\n", p, b, r.PrimaryState())

	// 恢复：连续 2 次成功探测，随后在新窗口内统计回流。
	tick(true, true)
	tick(true, true)
	r.ResetCounters()
	p, b = route(2000)
	fmt.Printf("恢复后:      主=%d 备=%d 主状态=%s\n", p, b, r.PrimaryState())
	fmt.Printf("回流率:      %.2f（验收线 >= 0.90）\n", r.ReflowRatio())
	fmt.Println("负载偏差:    单分片口径恒为 1.00；集群偏差见 TestSymmetricShardsLoadDeviation（验收线 < 0.20）")
}
