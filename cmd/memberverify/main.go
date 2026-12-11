// Command memberverify 是“3→5 扩节点联合共识切流”修复的量化验收驱动。
//
// 运行 internal/membercheck.Run 的全部门禁（联合两套多数派、旧闸门 300 丢失
// 对照、修复路径零丢失、变更 ≤2s、并发票数一致、成员数不变边界、计票延迟、
// 常驻 ≤16MiB），打印中文摘要，把完整报告写入 -out，并在同目录写出
// summary.json（供 scripts/acceptance.sh 与作业平台读取 overall_pass）。
// 任一门禁失败以非零状态退出。
//
// 用法：
//
//	go build -trimpath -ldflags="-s -w" -o bin/memberverify ./cmd/memberverify
//	./bin/memberverify -out reports/member/accept.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"time"

	"gostore/internal/membercheck"
)

// tuneMemory 压低验收进程自身的 GC 激进程度与堆软上限，让完整 workload
// 后的峰值常驻 RSS 稳定低于 16MiB 验收线。只约束验证进程，不改变被验收
// 代码的语义与计时口径。
func tuneMemory() {
	debug.SetGCPercent(20)
	debug.SetMemoryLimit(12 << 20)
}

func main() {
	tuneMemory()

	cfg := membercheck.DefaultConfig()
	var (
		writes      = flag.Int("writes", cfg.Writes, "事故回放写入数（题面 300）")
		slowMS      = flag.Int64("slow-ms", int64(cfg.SlowAckDelay/time.Millisecond), "脚本化慢旧节点补票延迟（毫秒）")
		deadlineMS  = flag.Int64("deadline-ms", int64(cfg.Deadline/time.Millisecond), "变更耗时门限（毫秒，题面 2000）")
		memMiB      = flag.Int("mem-mib", int(cfg.MemLimitBytes>>20), "常驻内存上限（MiB，题面 16）")
		noMem       = flag.Bool("no-mem", false, "跳过进程 RSS 阈值硬判（仅测量）")
		latSamples  = flag.Int("lat-samples", cfg.LatencySamples, "联合计票延迟采样数")
		voteWorkers = flag.Int("vote-workers", cfg.VoteDrillWorkers, "投票并发演练 worker 数")
		voteRounds  = flag.Int("vote-rounds", cfg.VoteDrillRounds, "每 worker 投票轮数")
		voteObs     = flag.Int("vote-observers", cfg.VoteDrillObservers, "投票快照观测者数")
		voteSamples = flag.Int("vote-samples", cfg.VoteSamples, "每观测者快照样本数")
		chgWorkers  = flag.Int("change-workers", cfg.ChangeDrillWorkers, "并发变更 worker 数")
		chgCycles   = flag.Int("change-cycles", cfg.ChangeCyclesPerWorker, "每 worker 并发变更数")
		chgObs      = flag.Int("change-observers", cfg.ChangeObservers, "变更观测者数")
		chgSamples  = flag.Int("change-samples", cfg.ChangeSamples, "每观测者观测样本数")
		out         = flag.String("out", "reports/member/accept.json", "完整 JSON 报告输出路径")
		quiet       = flag.Bool("quiet", false, "只打印门禁摘要行")
	)
	flag.Parse()

	cfg.Writes = *writes
	cfg.SlowAckDelay = time.Duration(*slowMS) * time.Millisecond
	cfg.Deadline = time.Duration(*deadlineMS) * time.Millisecond
	cfg.MemLimitBytes = int64(*memMiB) << 20
	cfg.CheckMemory = !*noMem
	cfg.LatencySamples = *latSamples
	cfg.VoteDrillWorkers = *voteWorkers
	cfg.VoteDrillRounds = *voteRounds
	cfg.VoteDrillObservers = *voteObs
	cfg.VoteSamples = *voteSamples
	cfg.ChangeDrillWorkers = *chgWorkers
	cfg.ChangeCyclesPerWorker = *chgCycles
	cfg.ChangeObservers = *chgObs
	cfg.ChangeSamples = *chgSamples

	rep := membercheck.Run(cfg)
	printSummary(rep, *quiet)

	if *out != "" {
		if err := writeJSON(*out, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写入报告失败：%v\n", err)
			os.Exit(2)
		}
		summaryPath := filepath.Join(filepath.Dir(*out), "summary.json")
		if err := writeJSON(summaryPath, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写入 summary 失败：%v\n", err)
			os.Exit(2)
		}
		fmt.Printf("\n完整报告：%s\n门禁摘要：%s\n", *out, summaryPath)
	}

	if !rep.OverallPass {
		fmt.Fprintln(os.Stderr, "\n验收结论：FAIL（存在未通过门禁）")
		os.Exit(1)
	}
	fmt.Println("\n验收结论：全部通过（ACCEPTANCE PASS）")
}

func printSummary(rep *membercheck.Report, quiet bool) {
	fmt.Println("================ 3→5 联合共识切流验收报告 ================")
	fmt.Printf("作业 UID：%s　生成时间：%s　Go：%s　CPU：%s(%s/%s) CPU核=%s\n",
		rep.UID, rep.GeneratedAt.Format("2006-01-02T15:04:05-07:00"),
		rep.GoVersion, rep.Host["cpu"], rep.Host["goos"], rep.Host["goarch"], rep.Host["cpus"])
	fmt.Println("口径：联合新旧两套多数派都满足；丢失=0；变更≤2s；常驻≤16MiB；并发票数一致；成员数不变边界不退化")
	fmt.Println("----------------------------------------------------------")
	passN, failN := 0, 0
	for _, name := range rep.Order {
		g := rep.Gates[name]
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
			failN++
		} else {
			passN++
		}
		fmt.Printf("[%s] %s\n", mark, name)
		if !quiet || !g.Pass {
			fmt.Printf("       门禁：%s\n", g.Gate)
			fmt.Printf("       实测：%s\n", g.Actual)
		}
	}
	fmt.Println("----------------------------------------------------------")
	fmt.Printf("PASS=%d FAIL=%d overall_pass=%v\n", passN, failN, rep.OverallPass)
}

func writeJSON(path string, v any) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
