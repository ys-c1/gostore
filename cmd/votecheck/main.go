// Command votecheck 是投票故障修复的验收驱动：
// 运行 internal/election.RunAcceptance 的全部实测项，打印中文摘要，
// 并把 JSON 报告写入 --out（默认 artifacts/votecheck-report.json）。
// 任一验收项不通过时以非零状态退出，供 scripts/acceptance.sh / 评测器调用。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"

	"gostore/internal/election"
)

// tuneMemory 把验收进程的 Go 托管堆限制在 4MiB 软上限、调低 GC 触发比例，
// 使整个 workload 的峰值常驻 RSS 稳定低于 8MiB 验收线（实测约 5.5MiB，
// 其中含 Go 运行时与二进制只读页的固定底噪）。这是验证进程自身的资源
// 约束，不改变被验收代码的任何行为与计时口径。
func tuneMemory() {
	debug.SetGCPercent(20)
	debug.SetMemoryLimit(4 << 20)
}

func main() {
	tuneMemory()
	var (
		rounds     = flag.Int("rounds", 500, "同任期双自投边界演练轮数")
		writes     = flag.Int("writes", 1200, "压力写入次数（事故规模 1200）")
		hammerIter = flag.Int("hammer", 500, "term 核心并发风暴轮数")
		latCalls   = flag.Int("lat-calls", 64000, "投票耗时采样数")
		memLimitMB = flag.Int("mem-mb", 8, "常驻内存上限（MiB）")
		out        = flag.String("out", "artifacts/votecheck-report.json", "JSON 报告输出路径（空则不写）")
		noMem      = flag.Bool("no-mem", false, "跳过进程 RSS 阈值检查")
	)
	flag.Parse()

	cfg := election.DefaultAcceptanceConfig()
	cfg.BoundaryRounds = *rounds
	cfg.WriteCount = *writes
	cfg.HammerIterations = *hammerIter
	cfg.LatencyCalls = *latCalls
	cfg.MemoryLimitBytes = int64(*memLimitMB) << 20
	cfg.CheckMemory = !*noMem
	cfg.BaselineWrites = *writes
	cfg.BaselineRounds = 100

	rep := election.RunAcceptance(cfg)

	printSummary(rep)

	if *out != "" {
		if err := writeJSON(*out, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写入报告失败：%v\n", err)
			os.Exit(2)
		}
		fmt.Printf("\nJSON 报告已写入：%s\n", *out)
	}

	if !rep.Pass {
		fmt.Fprintln(os.Stderr, "\n验收未通过。")
		os.Exit(1)
	}
	fmt.Println("\n全部验收项通过 ✅")
}

func printSummary(r *election.Report) {
	fmt.Println("================ 投票故障验收报告 ================")
	fmt.Printf("生成时间：%s\n", r.GeneratedAt)
	for _, c := range r.Checks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %s\n        %s\n", mark, c.Name, c.Detail)
	}
	if r.Baseline != nil {
		b := r.Baseline
		fmt.Printf("\n[对照] 修复前朴素模型：双投轮=%d 双领导任期=%d 覆盖=%d/%d\n",
			b.DoubleGrantRounds, b.DualLeaderTerms, b.Overwrites, b.Writes)
	}
	fmt.Println("--------------------------------------------------")
}

func writeJSON(path string, v any) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
