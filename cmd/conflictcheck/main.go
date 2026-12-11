// Command conflictcheck 是冲突解决故障修复的验收驱动：
// 运行 internal/conflict.RunAcceptance 的全部实测项，打印中文摘要，
// 并把 JSON 报告写入 --out（默认 artifacts/conflictcheck-report.json）。
// 任一验收项不通过时以非零状态退出，供 scripts/acceptance.sh / 评测器调用。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"gostore/internal/conflict"
)

func main() {
	var (
		writes     = flag.Int("writes", 1200, "并发写入次数（事故规模 1200）")
		reads      = flag.Int("reads", 1200, "结算后并发读次数（事故规模 1200）")
		orders     = flag.Int("orders", 16, "不同到达顺序的抽样数")
		rounds     = flag.Int("rounds", 32, "相同时钟边界收敛轮数")
		memLimitMB = flag.Int("mem-mb", 16, "常驻内存上限（MiB）")
		out        = flag.String("out", "artifacts/conflictcheck-report.json", "JSON 报告输出路径（空则不写）")
		noMem      = flag.Bool("no-mem", false, "跳过进程 RSS 阈值检查")
	)
	flag.Parse()

	cfg := conflict.DefaultAcceptanceConfig()
	cfg.Writes = *writes
	cfg.Reads = *reads
	cfg.Orders = *orders
	cfg.BoundaryRounds = *rounds
	cfg.MemoryLimitBytes = int64(*memLimitMB) << 20
	cfg.CheckMemory = !*noMem

	rep := conflict.RunAcceptance(cfg)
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

func printSummary(r *conflict.Report) {
	fmt.Println("================ 冲突解决故障验收报告 ================")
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
		fmt.Printf("\n[对照] 修复前按参数顺序取胜：副本 A=%q 副本 B=%q 确认=%q 不一致读=%d/%d\n",
			b.ReplicaAValue, b.ReplicaBValue, b.ConfirmedValue, b.ReadMismatches, b.Reads)
	}
	fmt.Println("--------------------------------------------------")
}

func writeJSON(path string, v any) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}
