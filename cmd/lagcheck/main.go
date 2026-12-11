// Command lagcheck 是跨地域复制滞后/积压/切换修复的验收驱动：
// 运行 internal/crossdc.RunAcceptance 的全部实测项，打印中文摘要，
// 并把 JSON 报告写入 --out（默认 artifacts/lagcheck-report.json）。
// 任一验收项不通过时以非零状态退出，供 scripts/acceptance.sh 与
// 平台验证脚本调用。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"gostore/internal/crossdc"
)

func main() {
	var (
		steadyMs     = flag.Int64("steady-ms", crossdc.DefaultAcceptanceConfig().SteadyMs, "稳态演练时长（虚拟毫秒）")
		switchRounds = flag.Int("rounds", crossdc.DefaultAcceptanceConfig().SwitchRounds, "零丢失切换轮数")
		observers    = flag.Int("observers", crossdc.DefaultAcceptanceConfig().Observers, "并发滞后观测者数")
		memLimitMB   = flag.Int("mem-mb", 16, "常驻内存上限（MiB）")
		out          = flag.String("out", "artifacts/lagcheck-report.json", "JSON 报告输出路径（空则不写）")
		noMem        = flag.Bool("no-mem", false, "跳过进程 RSS 阈值检查")
		fast         = flag.Bool("fast", false, "使用缩小参数（冒烟用）")
	)
	flag.Parse()

	cfg := crossdc.DefaultAcceptanceConfig()
	if *fast {
		cfg = crossdc.FastAcceptanceConfig()
	}
	cfg.SteadyMs = *steadyMs
	cfg.SwitchRounds = *switchRounds
	cfg.Observers = *observers
	cfg.MemoryLimitBytes = int64(*memLimitMB) << 20
	cfg.CheckMemory = !*noMem

	rep := crossdc.RunAcceptance(cfg)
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

func printSummary(r *crossdc.Report) {
	fmt.Println("================ 跨地域复制验收报告 ================")
	fmt.Printf("生成时间：%s\n", r.GeneratedAt)
	for _, c := range r.Checks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %s\n        %s\n", mark, c.Name, c.Detail)
	}
	s := r.Steady
	fmt.Printf("\n[稳态] 写入=%d 最大滞后=%dms 最大积压=%d 最大队首年龄=%dms 最大在途批次=%d\n",
		s.Writes, s.MaxLagMs, s.MaxPending, s.MaxHeadAgeMs, s.MaxInFlight)
	f := r.Failover
	fmt.Printf("[切换] 轮数=%d 写入=%d 丢失=%d 拒绝中断中切换=%d 恢复后提升=%d 最大排水=%dms\n",
		f.Rounds, f.TotalWrites, f.TotalLost, f.RefusedDuringPartition, f.RecoveredPromoted, f.MaxDrainMs)
	p := r.Partition
	fmt.Printf("[中断] 闸门检测=%dms 裁决越线=%dms 恢复排水=%dms 恢复丢失=%d 恢复后最大滞后=%dms/积压=%d\n",
		p.GateDetectMs, p.VerdictDetectMs, p.RecoveryDrainMs, p.RecoveryLost, p.PostMaxLagMs, p.PostMaxPending)
	m := r.Memory
	fmt.Printf("[内存] VmHWM=%.2fMiB VmRSS=%.2fMiB HeapAlloc=%.2fMiB 上限=%.0fMiB\n",
		float64(m.HWMBytes)/1048576, float64(m.RSSBytes)/1048576,
		float64(m.HeapAllocBytes)/1048576, float64(m.LimitBytes)/1048576)
	if r.Baseline != nil {
		b := r.Baseline
		fmt.Printf("[对照] 旧模型：积压=%d 队首年龄=%dms 旧健康误判=%v 旧切换丢失=%d；新引擎排水=%dms 丢失=%d\n",
			b.OldFeederQueue, b.OldHeadAgeMs, b.OldHealthyVerdict, b.OldLost, b.FixedDrainMs, b.FixedLost)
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
