// Command reconcheck 是块级分层对账的验收驱动：
//
//	go run ./cmd/reconcheck --profile accept --out reports/reconcile/accept-report.json
//	go run ./cmd/reconcheck --profile full   --out reports/reconcile/full-report.json
//
// profile:
//
//	smoke  ：1MiB 夹具，秒级，供 go test 编排复用；
//	accept ：128MiB 夹具 + 多差异形态 + 旧方案真实对照 + 12 路并发，
//	         并对本驱动进程强制执行 64MiB VmHWM 门；
//	full   ：真实 2×60GiB 工作负载，事故同构布局（每 1GiB 段一个坏块），
//	         实测 ≤5 分钟、≤1.2×、≤64MiB、并发一致、完全一致边界不退化。
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"runtime/debug"
	"strings"
	"time"

	"gostore/internal/reconcile"
)

func main() {
	profile := flag.String("profile", reconcile.ProfileAccept, "验收规模: smoke|accept|full")
	dataDir := flag.String("data-dir", "", "夹具目录（默认按 profile 取 ~/recon-data-gostore-reconcile）")
	out := flag.String("out", "", "JSON 报告输出路径（默认 reports/reconcile/<profile>-report.json）")
	concurrency := flag.Int("concurrency", 0, "并发核对会话数（0 用 profile 默认）")
	memLimitMiB := flag.Int("mem-limit-mib", 0, "可选：设置 Go 软内存上限（MiB），0 表示不调参、按自然 VmHWM 计量")
	flag.Parse()

	if *memLimitMiB > 0 {
		debug.SetMemoryLimit(int64(*memLimitMiB) << 20)
	}

	dir := *dataDir
	if dir == "" {
		dir = reconcile.DefaultDataDir(*profile)
	}
	outPath := *out
	if outPath == "" {
		outPath = fmt.Sprintf("reports/reconcile/%s-report.json", *profile)
	}

	fmt.Printf("=== gostore 块级对账验收 profile=%s ===\n", *profile)
	fmt.Printf("数据目录: %s\n报告输出: %s\n", dir, outPath)
	fmt.Printf("开始时间: %s\n", time.Now().Format("2006-01-02 15:04:05"))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rep, err := reconcile.RunAcceptance(ctx, reconcile.Options{
		Profile:       *profile,
		DataDir:       dir,
		EnforceMemory: true, // 驱动是独立精简二进制，64MiB 门按其 VmHWM 裁决
		Concurrency:   *concurrency,
	})
	if err != nil && rep == nil {
		fmt.Fprintf(os.Stderr, "验收编排失败: %v\n", err)
		os.Exit(2)
	}

	if werr := rep.WriteJSON(outPath); werr != nil {
		fmt.Fprintf(os.Stderr, "写报告失败: %v\n", werr)
		os.Exit(2)
	}

	printSummary(rep)
	fmt.Printf("\nJSON 报告已写入: %s\n", outPath)

	if err != nil {
		fmt.Fprintf(os.Stderr, "编排过程中出现错误（已记录到报告）: %v\n", err)
		os.Exit(1)
	}
	if !rep.Pass {
		os.Exit(1)
	}
}

func printSummary(r *reconcile.AcceptanceReport) {
	fmt.Printf("\n--- 场景实测 ---\n")
	for _, s := range r.Scenarios {
		fmt.Printf("  [%s] %-24s size=%dMiB blocks=%d diff=%d(%dMiB) wire=%dB ratio=%.5f elapsed=%dms tp=%.0fMiB/s equal=%v\n",
			r.Profile, s.Name, s.SizeBytes>>20, s.TotalBlocks, s.DiffBlocks, s.DiffBytes>>20,
			s.WireBytes, s.Ratio, s.ElapsedMS, s.ThroughputMiBPerS, s.RepairedEqual)
	}
	if r.Concurrency != nil {
		c := r.Concurrency
		fmt.Printf("  [concurrency] sessions=%d consistent=%d mismatch=%d repairFail=%d rootMismatch=%d maxSession=%dms\n",
			c.Sessions, c.ConsistentSessions, c.Mismatches, c.RepairFailures, c.RootMismatches, c.MaxSessionElapsedMS)
	}
	if r.Baseline != nil && r.Baseline.OldPlan != nil {
		b := r.Baseline
		fmt.Printf("  [legacy] old 1GiB-segment retransmit=%dB (%d segments) vs new wire=%dB -> %.1fx\n",
			b.OldPlan.RetransmitBytes, b.OldPlan.DiffSegmentCnt, b.NewWireBytes, b.OldOverNewX)
	}
	m := r.Memory
	fmt.Printf("  [memory] VmHWM=%.1fMiB VmRSS=%.1fMiB HeapAlloc=%.1fMiB limit=64MiB enforced=%v\n",
		float64(m.HWMBytes)/1048576, float64(m.RSSBytes)/1048576, float64(m.HeapAllocBytes)/1048576, m.Enforced)

	fmt.Printf("\n--- 验收门限 ---\n")
	allPass := true
	for _, g := range r.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
			allPass = false
		}
		val := formatGateValue(g)
		fmt.Printf("  [%s] %s | value=%s limit=%s\n", mark, g.Name, val, formatLimit(g))
		if strings.TrimSpace(g.Detail) != "" {
			fmt.Printf("         %s\n", g.Detail)
		}
	}
	fmt.Printf("\n总体结论: %s（耗时 %dms）\n", map[bool]string{true: "全部通过 ✅", false: "存在未通过门限 ❌"}[r.Pass && allPass], r.DurationMS)
}

func formatGateValue(g reconcile.Gate) string {
	switch g.Unit {
	case "bytes":
		return fmt.Sprintf("%.0f B (%.2f MiB)", g.Value, g.Value/1048576)
	case "s":
		return fmt.Sprintf("%.1f s", g.Value)
	case "x":
		return fmt.Sprintf("%.2f x", g.Value)
	default:
		return fmt.Sprintf("%.3f", g.Value)
	}
}

func formatLimit(g reconcile.Gate) string {
	switch g.Unit {
	case "bytes":
		return fmt.Sprintf("%.0f B (%.0f MiB)", g.Limit, g.Limit/1048576)
	case "s":
		return fmt.Sprintf("%.0f s", g.Limit)
	case "x":
		return fmt.Sprintf("%.0f x", g.Limit)
	default:
		return fmt.Sprintf("%.3f", g.Limit)
	}
}
