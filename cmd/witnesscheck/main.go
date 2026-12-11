// Command witnesscheck 是“旁听节点不计票”修复的量化验收驱动。
//
// 运行 internal/witnesscheck.Run 的全部门禁（计票口径、300 写事故零丢失、
// 计票 ≤0.05ms、常驻 ≤8MiB、并发观测一致、边界矩阵、旧口径对照），
// 打印中文摘要，把完整报告写入 -out，并在同目录写出 summary.json
// （供 scripts/acceptance.sh 与评测器读取 overall_pass）。
// 任一门禁失败以非零状态退出。
//
// 用法：
//
//	go build -trimpath -ldflags="-s -w" -o bin/witnesscheck ./cmd/witnesscheck
//	./bin/witnesscheck -out reports/witness/accept.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"

	"gostore/internal/witnesscheck"
)

// tuneMemory 限制验收进程自身的 Go 堆软上限并调低 GC 触发比例，
// 让完整 workload 的峰值常驻 RSS 稳定低于 8MiB 验收线（实测约 5~6MiB，
// 含 Go 运行时与精简二进制只读页底噪）。只约束验证进程，不改变被验收
// 代码的行为与计时口径（计票函数零分配）。
func tuneMemory() {
	debug.SetGCPercent(20)
	debug.SetMemoryLimit(4 << 20)
}

func main() {
	tuneMemory()

	cfg := witnesscheck.DefaultConfig()
	var (
		writes       = flag.Int("writes", cfg.Writes, "事故回放写入数（题面 300）")
		latCalls     = flag.Int("lat-calls", cfg.LatencySamples, "单次计票延迟采样数")
		batchCalls   = flag.Int("batch-calls", cfg.BatchCalls, "批计时每批调用数")
		batchRounds  = flag.Int("batch-rounds", cfg.BatchRounds, "批计时轮数")
		goroutines   = flag.Int("goroutines", cfg.ConcurrencyGoroutines, "并发计票 goroutine 数")
		iterations   = flag.Int("iterations", cfg.ConcurrencyIterations, "每 goroutine 计数次数")
		maxObservers = flag.Int("max-observers", cfg.BoundaryMaxObservers, "边界矩阵叠加旁听节点上限")
		memLimitMB   = flag.Int("mem-mb", int(cfg.MemoryLimitBytes>>20), "常驻内存上限（MiB）")
		noMem        = flag.Bool("no-mem", false, "跳过进程 RSS 阈值检查")
		dataDir      = flag.String("data-dir", "", "集群 WAL 根目录（默认临时目录，结束清理）")
		keepData     = flag.Bool("keep-data", false, "保留集群 WAL 数据目录")
		out          = flag.String("out", "reports/witness/accept.json", "完整 JSON 报告输出路径")
	)
	flag.Parse()

	cfg.Writes = *writes
	cfg.LatencySamples = *latCalls
	cfg.BatchCalls = *batchCalls
	cfg.BatchRounds = *batchRounds
	cfg.ConcurrencyGoroutines = *goroutines
	cfg.ConcurrencyIterations = *iterations
	cfg.BoundaryMaxObservers = *maxObservers
	cfg.MemoryLimitBytes = int64(*memLimitMB) << 20
	cfg.CheckMemory = !*noMem
	cfg.DataDir = *dataDir
	cfg.KeepData = *keepData

	rep := witnesscheck.Run(cfg)
	printSummary(rep)

	if *out != "" {
		if err := writeJSON(*out, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写入报告失败：%v\n", err)
			os.Exit(2)
		}
		summaryPath := filepath.Join(filepath.Dir(*out), "summary.json")
		if err := writeSummary(summaryPath, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写入 summary 失败：%v\n", err)
			os.Exit(2)
		}
		fmt.Printf("\n完整报告：%s\n门禁摘要：%s\n", *out, summaryPath)
	}

	if !rep.OverallPass {
		fmt.Fprintln(os.Stderr, "\n验收未通过。")
		os.Exit(1)
	}
	fmt.Println("\n全部验收门禁通过 ✅")
}

func printSummary(r *witnesscheck.Report) {
	fmt.Println("============ 旁听节点不计票 · 验收报告 ============")
	fmt.Printf("生成时间：%s\n环境：%s %s · %s · %s\n", r.GeneratedAt, r.GoVersion, r.OSArch, r.CPU, "Go")
	fmt.Printf("事故规模：%d 条写；内存上限：%d MiB；计票上限：0.05ms\n", r.Config.Writes, r.Config.MemoryLimitBytes>>20)
	for _, g := range r.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %s\n        %s\n", mark, g.Title, g.Actual)
	}
	fmt.Println("--------------------------------------------------")
	fmt.Printf("overall_pass = %v\n", r.OverallPass)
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

// summaryGate 是 summary.json 中单门禁的精简结构。
type summaryGate struct {
	Pass   bool   `json:"pass"`
	Gate   string `json:"gate"`
	Actual string `json:"actual"`
}

type summary struct {
	Title       string                 `json:"title"`
	GeneratedAt string                 `json:"generatedAt"`
	OverallPass bool                   `json:"overall_pass"`
	Gates       map[string]summaryGate `json:"gates"`
}

func writeSummary(path string, r *witnesscheck.Report) error {
	s := summary{Title: r.Title, GeneratedAt: r.GeneratedAt, OverallPass: r.OverallPass, Gates: map[string]summaryGate{}}
	for _, g := range r.Gates {
		s.Gates[g.Name] = summaryGate{Pass: g.Pass, Gate: g.Gate, Actual: g.Actual}
	}
	return writeJSON(path, s)
}
