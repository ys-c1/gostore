// Command vclockcheck 是向量时钟因果修复的独立验收驱动。
//
// 它在单独进程里运行 internal/vclock 的完整验收引擎，按题目口径逐条闸门：
// 300 条事故零误判、因果判定与独立 DAG 预言机 100% 一致、
// Compare 平均耗时 <= 0.05ms、进程峰值常驻 VmHWM <= 16MiB、
// 并发写向量收敛、单节点写入边界不退化。
//
// 用法：
//
//	go run ./cmd/vclockcheck [--out artifacts/vclock-report.json] [flags]
//	go build -o vclockcheck ./cmd/vclockcheck && ./vclockcheck
//
// 任一验收口径失败时退出码非 0，便于 scripts/verify_vclock.sh 与平台验证脚本直接判定。
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"gostore/internal/vclock"
)

func main() {
	cfg := vclock.DefaultConfig()

	seed := flag.Int64("seed", cfg.Seed, "随机回放种子（固定种子保证可复现）")
	incidentKeys := flag.Int("incident-keys", cfg.IncidentKeys, "事故回放元数据条数（题目为 300）")
	randomPairs := flag.Int("random-pairs", cfg.RandomPairs, "纯时钟差分对数")
	simEvents := flag.Int("sim-events", cfg.SimEvents, "DAG 随机回放事件数")
	latencyCalls := flag.Int("latency-calls", cfg.LatencyCalls, "耗时测量比较次数")
	concG := flag.Int("concurrency-goroutines", cfg.ConcurrencyGoroutines, "并发写节点/goroutine 数")
	concW := flag.Int("concurrency-writes", cfg.ConcurrencyWrites, "每 goroutine 写入次数")
	memLimitMB := flag.Int64("memory-limit-mb", 16, "常驻内存上限（MiB）")
	out := flag.String("out", "artifacts/vclock-report.json", "JSON 证据报告输出路径（空串表示不写文件）")
	uid := flag.String("uid", "reczz28kB04xOBAE", "任务 UID（写入报告便于平台归档）")
	flag.Parse()

	cfg.Seed = *seed
	cfg.IncidentKeys = *incidentKeys
	cfg.RandomPairs = *randomPairs
	cfg.SimEvents = *simEvents
	cfg.LatencyCalls = *latencyCalls
	cfg.ConcurrencyGoroutines = *concG
	cfg.ConcurrencyWrites = *concW
	cfg.MemoryLimitBytes = *memLimitMB << 20
	cfg.CheckMemory = true // 独立驱动进程开启 VmHWM 硬闸门

	rep := vclock.RunAcceptance(cfg)
	rep.UID = *uid

	fmt.Printf("===== 向量时钟因果验收（UID=%s seed=%d）=====\n", *uid, cfg.Seed)
	for i, c := range rep.Checks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}
		fmt.Printf("[%d/%d] %s %s\n       %s\n", i+1, len(rep.Checks), mark, c.Name, c.Detail)
	}
	fmt.Println("--------------------------------------------------")
	fmt.Printf("因果核对：%d 组，不一致 %d，正确率 %.4f%%\n",
		rep.OracleChecks, rep.OracleMismatches, rep.CorrectRate)
	fmt.Printf("比较耗时：平均 %.1f ns/op (%.6f ms)，p50=%.0f ns p99=%.0f ns（上限 50000 ns = 0.05 ms）\n",
		rep.CompareNSOp, rep.CompareNSOp/1e6, rep.CompareP50NS, rep.CompareP99NS)
	fmt.Printf("常驻内存：VmRSS=%.2f MiB VmHWM=%.2f MiB HeapAlloc=%.2f MiB（上限 %.0f MiB）\n",
		float64(rep.RSSBytes)/1048576, float64(rep.HWMBytes)/1048576,
		float64(rep.HeapAllocBytes)/1048576, float64(cfg.MemoryLimitBytes)/1048576)

	if *out != "" {
		data, err := rep.ToJSON()
		if err != nil {
			fmt.Fprintf(os.Stderr, "序列化报告失败：%v\n", err)
			os.Exit(2)
		}
		if dir := filepath.Dir(*out); dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				fmt.Fprintf(os.Stderr, "创建报告目录失败：%v\n", err)
				os.Exit(2)
			}
		}
		if err := os.WriteFile(*out, data, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "写报告失败：%v\n", err)
			os.Exit(2)
		}
		fmt.Printf("JSON 证据已写入：%s\n", *out)
	}

	if !rep.Pass {
		fmt.Println("验收结果：FAIL")
		os.Exit(1)
	}
	fmt.Println("验收结果：PASS（因果 100% 正确 / 误判 0 / 比较 <0.05ms / 常驻 <16MiB / 并发一致 / 单写边界不退化）")
}
