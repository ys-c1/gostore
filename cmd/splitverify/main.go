// Command splitverify 是分片分裂题面的量化验收门禁。
//
// 它调用 internal/split 的同一套验收场景引擎（go test 也走它），
// 额外用 /proc/self/status 的真实读数卡 32MiB 常驻内存门，
// 把结构化报告写入 JSON，并按门禁结果退出：0 全通过；1 有门禁失败；2 夹具本身出错。
//
// 用法：
//
//	go run ./cmd/splitverify [-out reports/split/split-report.json]
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	"gostore/internal/split"
)

func main() {
	out := flag.String("out", "reports/split/split-report.json", "JSON 验收报告输出路径")
	flag.Parse()

	rep, err := split.RunAcceptance()
	if err != nil {
		fmt.Fprintf(os.Stderr, "splitverify: 验收场景执行失败（夹具错误）: %v\n", err)
		os.Exit(2)
	}

	// 内存门在场景结束、GC 之后测量，反映验收进程的常驻/峰值内存。
	runtime.GC()
	runtime.GC()
	rss, hwm, ok := split.ProcessRSS()
	rep.ApplyMemoryGate(rss, hwm, ok)

	printSummary(rep)

	if dir := filepath.Dir(*out); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "splitverify: 创建报告目录失败: %v\n", err)
			os.Exit(2)
		}
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "splitverify: 序列化报告失败: %v\n", err)
		os.Exit(2)
	}
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "splitverify: 写报告失败: %v\n", err)
		os.Exit(2)
	}
	fmt.Printf("\n报告已写入：%s\n", *out)

	if !rep.Pass {
		fmt.Println("结果：FAIL（存在未通过门禁）")
		os.Exit(1)
	}
	fmt.Println("结果：PASS（全部硬门通过）")
}

func printSummary(r *split.AcceptanceReport) {
	fmt.Println("===== gostore 分片分裂验收（达到上限即分裂 / 零写失败 / ≤200ms / ≤32MiB）=====")
	fmt.Printf("[边界] 上限 L=%d：写到 %d 键(=L-1)时不分裂；第 %d 键(==L)触发 split，分裂后片数=%d\n",
		r.Limit, r.BoundaryKeysBeforeLimit, r.Limit, r.BoundaryShardsAtLimit)
	fmt.Printf("       纯判定边界：ShouldSplit(%d/%d)=%v（应 false），ShouldSplit(%d/%d)=%v（应 true）；读回 %d/%d\n",
		r.Limit-1, r.Limit, r.BoundaryDecisionBelow, r.Limit, r.Limit, r.BoundaryDecisionAtEquality,
		r.BoundaryVerifiedKeys, r.Limit)
	fmt.Printf("[并发风暴] %d 写者 × %d = %d 键：写失败=%d，逐键读回=%d/%d，采样=%d 次，一致性违规=%d，耗时=%.2fms\n",
		r.StormWriters, r.StormKeysPerWriter, r.StormTotalKeys, r.StormWriteFailures,
		r.StormVerifiedKeys, r.StormTotalKeys, r.StormSamples, r.StormConsistencyViolations,
		float64(r.StormWallNs)/1e6)
	fmt.Printf("[300 窗口] Limit=%d，屏障并发 %d 键：写失败=%d，读回=%d/%d，采样违规=%d\n",
		r.WindowLimit, r.WindowKeys, r.WindowWriteFailures, r.WindowVerifiedKeys, r.WindowKeys, r.WindowViolations)
	fmt.Printf("[分裂耗时] 分裂总数=%d；max=%.3fms p99=%.3fms mean=%.3fms（硬门 ≤200ms，按最大值卡）；%d 键探针=%.3fms\n",
		r.SplitCount,
		float64(r.MaxSplitNs)/1e6, float64(r.P99SplitNs)/1e6, float64(r.MeanSplitNs)/1e6,
		r.ProbeKeys, float64(r.ProbeSplitNs)/1e6)
	if r.MemoryReadOK {
		fmt.Printf("[常驻内存] VmRSS=%.2f MiB，VmHWM=%.2f MiB（硬门 ≤32 MiB）\n",
			float64(r.MemoryRSSBytes)/(1<<20), float64(r.MemoryHWMBytes)/(1<<20))
	} else {
		fmt.Println("[常驻内存] 无法读取 /proc/self/status —— 内存门判 FAIL")
	}
	fmt.Printf("[旧缺陷对照] 旧阈值 2L：ShouldSplit(%d/%d)=%v（应 false），ShouldSplit(%d/%d)=%v（应 true）；窗口内 %d 次写旧片失败=%d（锚点复现 canary=%v）\n",
		r.Limit, r.Limit, r.LegacyDecisionAtLimit,
		2*r.Limit, r.Limit, r.LegacyDecisionAtDouble,
		r.LegacyWindowWrites, r.LegacyFailures, r.LegacyCanaryOK)
	fmt.Println("------------------------------------------------------------------------")
	for _, g := range r.Gates {
		mark := "PASS"
		if !g.Pass {
			mark = "FAIL"
		}
		fmt.Printf("[%s] %s\n       %s\n", mark, g.Name, g.Detail)
	}
}
