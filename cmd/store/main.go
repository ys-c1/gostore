package main

import (
	"fmt"
	"os"

	"gostore/internal/failover"
	"gostore/internal/quorum"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore <quorum|failover>")
		os.Exit(2)
	}

	switch os.Args[1] {
	case "quorum":
		fmt.Println("quorum5", quorum.Quorum(5))
		fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
	case "failover":
		os.Exit(runFailoverDemo())
	case "-h", "--help", "help":
		fmt.Println("usage: gostore <quorum|failover>")
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q（可用：quorum, failover）\n", os.Args[1])
		os.Exit(2)
	}
}

// runFailoverDemo 现场回放节点故障事故：先打印旧缺陷路径复现的坏指标，
// 再打印修复后策略的达标指标。任一硬门不满足则以非零码退出，
// 供平台验证脚本与 scripts/verify.sh 直接作为门禁使用。
func runFailoverDemo() int {
	res := failover.RunIncident()
	boundary := failover.RunZeroDurationBoundary()

	fmt.Println("== 节点故障切换事故验收演示 ==")
	fmt.Printf("事故形状：主节点 t=0 故障；%d 个请求以 120QPS 落在旧逻辑 %dms 检测窗口内；"+
		"恢复序列含 %d 次假恢复抖动\n",
		failover.IncidentRequestCount, failover.LegacyDetectThresholdMs, failover.LegacyFlapFailbacks)
	fmt.Printf("旧路径对照：切换@%dms（10 秒延迟）；窗口内失败请求=%d/%d；恢复后立即切回=%d 次\n",
		res.LegacySwitchAtMs, res.LegacyWave.ClientFailures, res.LegacyWave.Requests, res.LegacyFailbacks)
	fmt.Printf("修复路径：确定性探测下切换时延=%dms（门限 %dms）；1200 请求客户端失败=%d"+
		"（节点尝试失败 %d，透明重试吸收 %d）；切回=%d（迟滞稳定窗口 %dms 吸收 5 次抖动）\n",
		res.FixedSwitchDelayMs, failover.AcceptSwitchDeadlineMs,
		res.FixedWaveSummary.ClientFailures, res.FixedWaveSummary.AttemptFailures,
		res.FixedWaveSummary.RetriedSuccesses, res.FixedHealth.Failbacks,
		failover.DefaultPolicy().FailbackSettleMs,
	)
	fmt.Printf("零时长边界：零长度故障区间 + 同毫秒失败/恢复 → 切换 failover=%d failback=%d，请求失败=%d\n",
		boundary.Failovers, boundary.Failbacks, boundary.ClientFailures)

	ok := res.LegacySwitchAtMs == failover.LegacyDetectThresholdMs &&
		res.LegacyWave.ClientFailures == int64(failover.IncidentRequestCount) &&
		res.LegacyFailbacks == int64(failover.LegacyFlapFailbacks) &&
		res.FixedSwitchDelayMs >= 0 && res.FixedSwitchDelayMs <= failover.AcceptSwitchDeadlineMs &&
		res.FixedWaveSummary.ClientFailures == 0 &&
		res.FixedHealth.Failbacks <= failover.MaxAcceptableFailbacks &&
		boundary.SameTimestampNoSwitch && boundary.Failovers == 0 && boundary.ClientFailures == 0

	if !ok {
		fmt.Println("演示结论：存在验收门未通过 ❌")
		return 1
	}
	fmt.Println("演示完成：3 秒内切换、失败请求 0、切回 ≤1、零时长边界不退化 ✅")
	fmt.Println("并发计数一致性与 16MB 内存门由 `go run ./cmd/failoververify` 与 `go test -race ./internal/failover/` 验证")
	return 0
}
