// Command crashrecverify 是 internal/crashrec 验收口径的独立量化门禁。
//
// 它在一个全新的临时目录里复现题面事故（1000 条已提交前缀 + 1200 条未提交尾），
// 再覆盖全部未提交边界、32 路并发恢复与 5 万尾压力，逐项核对：
//
//	只保留到最后一个已提交索引 / 多余条目为 0 / 恢复耗时 <= 2s /
//	进程峰值常驻内存 VmHWM <= 16MiB / 并发观测索引一致 / 全未提交边界不退化。
//
// 任一硬门失败以退出码 1 结束；通过时打印 GATE 摘要并（可选）写 JSON 报告。
//
// 用法：
//
//	go run ./cmd/crashrecverify [-report reports/crashrec/accept.json]
//	./bin/crashrecverify -report reports/crashrec/accept.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"gostore/internal/crashrec"
)

const (
	committedPrefix       = 1000
	uncommittedIncident   = 1200
	largeUncommitted      = 50_000
	concurrencyGoroutines = 32

	gateRecoveryBudget = 2 * time.Second
	gateRSSBytes       = int64(16 << 20) // 16 MiB，按 /proc VmHWM（峰值常驻）计
)

// Gate 是一条验收硬门的机器可读结果。
type Gate struct {
	Name   string  `json:"name"`
	Pass   bool    `json:"pass"`
	Value  float64 `json:"value"`
	Limit  float64 `json:"limit"`
	Unit   string  `json:"unit"`
	Detail string  `json:"detail"`
}

// Report 是整个门禁运行的 JSON 报告。
type Report struct {
	GeneratedAt time.Time `json:"generated_at"`
	GoVersion   string    `json:"go_version"`
	Host        string    `json:"host"`
	OverallPass bool      `json:"overall_pass"`
	Gates       []Gate    `json:"gates"`
	Memory      Memory    `json:"memory"`
	Timings     []Timing  `json:"timings"`
}

// Memory 是进程内存口径（字节）。
type Memory struct {
	VmRSS          int64  `json:"vmrss_bytes"`
	VmHWM          int64  `json:"vmhwm_bytes"`
	HeapAllocBytes uint64 `json:"heap_alloc_bytes"`
	SysBytes       uint64 `json:"sys_bytes"`
}

// Timing 记录每个恢复场景的耗时。
type Timing struct {
	Scenario string        `json:"scenario"`
	Elapsed  time.Duration `json:"elapsed"`
}

func main() {
	reportPath := flag.String("report", "reports/crashrec/accept.json", "JSON 报告输出路径（空串表示不写）")
	flag.Parse()

	root, err := os.MkdirTemp("", "crashrec-verify-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建临时目录失败:", err)
		os.Exit(2)
	}
	defer os.RemoveAll(root)

	rep := &Report{
		GeneratedAt: time.Now(),
		GoVersion:   runtime.Version(),
		Host:        hostname(),
	}
	pass := true
	addGate := func(g Gate) {
		if !g.Pass {
			pass = false
		}
		rep.Gates = append(rep.Gates, g)
		line := "PASS"
		if !g.Pass {
			line = "FAIL"
		}
		fmt.Printf("[%s] %-46s %s\n", line, g.Name, g.Detail)
	}

	// ---- 场景 1：题面事故形态：1000 已提交 + 1200 未提交 ----
	incDir := filepath.Join(root, "incident")
	seedMust(incDir, committedPrefix, uncommittedIncident, 64)
	incRep, err := crashrec.RecoverDir(incDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "事故场景恢复出错:", err)
		os.Exit(2)
	}
	rep.Timings = append(rep.Timings, Timing{Scenario: "incident-1000+1200", Elapsed: incRep.Elapsed})

	addGate(Gate{
		Name:   "incident_last_committed_index",
		Pass:   incRep.LastCommitted == committedPrefix,
		Value:  float64(incRep.LastCommitted),
		Limit:  float64(committedPrefix),
		Unit:   "index",
		Detail: fmt.Sprintf("LastCommitted=%d want %d", incRep.LastCommitted, committedPrefix),
	})
	addGate(Gate{
		Name:  "incident_excess_entries_zero",
		Pass:  incRep.DroppedFrames == uncommittedIncident && incRep.KeptFrames == committedPrefix,
		Value: float64(incRep.DroppedFrames),
		Limit: 0,
		Unit:  "dropped",
		Detail: fmt.Sprintf("Dropped=%d Kept=%d（要求丢弃 %d、保留 %d）",
			incRep.DroppedFrames, incRep.KeptFrames, uncommittedIncident, committedPrefix),
	})
	addGate(Gate{
		Name:   "incident_recovery_under_2s",
		Pass:   incRep.Elapsed <= gateRecoveryBudget,
		Value:  incRep.Elapsed.Seconds(),
		Limit:  gateRecoveryBudget.Seconds(),
		Unit:   "seconds",
		Detail: fmt.Sprintf("恢复耗时 %s（预算 2s）", incRep.Elapsed),
	})

	// 重启读取对账：未提交键不可见，已提交键值完整。
	if detail, ok := verifyRestartRead(incDir, committedPrefix, uncommittedIncident, 64); !ok {
		addGate(Gate{Name: "incident_restart_reads_no_phantom_data", Pass: false, Detail: detail})
	} else {
		addGate(Gate{Name: "incident_restart_reads_no_phantom_data", Pass: true, Detail: detail})
	}

	// 二次恢复幂等。
	incRep2, err := crashrec.RecoverDir(incDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "二次恢复出错:", err)
		os.Exit(2)
	}
	addGate(Gate{
		Name:   "recovery_idempotent_on_reopen",
		Pass:   incRep2.LastCommitted == committedPrefix && incRep2.DroppedFrames == 0,
		Value:  float64(incRep2.LastCommitted),
		Limit:  float64(committedPrefix),
		Unit:   "index",
		Detail: fmt.Sprintf("二次恢复 LastCommitted=%d Dropped=%d", incRep2.LastCommitted, incRep2.DroppedFrames),
	})

	// ---- 场景 2：全部未提交边界（恰好 1200） ----
	noneDir := filepath.Join(root, "all-uncommitted")
	seedMust(noneDir, 0, uncommittedIncident, 64)
	noneRep, err := crashrec.RecoverDir(noneDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "全未提交场景恢复出错:", err)
		os.Exit(2)
	}
	rep.Timings = append(rep.Timings, Timing{Scenario: "all-uncommitted-1200", Elapsed: noneRep.Elapsed})
	noneOK := noneRep.LastCommitted == -1 && noneRep.DroppedFrames == uncommittedIncident && noneRep.CutBytes == 0
	addGate(Gate{
		Name:  "all_uncommitted_boundary_truncates_all",
		Pass:  noneOK,
		Value: float64(noneRep.LastCommitted),
		Limit: -1,
		Unit:  "index",
		Detail: fmt.Sprintf("LastCommitted=%d Dropped=%d CutBytes=%d 耗时=%s",
			noneRep.LastCommitted, noneRep.DroppedFrames, noneRep.CutBytes, noneRep.Elapsed),
	})
	if rs, err := crashrec.ReadAll(noneDir); err != nil {
		addGate(Gate{Name: "all_uncommitted_reopen_empty", Pass: false, Detail: err.Error()})
	} else {
		addGate(Gate{
			Name:   "all_uncommitted_reopen_empty",
			Pass:   len(rs) == 0,
			Value:  float64(len(rs)),
			Limit:  0,
			Unit:   "records",
			Detail: fmt.Sprintf("截空后重启读到 %d 条", len(rs)),
		})
	}

	// ---- 场景 3：32 路并发恢复同一日志，观测索引一致 ----
	concDir := filepath.Join(root, "concurrent")
	seedMust(concDir, committedPrefix, uncommittedIncident, 64)
	coord := crashrec.NewCoordinator(concDir)
	var wg sync.WaitGroup
	reports := make([]*crashrec.Report, concurrencyGoroutines)
	errs := make([]error, concurrencyGoroutines)
	concStart := time.Now()
	for i := 0; i < concurrencyGoroutines; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reports[i], errs[i] = coord.Recover()
		}(i)
	}
	wg.Wait()
	concWall := time.Since(concStart)
	rep.Timings = append(rep.Timings, Timing{Scenario: fmt.Sprintf("concurrent-%d", concurrencyGoroutines), Elapsed: concWall})

	concConsistent := true
	concDetail := ""
	for i, err := range errs {
		if err != nil {
			concConsistent = false
			concDetail = fmt.Sprintf("goroutine %d 出错: %v", i, err)
			break
		}
		if reports[i].LastCommitted != committedPrefix || reports[i] != reports[0] {
			concConsistent = false
			concDetail = fmt.Sprintf("goroutine %d 观测 index=%d 或 Report 不一致", i, reports[i].LastCommitted)
			break
		}
	}
	if concConsistent {
		concDetail = fmt.Sprintf("%d 路并发全部观测 LastCommitted=%d，同一 Report；墙钟 %s",
			concurrencyGoroutines, reports[0].LastCommitted, concWall)
	}
	addGate(Gate{
		Name:   "concurrent_recovery_index_consistent",
		Pass:   concConsistent,
		Value:  float64(reports[0].LastCommitted),
		Limit:  float64(committedPrefix),
		Unit:   "index",
		Detail: concDetail,
	})

	// ---- 场景 4：5 万未提交压力，验证 2s/16MB 余量与边界不退化 ----
	bigDir := filepath.Join(root, "large-tail")
	seedMust(bigDir, committedPrefix, largeUncommitted, 128)
	bigRep, err := crashrec.RecoverDir(bigDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "压力场景恢复出错:", err)
		os.Exit(2)
	}
	rep.Timings = append(rep.Timings, Timing{Scenario: fmt.Sprintf("tail-%d", largeUncommitted), Elapsed: bigRep.Elapsed})
	addGate(Gate{
		Name:   "large_tail_recovery_under_2s",
		Pass:   bigRep.Elapsed <= gateRecoveryBudget && bigRep.DroppedFrames == largeUncommitted,
		Value:  bigRep.Elapsed.Seconds(),
		Limit:  gateRecoveryBudget.Seconds(),
		Unit:   "seconds",
		Detail: fmt.Sprintf("5 万尾恢复 %s，丢弃 %d 帧", bigRep.Elapsed, bigRep.DroppedFrames),
	})

	// ---- 内存硬门：进程峰值常驻 VmHWM <= 16MiB ----
	rss, hwm := procStatusRSS()
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	rep.Memory = Memory{
		VmRSS:          rss,
		VmHWM:          hwm,
		HeapAllocBytes: ms.HeapAlloc,
		SysBytes:       ms.Sys,
	}
	addGate(Gate{
		Name:  "resident_memory_under_16mb",
		Pass:  hwm <= gateRSSBytes,
		Value: float64(hwm),
		Limit: float64(gateRSSBytes),
		Unit:  "bytes",
		Detail: fmt.Sprintf("VmRSS=%.2f MiB VmHWM=%.2f MiB（硬门 16 MiB）HeapAlloc=%.2f MiB",
			float64(rss)/(1<<20), float64(hwm)/(1<<20), float64(ms.HeapAlloc)/(1<<20)),
	})

	rep.OverallPass = pass
	fmt.Println()
	fmt.Printf("overall_pass = %v（%d 个 gate，%d 个失败）\n", pass, len(rep.Gates), countFail(rep.Gates))

	if *reportPath != "" {
		if err := writeJSON(*reportPath, rep); err != nil {
			fmt.Fprintln(os.Stderr, "写报告失败:", err)
			os.Exit(2)
		}
		fmt.Println("report:", *reportPath)
	}
	if !pass {
		os.Exit(1)
	}
}

// seedMust 造“committed 条已提交前缀 + uncommitted 条未提交尾”的 WAL 并关闭。
func seedMust(dir string, committed, uncommitted, pad int) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		fatal(err)
	}
	w, err := crashrec.OpenWAL(dir)
	if err != nil {
		fatal(err)
	}
	total := committed + uncommitted
	for i := 1; i <= total; i++ {
		rec := crashrec.Record{
			Entry: crashrec.Entry{Index: i, Committed: i <= committed},
			Key:   fmt.Sprintf("key-%06d", i),
			Value: valueFor(i, pad),
		}
		if err := w.Append(rec); err != nil {
			fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		fatal(err)
	}
}

func valueFor(index, pad int) []byte {
	v := []byte(fmt.Sprintf("value-%06d", index))
	if pad <= len(v) {
		return v
	}
	out := make([]byte, pad)
	copy(out, v)
	for i := len(v); i < pad; i++ {
		out[i] = byte('a' + index%26)
	}
	return out
}

// verifyRestartRead 模拟重启后读取：已提交数据完整可见，未提交键一个都读不到。
func verifyRestartRead(dir string, committed, uncommitted, pad int) (string, bool) {
	rs, err := crashrec.ReadAll(dir)
	if err != nil {
		return "重启读取失败: " + err.Error(), false
	}
	if len(rs) != committed {
		return fmt.Sprintf("重启后条目=%d want %d（多余 %d）", len(rs), committed, len(rs)-committed), false
	}
	visible := make(map[string][]byte, committed)
	for _, r := range rs {
		if !r.Entry.Committed || r.Entry.Index > committed {
			return fmt.Sprintf("重启后残留越界条目 index=%d committed=%v", r.Entry.Index, r.Entry.Committed), false
		}
		visible[r.Key] = r.Value
	}
	for i := 1; i <= committed; i++ {
		got := visible[fmt.Sprintf("key-%06d", i)]
		if string(got) != string(valueFor(i, pad)) {
			return fmt.Sprintf("已提交 index=%d 数据不一致或丢失", i), false
		}
	}
	for j := 1; j <= uncommitted; j++ {
		idx := committed + j
		if _, ok := visible[fmt.Sprintf("key-%06d", idx)]; ok {
			return fmt.Sprintf("未提交 index=%d 的数据在重启后被读到", idx), false
		}
	}
	return fmt.Sprintf("重启读到 %d 条已提交数据且全部对账一致；%d 条未提交键均不可见", committed, uncommitted), true
}

func procStatusRSS() (rss, hwm int64) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kb, _ := strconv.ParseInt(fields[1], 10, 64)
		switch fields[0] {
		case "VmRSS:":
			rss = kb << 10
		case "VmHWM:":
			hwm = kb << 10
		}
	}
	return rss, hwm
}

func writeJSON(path string, rep *Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func countFail(gates []Gate) int {
	n := 0
	for _, g := range gates {
		if !g.Pass {
			n++
		}
	}
	return n
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "crashrecverify:", err)
	os.Exit(2)
}
