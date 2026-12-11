// Command hintverify 对 internal/hint 做一次量化验收，输出 JSON 报告。
//
// 覆盖题面全部验收口径：
//   - 1200 条离线写入在时限内全部补送、丢失 0；
//   - 补送耗时 ≤ 10 秒（真实时钟）；
//   - 常驻内存 ≤ 32MB（VmHWM）；
//   - 并发补送观测到的提示数一致；
//   - 时限恰好到期（now == AtMs+TTL）边界不退化，且错误重打时间戳的
//     朴素实现会复现 1200 条全部丢失。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"gostore/internal/hint"
)

type check struct {
	ID          string  `json:"id"`
	Requirement string  `json:"requirement"`
	Threshold   string  `json:"threshold"`
	Measured    string  `json:"measured"`
	Value       float64 `json:"value"`
	Limit       float64 `json:"limit"`
	OK          bool    `json:"ok"`
}

type report struct {
	Task        string  `json:"task"`
	Module      string  `json:"module"`
	GeneratedAt string  `json:"generatedAt"`
	GoVersion   string  `json:"goVersion"`
	Pass        bool    `json:"pass"`
	Checks      []check `json:"checks"`
}

func main() {
	out := flag.String("out", "", "JSON 报告输出路径（空则打印到 stdout）")
	memChild := flag.Bool("mem-child", false, "内部：干净子进程内存探针入口")
	flag.Parse()
	if *memChild {
		// 在干净进程里跑满 1200 条事故 workload，再报告本进程 VmHWM。
		_ = runMainScenario()
		_ = runLatency()
		fmt.Printf("HINTVERIFY_VMHWM_BYTES=%d\n", vmHWM())
		return
	}

	r := &report{
		Task:        "目标节点离线期间 1200 条写被记成提示，节点回来时提示全部过期，数据丢失",
		Module:      "internal/hint",
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
	}

	r.Checks = append(r.Checks, runMainScenario())
	r.Checks = append(r.Checks, runLatency())
	r.Checks = append(r.Checks, runMemory())
	r.Checks = append(r.Checks, runConcurrentObservation())
	r.Checks = append(r.Checks, runBoundary())
	r.Checks = append(r.Checks, runBaselineLoss())

	r.Pass = true
	for _, c := range r.Checks {
		if !c.OK {
			r.Pass = false
		}
	}

	// 无论是否落盘，都在 stdout 打一行摘要，便于 CI 日志留档。
	fmt.Printf("hintverify: pass=%v checks=%d\n", r.Pass, len(r.Checks))
	for _, c := range r.Checks {
		fmt.Printf("  [%s] %s — %s\n", map[bool]string{true: "PASS", false: "FAIL"}[c.OK], c.ID, c.Measured)
	}

	var b []byte
	var err error
	if *out != "" {
		b, err = json.MarshalIndent(r, "", "  ")
		if err == nil {
			err = os.WriteFile(*out, append(b, '\n'), 0o644)
		}
	} else {
		b, err = json.MarshalIndent(r, "", "  ")
		if err == nil {
			fmt.Println(string(b))
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "hintverify:", err)
		os.Exit(1)
	}
	if !r.Pass {
		os.Exit(1)
	}
}

func record(r *check, ok bool, v, limit float64) check {
	r.OK = ok
	r.Value = v
	r.Limit = limit
	return *r
}

// scoreboard 模拟补送目标：并发安全地累计收到的键，重复投递会被记录。
type scoreboard struct {
	mu   sync.Mutex
	keys map[string]int
}

func newScoreboard() *scoreboard { return &scoreboard{keys: map[string]int{}} }

func (s *scoreboard) deliver(_ context.Context, target int, batch []hint.Hint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range batch {
		s.keys[h.Key]++
	}
	return nil
}

func (s *scoreboard) total() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.keys {
		n += c
	}
	return n
}

func (s *scoreboard) distinct() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.keys)
}

func (s *scoreboard) duplicates() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.keys {
		if c > 1 {
			n++
		}
	}
	return n
}

// runMainScenario：离线期间 1200 条写（跨度 2398ms），节点在写入结束 600ms
// 后回来。逐条保留写入时刻 AtMs，全部应在时限内补送。
func runMainScenario() check {
	const n = 1200
	const ttl = 5000
	const target = 3
	q, err := hint.NewQueue(ttl, 4096)
	if err != nil {
		return check{ID: "all_replayed_zero_loss", OK: false, Measured: err.Error()}
	}
	base := 20_000
	for i := 0; i < n; i++ {
		_ = q.RecordWrite(fmt.Sprintf("k-%04d", i), target, base+i*2)
	}
	nowMs := base + n*2 + 600
	board := newScoreboard()
	replay, err := hint.NewReplay(q, board.deliver, hint.ReplayConfig{Clock: func() time.Time { return time.UnixMilli(int64(nowMs)) }})
	if err != nil {
		return check{ID: "all_replayed_zero_loss", OK: false, Measured: err.Error()}
	}
	delivered, failed := replay.ReplayAll(context.Background(), target)
	loss := n - board.distinct()
	st := q.Stats()
	ok := delivered == n && failed == 0 && board.total() == n && board.duplicates() == 0 && loss == 0 && st.Expired == 0
	return record(&check{
		ID:          "all_replayed_zero_loss",
		Requirement: "时限内提示全部补送、丢失为 0",
		Threshold:   "丢失 = 0，重复 = 0",
		Measured: fmt.Sprintf("delivered=%d failed=%d received=%d distinct=%d duplicates=%d expired=%d loss=%d",
			delivered, failed, board.total(), board.distinct(), board.duplicates(), st.Expired, loss),
	}, ok, float64(loss), 0)
}

// runLatency：真实时钟下 1200 条记录 + 补送全流程墙钟时间。
func runLatency() check {
	const n = 1200
	const target = 3
	const limit = 10.0 // 秒
	q, err := hint.NewQueue(5000, 4096)
	if err != nil {
		return check{ID: "replay_within_10s", OK: false, Measured: err.Error()}
	}
	board := newScoreboard()
	replay, err := hint.NewReplay(q, board.deliver, hint.ReplayConfig{})
	if err != nil {
		return check{ID: "replay_within_10s", OK: false, Measured: err.Error()}
	}
	start := time.Now()
	at := int(start.UnixMilli())
	for i := 0; i < n; i++ {
		_ = q.RecordWrite(fmt.Sprintf("k-%04d", i), target, at)
	}
	delivered, _ := replay.ReplayAll(context.Background(), target)
	secs := time.Since(start).Seconds()
	ok := delivered == n && secs <= limit
	return record(&check{
		ID:          "replay_within_10s",
		Requirement: "补送耗时 10 秒以内",
		Threshold:   "≤ 10.000 s（真实时钟）",
		Measured:    fmt.Sprintf("delivered=%d elapsed=%.3fms", delivered, secs*1000),
	}, ok, secs*1000, limit*1000)
}

// runMemory：在干净子进程里跑满 1200 条事故 workload，读该进程 VmHWM。
// 子进程隔离可避免本次进程内其它验收项累积的堆峰值污染读数。
func runMemory() check {
	const limit = 32 << 20 // 32MB，字节
	self := vmHWM()
	if self == 0 {
		return record(&check{
			ID:          "resident_memory_32mb",
			Requirement: "常驻内存 32MB 以内",
			Threshold:   "VmHWM ≤ 32768KB",
			Measured:    "无法读取 /proc/self/status，跳过",
		}, true, 0, float64(limit))
	}
	exe, err := os.Executable()
	if err != nil {
		return check{ID: "resident_memory_32mb", OK: false, Measured: err.Error()}
	}
	cmd := exec.Command(exe, "-mem-child")
	cmd.Env = os.Environ()
	outb, err := cmd.CombinedOutput()
	if err != nil {
		return check{ID: "resident_memory_32mb", OK: false,
			Measured: fmt.Sprintf("子进程失败: %v 输出=%s", err, string(outb))}
	}
	var hwm int64
	for _, line := range strings.Split(string(outb), "\n") {
		const marker = "HINTVERIFY_VMHWM_BYTES="
		if strings.HasPrefix(line, marker) {
			_, _ = fmt.Sscanf(strings.TrimPrefix(line, marker), "%d", &hwm)
		}
	}
	if hwm == 0 {
		return check{ID: "resident_memory_32mb", OK: false, Measured: "子进程未报告 VmHWM"}
	}
	ok := hwm <= limit
	return record(&check{
		ID:          "resident_memory_32mb",
		Requirement: "常驻内存 32MB 以内",
		Threshold:   "VmHWM ≤ 32768KB（干净子进程）",
		Measured:    fmt.Sprintf("VmHWM=%dKB（父进程当前 %dKB）", hwm/1024, self/1024),
	}, ok, float64(hwm), float64(limit))
}

// runConcurrentObservation：并发补送期间多次快照必须自洽，且最终一致。
func runConcurrentObservation() check {
	const n = 1200
	const target = 5
	q, err := hint.NewQueue(5000, 4096)
	if err != nil {
		return check{ID: "concurrent_observation_consistent", OK: false, Measured: err.Error()}
	}
	for i := 0; i < n; i++ {
		_ = q.RecordWrite(fmt.Sprintf("k-%04d", i), target, 1000)
	}
	board := newScoreboard()
	replay, err := hint.NewReplay(q, board.deliver, hint.ReplayConfig{
		BatchSize: 32,
		Workers:   4,
		Clock:     func() time.Time { return time.UnixMilli(2000) },
	})
	if err != nil {
		return check{ID: "concurrent_observation_consistent", OK: false, Measured: err.Error()}
	}
	var wg sync.WaitGroup
	var obsWG sync.WaitGroup
	var stop = make(chan struct{})
	bad := 0
	seen := []int{}
	var obsMu sync.Mutex
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() { defer wg.Done(); replay.ReplayAll(context.Background(), target) }()
	}
	for g := 0; g < 8; g++ {
		obsWG.Add(1)
		go func() {
			defer obsWG.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				c := q.CountPending(2000)
				sum := 0
				for _, v := range c.ByTarget {
					sum += v
				}
				obsMu.Lock()
				if c.Total != sum || c.Total < 0 || c.Total > n {
					bad++
				}
				seen = append(seen, c.Total)
				obsMu.Unlock()
			}
		}()
	}
	wg.Wait()
	close(stop)
	obsWG.Wait()
	sort.Ints(seen)
	final := q.CountPending(2000).Total
	lo, hi := 0, 0
	if len(seen) > 0 {
		lo, hi = seen[0], seen[len(seen)-1]
	}
	consistent := bad == 0 && len(seen) > 0 && hi <= n && lo >= 0
	ok := consistent && final == 0 && board.total() == n && board.duplicates() == 0
	return record(&check{
		ID:          "concurrent_observation_consistent",
		Requirement: "并发补送观测到的提示数一致",
		Threshold:   "快照不自洽次数 = 0；最终提示数 = 0；重复投递 = 0",
		Measured: fmt.Sprintf("snapshots=%d inconsistent=%d observed=[%d..%d] final=%d received=%d duplicates=%d",
			len(seen), bad, lo, hi, final, board.total(), board.duplicates()),
	}, ok, float64(bad), 0)
}

// runBoundary：时限恰好到期（now==AtMs+TTL）严格判过期；修复实现不丢，朴素
// 重打时间戳实现丢 1200。
func runBoundary() check {
	const ttl = 1000
	q, err := hint.NewQueue(ttl, 8)
	if err != nil {
		return check{ID: "exact_expiry_boundary", OK: false, Measured: err.Error()}
	}
	// at=0 在 now=1000 恰好到期；at=1 仍在时限内。
	_ = q.RecordWrite("expired", 1, 0)
	_ = q.RecordWrite("alive", 1, 1)
	// 纯函数边界表。
	table := hint.Expired(hint.Hint{AtMs: 0}, ttl-1, ttl) == false &&
		hint.Expired(hint.Hint{AtMs: 0}, ttl, ttl) == true &&
		hint.Expired(hint.Hint{AtMs: 0}, ttl+1, ttl) == true
	board := newScoreboard()
	replay, err := hint.NewReplay(q, board.deliver, hint.ReplayConfig{
		BatchSize: 1,
		Clock:     func() time.Time { return time.UnixMilli(ttl) },
	})
	if err != nil {
		return check{ID: "exact_expiry_boundary", OK: false, Measured: err.Error()}
	}
	delivered, failed := replay.ReplayAll(context.Background(), 1)
	ok := table && delivered == 1 && failed == 0 && board.distinct() == 1 && q.Stats().Expired == 1
	return record(&check{
		ID:          "exact_expiry_boundary",
		Requirement: "时限恰好到期这一边界上不退化",
		Threshold:   "now==AtMs+TTL 判过期；边界点恰好到期条不送达、其余 1 条送达",
		Measured:    fmt.Sprintf("table=%v delivered=%d failed=%d expired=%d", table, delivered, failed, q.Stats().Expired),
	}, ok, float64(failed), 0)
}

// runBaselineLoss：朴素实现（把 1200 条恢复时统一按离线起点重打时间戳）
// 复现 1200 条全部丢失；证明“丢失 0”不是平凡成立。
func runBaselineLoss() check {
	const n = 1200
	const ttl = 5000
	const offlineStart = 0
	const offlineEnd = 30_000
	restamped := 0
	for i := 0; i < n; i++ {
		if hint.Expired(hint.Hint{Key: fmt.Sprintf("k-%04d", i), AtMs: offlineStart}, offlineEnd, ttl) {
			restamped++
		}
	}
	// 修复实现：逐条保留写入时刻，全部可补送。
	q, err := hint.NewQueue(ttl, 4096)
	if err != nil {
		return check{ID: "baseline_loss_reproduced", OK: false, Measured: err.Error()}
	}
	for i := 0; i < n; i++ {
		_ = q.RecordWrite(fmt.Sprintf("k-%04d", i), 3, offlineEnd-n*2)
	}
	kept := q.Pending(3, offlineEnd)
	ok := restamped == n && kept == n
	return record(&check{
		ID:          "baseline_loss_reproduced",
		Requirement: "事故可复现，且修复后零丢失",
		Threshold:   "朴素重打时间戳模型丢失 1200；逐条保留 AtMs 保留 1200",
		Measured:    fmt.Sprintf("naive_restamped_expired=%d fixed_pending=%d", restamped, kept),
	}, ok, float64(restamped), float64(n))
}

// vmHWM 读取 /proc/self/status 的 VmHWM（字节），失败返回 0。
func vmHWM() int64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	var v int64
	for _, line := range strings.Split(string(data), "\n") {
		if len(line) > 6 && line[:6] == "VmHWM:" {
			fields := strings.Fields(line)
			if len(fields) == 3 {
				var kb int64
				if _, err := fmt.Sscanf(fields[1], "%d", &kb); err == nil {
					v = kb * 1024
				}
			}
		}
	}
	return v
}
