// Package membercheck 是“3→5 扩节点联合共识切流”修复的量化验收门禁。
//
// Run 按题面验收口径顺序执行全部实测门禁并返回 *Report：
//
//   - joint_consensus_both_quorums：联合闸门必须新旧两套多数派同时满足，
//     并枚举 n=1..9 的 q-1/q/q+1 位置与题面事故票型；
//   - legacy_incident_reproduced：旧的“只算新集合多数派”闸门在同一时间线
//     精确复现 300 条丢失；
//   - fixed_joint_zero_loss：修复路径联合闸门 + 两阶段状态机回放，
//     300/300 恢复、missing=0、mismatch=0、lost=0；
//   - change_within_2s：修复路径变更端到端耗时 ≤ 2000ms；
//   - concurrent_vote_counts_consistent：并发投票/观测/并发变更的票数
//     快照零违例且终态与串行复算一致（-race 由 scripts/acceptance.sh 另跑）；
//   - same_size_boundary：成员数不变（等基数空转/替换/部分交集/n=1）不退化；
//   - decision_latency：联合计票 p99 远低于 1ms 的观测门；
//   - resident_memory_16mib：精简验收驱动进程 VmHWM ≤ 16MiB。
//
// 任一门禁 Pass=false 时 Report.OverallPass=false；cmd/memberverify 据此
// 以非零码退出，scripts/acceptance.sh 据此判定验收成败。
package membercheck

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"

	"gostore/internal/jointcluster"
	"gostore/internal/member"
)

// Config 是验收运行参数（零值由 DefaultConfig 补齐）。
type Config struct {
	Writes                int           `json:"writes"`
	SlowAckDelay          time.Duration `json:"slowAckDelay"`
	Deadline              time.Duration `json:"deadline"`
	MemLimitBytes         int64         `json:"memLimitBytes"`
	CheckMemory           bool          `json:"checkMemory"`
	LatencySamples        int           `json:"latencySamples"`
	VoteDrillWorkers      int           `json:"voteDrillWorkers"`
	VoteDrillRounds       int           `json:"voteDrillRounds"`
	VoteDrillObservers    int           `json:"voteDrillObservers"`
	VoteSamples           int           `json:"voteSamples"`
	ChangeDrillWorkers    int           `json:"changeDrillWorkers"`
	ChangeCyclesPerWorker int           `json:"changeCyclesPerWorker"`
	ChangeObservers       int           `json:"changeObservers"`
	ChangeSamples         int           `json:"changeSamples"`
}

// DefaultConfig 返回题面口径：300 写、2 秒、16MiB、16 worker 并发。
func DefaultConfig() Config {
	return Config{
		Writes:                jointcluster.DefaultWrites,
		SlowAckDelay:          40 * time.Millisecond,
		Deadline:              2 * time.Second,
		MemLimitBytes:         16 << 20,
		CheckMemory:           true,
		LatencySamples:        20000,
		VoteDrillWorkers:      16,
		VoteDrillRounds:       25,
		VoteDrillObservers:    8,
		VoteSamples:           2000,
		ChangeDrillWorkers:    16,
		ChangeCyclesPerWorker: 8,
		ChangeObservers:       8,
		ChangeSamples:         2000,
	}
}

func (c *Config) fill() {
	d := DefaultConfig()
	if c.Writes <= 0 {
		c.Writes = d.Writes
	}
	if c.SlowAckDelay <= 0 {
		c.SlowAckDelay = d.SlowAckDelay
	}
	if c.Deadline <= 0 {
		c.Deadline = d.Deadline
	}
	if c.MemLimitBytes <= 0 {
		c.MemLimitBytes = d.MemLimitBytes
	}
	if c.LatencySamples <= 0 {
		c.LatencySamples = d.LatencySamples
	}
	if c.VoteDrillWorkers <= 0 {
		c.VoteDrillWorkers = d.VoteDrillWorkers
	}
	if c.VoteDrillRounds <= 0 {
		c.VoteDrillRounds = d.VoteDrillRounds
	}
	if c.VoteDrillObservers <= 0 {
		c.VoteDrillObservers = d.VoteDrillObservers
	}
	if c.VoteSamples <= 0 {
		c.VoteSamples = d.VoteSamples
	}
	if c.ChangeDrillWorkers <= 0 {
		c.ChangeDrillWorkers = d.ChangeDrillWorkers
	}
	if c.ChangeCyclesPerWorker <= 0 {
		c.ChangeCyclesPerWorker = d.ChangeCyclesPerWorker
	}
	if c.ChangeObservers <= 0 {
		c.ChangeObservers = d.ChangeObservers
	}
	if c.ChangeSamples <= 0 {
		c.ChangeSamples = d.ChangeSamples
	}
}

// Gate 是一道门禁的实测结果。
type Gate struct {
	Pass    bool           `json:"pass"`
	Gate    string         `json:"gate"`
	Actual  string         `json:"actual"`
	Metrics map[string]any `json:"metrics,omitempty"`
}

// Report 是完整验收报告；Gates 以门禁名为键（与平台收集的 summary 惯例一致），
// Order 给出稳定的展示顺序。
type Report struct {
	Title       string            `json:"title"`
	UID         string            `json:"uid"`
	GeneratedAt time.Time         `json:"generatedAt"`
	GoVersion   string            `json:"goVersion"`
	Host        map[string]string `json:"host,omitempty"`
	Config      Config            `json:"config"`
	OverallPass bool              `json:"overall_pass"`
	Order       []string          `json:"gateOrder"`
	Gates       map[string]Gate   `json:"gates"`
}

const reportTitle = "3→5 扩节点联合共识切流修复验收报告（300 写事故回放：两套多数派 + 零丢失 + ≤2s + ≤16MiB）"

// Run 执行全部验收门禁。任何单门失败都不会中断其余门禁。
func Run(cfg Config) *Report {
	cfg.fill()
	rep := &Report{
		Title:       reportTitle,
		UID:         envOr("FEEDBACK_JOB_UID", "reczz28kB04xPyBa"),
		GeneratedAt: time.Now(),
		GoVersion:   runtime.Version(),
		Host: map[string]string{
			"goos":   runtime.GOOS,
			"goarch": runtime.GOARCH,
			"cpu":    cpuModel(),
			"cpus":   fmt.Sprintf("%d", runtime.NumCPU()),
		},
		Config: cfg,
		Gates:  map[string]Gate{},
	}
	add := func(name string, g Gate) {
		if _, exists := rep.Gates[name]; exists {
			panic("duplicate gate: " + name)
		}
		rep.Order = append(rep.Order, name)
		rep.Gates[name] = g
	}

	// 事故双路径回放只跑一次，旧/新两门共用结果。
	pair, pairErr := jointcluster.RunPair(jointcluster.Config{
		Writes:                cfg.Writes,
		SlowAckDelay:          cfg.SlowAckDelay,
		Deadline:              cfg.Deadline,
		VoteDrillWorkers:      cfg.VoteDrillWorkers,
		VoteDrillRounds:       cfg.VoteDrillRounds,
		VoteDrillObservers:    cfg.VoteDrillObservers,
		VoteSamples:           cfg.VoteSamples,
		ChangeDrillWorkers:    cfg.ChangeDrillWorkers,
		ChangeCyclesPerWorker: cfg.ChangeCyclesPerWorker,
		ChangeObservers:       cfg.ChangeObservers,
		ChangeSamples:         cfg.ChangeSamples,
	})

	add("joint_consensus_both_quorums", gateJointRule())
	add("legacy_incident_reproduced", gateLegacyBaseline(pair, pairErr, cfg.Writes))
	add("fixed_joint_zero_loss", gateFixedZeroLoss(pair, pairErr, cfg.Writes))
	add("change_within_2s", gateChangeDeadline(pair, pairErr, cfg.Deadline))
	add("concurrent_vote_counts_consistent", gateConcurrency(cfg))
	add("same_size_boundary", gateSameSizeBoundary())
	add("decision_latency", gateDecisionLatency(cfg.LatencySamples))
	add("resident_memory_16mib", gateMemory(cfg))

	rep.OverallPass = true
	for _, g := range rep.Gates {
		if !g.Pass {
			rep.OverallPass = false
			break
		}
	}
	return rep
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// gateJointRule 校验联合闸门的规则本身：题面票型对照 + 全矩阵。
func gateJointRule() Gate {
	s := member.Set{Old: []int{1, 2, 3}, New: []int{1, 2, 3, 4, 5}}
	early := map[int]bool{1: true, 4: true, 5: true}
	jt := member.CountJoint(s, early)
	_, _, legacyCut := member.LegacyCutDecision(s.New, early)

	var failures []string
	if !(legacyCut && !jt.JointMet && jt.Old.Yes == 1 && jt.Old.Need == 2 && jt.New.Yes == 3 && jt.New.Need == 3) {
		failures = append(failures, fmt.Sprintf("题面早期票型判定错误 legacyCut=%v joint=%+v", legacyCut, jt))
	}
	afterOldTwo := member.CountJoint(s, map[int]bool{1: true, 2: true, 4: true, 5: true})
	if !afterOldTwo.JointMet {
		failures = append(failures, "旧集合补到 2 票后联合应通过")
	}

	rows := 0
	for oldN := 1; oldN <= 9; oldN++ {
		for newN := 1; newN <= 9; newN++ {
			os_ := idRangeCheck(1, oldN)
			ns := idRangeCheck(100, newN)
			ss := member.Set{Old: os_, New: ns}
			qo, qn := member.Quorum(oldN), member.Quorum(newN)
			cases := []struct {
				name   string
				oy, ny int
				want   bool
			}{
				{"old-q-1/new-q", maxInt(qo-1, 0), qn, false},
				{"old-q/new-q-1", qo, maxInt(qn-1, 0), false},
				{"both-q", qo, qn, true},
				{"all", oldN, newN, true},
				{"none", 0, 0, false},
			}
			for _, tc := range cases {
				rows++
				votes := map[int]bool{}
				for _, id := range ss.Old[:tc.oy] {
					votes[id] = true
				}
				for _, id := range ss.New[:tc.ny] {
					votes[id] = true
				}
				got := member.CountJoint(ss, votes)
				if got.JointMet != tc.want {
					failures = append(failures, fmt.Sprintf("o=%d n=%d %s: got=%v want=%v", oldN, newN, tc.name, got.JointMet, tc.want))
				}
			}
		}
	}
	return Gate{
		Pass:    len(failures) == 0,
		Gate:    "联合共识必须新旧两套多数派同时满足；题面 {1,4,5} 票型旧 1/3、新 3/5 必须拒绝切流；n=1..9 关键位置矩阵全部正确",
		Actual:  fmt.Sprintf("题面票型：旧 %d/%d 满足=%v，新 %d/%d 满足=%v，JointMet=%v；旧闸门误切=%v；矩阵用例=%d 失败=%d", jt.Old.Yes, jt.Old.Need, jt.Old.Met, jt.New.Yes, jt.New.Need, jt.New.Met, jt.JointMet, legacyCut, rows, len(failures)),
		Metrics: map[string]any{"matrixCases": rows, "failures": len(failures)},
	}
}

func gateLegacyBaseline(pair *jointcluster.Pair, err error, writes int) Gate {
	if err != nil || pair == nil || pair.Legacy == nil {
		return Gate{Pass: false, Gate: "旧闸门对照必须复现 300 丢失", Actual: fmt.Sprintf("回放失败：%v", err)}
	}
	l := pair.Legacy
	pass := l.Pass && l.Lost == writes && l.Recovery != nil && l.Recovery.Missing == writes &&
		l.EarlyLegacyCut && !l.EarlyJointCut
	return Gate{
		Pass:   pass,
		Gate:   fmt.Sprintf("修复前“只算新集合多数派”在同一时间线必须复现 %d 条写入丢失（对照基线）", writes),
		Actual: l.Detail,
		Metrics: map[string]any{
			"legacyCutEarly": l.EarlyLegacyCut, "oldYes": l.Early.OldYes, "oldNeed": l.Early.OldNeed,
			"newYes": l.Early.NewYes, "newNeed": l.Early.NewNeed, "missing": l.Recovery.Missing, "lost": l.Lost,
		},
	}
}

func gateFixedZeroLoss(pair *jointcluster.Pair, err error, writes int) Gate {
	if err != nil || pair == nil || pair.Fixed == nil {
		return Gate{Pass: false, Gate: "修复路径丢失必须为 0", Actual: fmt.Sprintf("回放失败：%v", err)}
	}
	f := pair.Fixed
	rec := f.Recovery
	pass := f.Pass && f.Lost == 0 && rec != nil && rec.Missing == 0 && rec.Mismatch == 0 && rec.Consistent &&
		f.JointCommitted && f.NewCommitted && f.Completed && !f.EarlyJointCut
	actual := f.Detail
	if rec != nil {
		actual += fmt.Sprintf("；各存活副本帧数=%v", rec.FramesByReplica)
	}
	return Gate{
		Pass:   pass,
		Gate:   fmt.Sprintf("联合共识两阶段回放：两套多数派满足前不切流；故障后 3 个存活副本逐条对账，%d/%d 恢复，丢失=0、错配=0", writes, writes),
		Actual: actual,
		Metrics: map[string]any{
			"lost": f.Lost, "missing": recMissing(rec), "mismatch": recMismatch(rec),
			"recoveredUnion": recRecovered(rec), "catchUpFrames": f.CatchUpCopiedRecords,
			"jointCommitted": f.JointCommitted, "newCommitted": f.NewCommitted,
		},
	}
}

func gateChangeDeadline(pair *jointcluster.Pair, err error, deadline time.Duration) Gate {
	if err != nil || pair == nil || pair.Fixed == nil {
		return Gate{Pass: false, Gate: "变更耗时 ≤ 2000ms", Actual: fmt.Sprintf("回放失败：%v", err)}
	}
	f := pair.Fixed
	limitMS := float64(deadline.Milliseconds())
	if limitMS > 2000 {
		limitMS = 2000
	}
	pass := f.WithinDeadline && f.ChangeElapsedMS <= limitMS
	return Gate{
		Pass: pass,
		Gate: "从发起变更到 C_New 提交完成的端到端耗时 ≤ 2000ms（含脚本化慢旧节点补票等待）",
		Actual: fmt.Sprintf("变更耗时=%.3fms（门限 %.0fms，余量 %.0fx）；其中联合提交/切流点=%.3fms；脚本慢票延迟=%.1fms",
			f.ChangeElapsedMS, limitMS, limitMS/maxFloat(f.ChangeElapsedMS, 0.001), f.CutElapsedMS, pair.SlowAckDelayMS),
		Metrics: map[string]any{
			"changeElapsedMs": f.ChangeElapsedMS, "cutElapsedMs": f.CutElapsedMS, "deadlineMs": limitMS,
		},
	}
}

func gateConcurrency(cfg Config) Gate {
	vote := jointcluster.RunVoteDrill(cfg.VoteDrillWorkers, cfg.VoteDrillRounds, cfg.VoteDrillObservers, cfg.VoteSamples)
	changes := jointcluster.RunChangeDrill(cfg.ChangeDrillWorkers, cfg.ChangeCyclesPerWorker, cfg.ChangeObservers, cfg.ChangeSamples)
	pass := vote.Violations == 0 && vote.CanonicalMatch && vote.FinalJointMet &&
		changes.Violations == 0 && changes.AllComplete && changes.CanonicalCounts && changes.TallyMismatches == 0 &&
		changes.Changes == cfg.ChangeDrillWorkers*cfg.ChangeCyclesPerWorker
	return Gate{
		Pass: pass,
		Gate: "并发变更下观测到的票数一致：并发投票快照零违例、终态=串行复算；128 个并发变更各自两阶段走完且票数逐字段一致（-race 见 go-test-race 日志）",
		Actual: fmt.Sprintf(
			"投票演练：%d worker×%d 轮=%d 次投票，%d 观测者×%d=%d 次快照，违例=%d，终态 旧%d/%d 新%d/%d JointMet=%v 串行一致=%v；"+
				"变更演练：%d worker×%d=%d 个并发变更，观测=%d 违例=%d，完成=%v 票数一致=%v 不符=%d",
			vote.Workers, vote.Rounds, vote.VoteOperations,
			vote.Observers, vote.SamplesPerObs, vote.Observations, vote.Violations,
			vote.FinalOldYes, vote.FinalOldNeed, vote.FinalNewYes, vote.FinalNewNeed, vote.FinalJointMet, vote.CanonicalMatch,
			changes.Workers, changes.CyclesPerWorker, changes.Changes,
			changes.Observations, changes.Violations, changes.AllComplete, changes.CanonicalCounts, changes.TallyMismatches),
		Metrics: map[string]any{
			"voteObservations": vote.Observations, "voteViolations": vote.Violations,
			"changeCount": changes.Changes, "changeObservations": changes.Observations,
			"changeViolations": changes.Violations, "tallyMismatches": changes.TallyMismatches,
		},
	}
}

// gateSameSizeBoundary 覆盖“成员数不变”边界：等基数空转、等基数完全替换、
// 等基数部分交集、n=1，外加等尺寸矩阵。
func gateSameSizeBoundary() Gate {
	var failures []string

	// 等尺寸矩阵 o==n=k，k=1..9，对同一组 ID（空转）与不相交两组 ID（替换）
	// 分别验证 q 门槛。
	for k := 1; k <= 9; k++ {
		q := member.Quorum(k)
		same := member.Set{Old: idRangeCheck(1, k), New: idRangeCheck(1, k)}
		if !member.CountJoint(same, firstN(same.Old, q)).JointMet {
			failures = append(failures, fmt.Sprintf("等基数空转 k=%d 前 q 票应通过", k))
		}
		if member.CountJoint(same, firstN(same.Old, q-1)).JointMet {
			failures = append(failures, fmt.Sprintf("等基数空转 k=%d q-1 票不应通过", k))
		}
		swap := member.Set{Old: idRangeCheck(1, k), New: idRangeCheck(100, k)}
		votes := map[int]bool{}
		for _, id := range swap.Old[:q] {
			votes[id] = true
		}
		if member.CountJoint(swap, votes).JointMet {
			failures = append(failures, fmt.Sprintf("等基数替换 k=%d 只满足旧侧不应通过", k))
		}
		for _, id := range swap.New[:q] {
			votes[id] = true
		}
		if !member.CountJoint(swap, votes).JointMet {
			failures = append(failures, fmt.Sprintf("等基数替换 k=%d 两侧各 q 票应通过", k))
		}
	}

	// 题面同构的等基数部分交集 O={1,2,3}->N={1,4,5}：{1,4,5} 新侧满、
	// 旧侧仅 1 票，必须拒绝（成员数不变不得退化成只看一侧）。
	overlap := member.Set{Old: []int{1, 2, 3}, New: []int{1, 4, 5}}
	if member.CountJoint(overlap, map[int]bool{1: true, 4: true, 5: true}).JointMet {
		failures = append(failures, "等基数部分交集只满足新侧必须拒绝")
	}
	if !member.CountJoint(overlap, map[int]bool{1: true, 2: true, 4: true}).JointMet {
		failures = append(failures, "等基数部分交集 {1,2,4} 两侧各 2 票应通过")
	}
	// 骨架既有语义不回归。
	if member.Quorum(5) != 3 || member.Quorum(0) != 0 {
		failures = append(failures, "Quorum 既有语义被破坏")
	}
	o, n := member.JointQuorum(member.Set{Old: []int{1, 2, 3}, New: []int{1, 2, 3, 4}})
	if o != 2 || n != 3 {
		failures = append(failures, fmt.Sprintf("既有 JointQuorum(3→4) 应为 (2,3)，实际 (%d,%d)", o, n))
	}
	if !member.Safe(member.Set{Old: []int{1, 2}, New: []int{2, 3}}) ||
		member.Safe(member.Set{Old: []int{1}, New: []int{2}}) {
		failures = append(failures, "Safe 交集语义回归")
	}
	return Gate{
		Pass:    len(failures) == 0,
		Gate:    "成员数不变边界不退化：k=1..9 等基数空转/完全替换/部分交集与 n=1 全部符合两套多数派；骨架 Quorum/JointQuorum/Safe 语义不变",
		Actual:  fmt.Sprintf("等基数边界组合=9 规模×3 形态 + 题面 3→3 部分交集 + 骨架回归；失败=%d %v", len(failures), failures),
		Metrics: map[string]any{"equalSizeScales": 9, "failures": len(failures)},
	}
}

// gateDecisionLatency 观测联合计票纯函数延迟（题面硬门是变更 2s，
// 这里额外给出计票成本证据，阈值取极宽松的 p99 ≤ 1ms）。
func gateDecisionLatency(samples int) Gate {
	s := member.Set{Old: []int{1, 2, 3}, New: []int{1, 2, 3, 4, 5}}
	votes := map[int]bool{1: true, 2: true, 3: true, 4: true, 5: true}
	// 预热。
	for i := 0; i < 1000; i++ {
		_ = member.CountJoint(s, votes)
	}
	lat := make([]int64, samples)
	for i := 0; i < samples; i++ {
		start := time.Now().UnixNano()
		_ = member.CountJoint(s, votes)
		lat[i] = time.Now().UnixNano() - start
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p50 := lat[len(lat)/2]
	p99 := lat[len(lat)*99/100]
	maxV := lat[len(lat)-1]
	const gateNS = int64(1_000_000) // 1ms
	pass := p99 <= gateNS
	return Gate{
		Pass:    pass,
		Gate:    fmt.Sprintf("联合计票单次 p99 ≤ 1,000,000ns（1ms，实际为数十纳秒量级；变更 2s 硬门见 change_within_2s）"),
		Actual:  fmt.Sprintf("样本=%d p50=%dns p99=%dns max=%dns（原始调度尾噪）", samples, p50, p99, maxV),
		Metrics: map[string]any{"samples": samples, "p50Ns": p50, "p99Ns": p99, "maxNs": maxV},
	}
}

func gateMemory(cfg Config) Gate {
	rss, hwm, err := readProcessMemory()
	if err != nil {
		return Gate{Pass: false, Gate: fmt.Sprintf("常驻内存 VmHWM ≤ %d MiB", cfg.MemLimitBytes>>20), Actual: "读取 /proc/self/status 失败：" + err.Error()}
	}
	rssMiB := float64(rss) / (1 << 20)
	hwmMiB := float64(hwm) / (1 << 20)
	limitMiB := cfg.MemLimitBytes >> 20
	if !cfg.CheckMemory {
		return Gate{
			Pass:    true,
			Gate:    fmt.Sprintf("常驻内存 ≤ %d MiB（go test 进程不执行硬判；硬门由 -ldflags=-s -w 精简驱动运行时判定）", limitMiB),
			Actual:  fmt.Sprintf("VmRSS=%.2f MiB VmHWM=%.2f MiB（仅测量未强制）", rssMiB, hwmMiB),
			Metrics: map[string]any{"vmRssMiB": rssMiB, "vmHwmMiB": hwmMiB, "limitMiB": limitMiB, "enforced": false},
		}
	}
	pass := hwm <= cfg.MemLimitBytes
	return Gate{
		Pass:    pass,
		Gate:    fmt.Sprintf("精简验收驱动（go build -trimpath -ldflags=\"-s -w\"）完整 workload 后 /proc/self/status VmHWM ≤ %d MiB", limitMiB),
		Actual:  fmt.Sprintf("VmRSS=%.2f MiB VmHWM=%.2f MiB（上限 %d MiB，余量 %.1f MiB）", rssMiB, hwmMiB, limitMiB, float64(limitMiB)-hwmMiB),
		Metrics: map[string]any{"vmRssMiB": rssMiB, "vmHwmMiB": hwmMiB, "limitMiB": limitMiB, "enforced": true},
	}
}

func idRangeCheck(start, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = start + i
	}
	return out
}

func firstN(ids []int, n int) map[int]bool {
	out := map[int]bool{}
	for i := 0; i < n && i < len(ids); i++ {
		out[ids[i]] = true
	}
	return out
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func recMissing(r *jointcluster.RecoveryReport) int {
	if r == nil {
		return -1
	}
	return r.Missing
}
func recMismatch(r *jointcluster.RecoveryReport) int {
	if r == nil {
		return -1
	}
	return r.Mismatch
}
func recRecovered(r *jointcluster.RecoveryReport) int {
	if r == nil {
		return 0
	}
	return r.RecoveredUnion
}
