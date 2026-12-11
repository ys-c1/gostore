package oplog

// 题面事故语料的确定性构造。
//
// 一条操作日志共 420 条记录：
//   - 前 120 条是连续序号 1..120（首个断号之前的安全前缀）；
//   - 第 121 个序号 121 缺失 → 第 1 处断号，下一条记录序号为 122；
//   - 其后 300 条记录即旧回放越过首个断号后无条件执行的操作，恰好对应
//     题面“300 次操作作用在不同版本上”；
//   - 这 300 条尾部记录的相邻转移中再安排 13 处 +2 跳号（每处缺一个
//     序号），与首个断号合计 14 处断号、14 个缺失序号。
//
// 所有位置固定写死，任何机器、任何运行次数构造出的日志逐字节一致，
// 验收数字因此可独立复现。
const (
	// IncidentPrefixRecords 首个断号之前的连续前缀条数。
	IncidentPrefixRecords = 120
	// IncidentTailRecords 首个断号之后的记录条数（= 旧回放错版本操作数锚点）。
	IncidentTailRecords = 300
	// IncidentGapCount 题面锚点：断号处数。
	IncidentGapCount = 14
	// IncidentFirstGapIndex 首个断号的零基下标（= 前缀条数）。
	IncidentFirstGapIndex = IncidentPrefixRecords
	// IncidentFirstMissingSeq 首个缺失序号。
	IncidentFirstMissingSeq = IncidentPrefixRecords + 1
)

// incidentTailBreakAfter 是 300 条尾部记录中 13 个断号转移的位置：
// 值 j 表示 tail[j] → tail[j+1] 之间发生一次 +2 跳号。共 13 个、互不相同，
// 且都落在 0..298 的合法转移区间内。
var incidentTailBreakAfter = []int{
	20, 45, 70, 95, 120, 145, 170,
	195, 220, 245, 265, 280, 290,
}

// IncidentSpec 是事故语料的可核验锚点摘要，全部由 IncidentLog 经
// Gaps/LegacyReplay 实际计算，不手工维护计数。
type IncidentSpec struct {
	Records            int   `json:"records"`
	PrefixRecords      int   `json:"prefixRecords"`
	TailRecords        int   `json:"tailRecords"`
	GapCount           int   `json:"gapCount"`
	FirstGapIndex      int   `json:"firstGapIndex"`
	FirstGapPosition   int   `json:"firstGapPosition"`
	FirstPrevSeq       int   `json:"firstPrevSeq"`
	FirstExpectedSeq   int   `json:"firstExpectedSeq"`
	FirstGotSeq        int   `json:"firstGotSeq"`
	FirstMissingSeq    int   `json:"firstMissingSeq"`
	GapIndices         []int `json:"gapIndices"`
	GapPositions       []int `json:"gapPositions"`
	MissingSeqs        []int `json:"missingSeqs"`
	LastSeq            int   `json:"lastSeq"`
	FixedApplied       int   `json:"fixedApplied"`
	LegacyApplied      int   `json:"legacyApplied"`
	LegacyCorrect      int   `json:"legacyCorrectVersion"`
	LegacyWrongVersion int   `json:"legacyWrongVersion"`
	LegacyWrongSeqsN   int   `json:"legacyWrongVersionSeqsCount"`
}

// IncidentLog 返回一份全新的事故语料（调用方可任意修改，不影响后续调用）。
func IncidentLog() []Rec {
	breaks := make(map[int]struct{}, len(incidentTailBreakAfter))
	for _, j := range incidentTailBreakAfter {
		breaks[j] = struct{}{}
	}

	total := IncidentPrefixRecords + IncidentTailRecords
	rs := make([]Rec, 0, total)

	// 安全前缀：序号 1..120 严格连续。
	for seq := 1; seq <= IncidentPrefixRecords; seq++ {
		rs = append(rs, Rec{Seq: seq, OK: true})
	}

	// 首个断号：序号 121 缺失，第一条尾部记录从 122 开始。
	seq := IncidentFirstMissingSeq + 1 // 122
	for j := 0; j < IncidentTailRecords; j++ {
		rs = append(rs, Rec{Seq: seq, OK: true})
		if j < IncidentTailRecords-1 {
			seq++ // 正常相邻 +1
			if _, ok := breaks[j]; ok {
				seq++ // 该转移再跳过一个序号，形成尾部第 k 处断号
			}
		}
	}
	return rs
}

// NewIncidentSpec 基于 IncidentLog 计算全部锚点，并跑一次旧形态计量，
// 保证摘要与真实语料、真实算法一致。
func NewIncidentSpec() IncidentSpec {
	rs := IncidentLog()
	gaps := Gaps(rs)
	legacy := LegacyReplay(rs, nil)

	spec := IncidentSpec{
		Records:            len(rs),
		PrefixRecords:      IncidentPrefixRecords,
		TailRecords:        IncidentTailRecords,
		GapCount:           len(gaps),
		LegacyApplied:      legacy.Applied,
		LegacyCorrect:      legacy.Correct,
		LegacyWrongVersion: legacy.WrongVersion,
		LegacyWrongSeqsN:   len(legacy.WrongSeqs),
	}
	spec.GapIndices = make([]int, 0, len(gaps))
	spec.GapPositions = make([]int, 0, len(gaps))
	spec.MissingSeqs = make([]int, 0, len(gaps))
	for _, g := range gaps {
		spec.GapIndices = append(spec.GapIndices, g.Index)
		spec.GapPositions = append(spec.GapPositions, g.Position)
		spec.MissingSeqs = append(spec.MissingSeqs, g.Missing...)
	}
	if len(gaps) > 0 {
		first := gaps[0]
		spec.FirstGapIndex = first.Index
		spec.FirstGapPosition = first.Position
		spec.FirstPrevSeq = first.PrevSeq
		spec.FirstExpectedSeq = first.ExpectedSeq
		spec.FirstGotSeq = first.GotSeq
		if len(first.Missing) > 0 {
			spec.FirstMissingSeq = first.Missing[0]
		}
	}
	if len(rs) > 0 {
		spec.LastSeq = rs[len(rs)-1].Seq
	}
	// 修复后回放必然在首个断号停止，应用数 = 首个断号下标。
	if len(gaps) > 0 {
		spec.FixedApplied = gaps[0].Index
	} else {
		spec.FixedApplied = len(rs)
	}
	return spec
}

// CanonicalPrefixSeqs 返回事故语料在首个断号之前应被观测到的序号向量
// （1..IncidentPrefixRecords），供并发回放一致性比对。
func CanonicalPrefixSeqs() []int {
	out := make([]int, IncidentPrefixRecords)
	for i := range out {
		out[i] = i + 1
	}
	return out
}
