package verify

import (
	"bytes"
	"errors"
)

// 题面验收场景的固定口径。所有数字都是确定性的，测试与 cmd/verifycheck 共用同一份构造，
// 避免“测试里一个场景、验收程序里另一个场景”的口径漂移。
const (
	// SceneBlockSize 是场景中普通块的载荷大小（4 KiB）。
	SceneBlockSize = 4096
	// SceneBlockCount 是普通块数量，编号 1..SceneBlockCount。
	SceneBlockCount = 64
	// SceneZeroBoundaryID 是一个合法的空块：内容为空，CRC32 恰为 0。
	SceneZeroBoundaryID = 1001
)

// SceneCorruptIDs 是题面“8 处静默损坏”的固定编号，按块序排列。
var SceneCorruptIDs = []int{7, 12, 18, 26, 33, 41, 52, 64}

// SceneReportedIDs 是旧上报链路实际能报出来的 3 处：
// 数据被翻转但记录的非零校验和还在，朴素不等比较可以发现。
var SceneReportedIDs = []int{7, 12, 18}

// SceneZeroTagIDs 是旧实现漏掉的 5 处：损坏同时把校验和标签落成 0，
// 旧代码把 Sum==0 当成“无校验”直接跳过，于是读出错误内容。
var SceneZeroTagIDs = []int{26, 33, 41, 52, 64}

// AcceptanceScene 是题面事故的确定性复现场景。
type AcceptanceScene struct {
	BlockSize      int
	Golden         []DataBlock // 原始正确块（权威内容与校验和），含合法零校验空块
	Disk           []DataBlock // 实际落盘/读路径看到的块，已注入 8 处损坏
	CorruptIDs     []int       // ground-truth 损坏编号（8 个）
	ReportedIDs    []int       // 旧链路上报编号（3 个）
	ZeroTagIDs     []int       // 零标签损坏编号（5 个）
	ZeroBoundaryID int
}

// BuildAcceptanceScene 构造固定种子场景。两次调用结果完全一致。
func BuildAcceptanceScene() AcceptanceScene {
	golden := make([]DataBlock, 0, SceneBlockCount+1)
	for id := 1; id <= SceneBlockCount; id++ {
		data := make([]byte, SceneBlockSize)
		fillDeterministic(data, id)
		golden = append(golden, DataBlock{ID: id, Data: data, Checksum: Checksum(data)})
	}
	// 合法边界块：空载荷 → CRC32-IEEE = 0，标签也是 0。
	golden = append(golden, DataBlock{ID: SceneZeroBoundaryID, Data: []byte{}, Checksum: 0})

	disk := make([]DataBlock, len(golden))
	for i, g := range golden {
		disk[i] = DataBlock{ID: g.ID, Data: append([]byte(nil), g.Data...), Checksum: g.Checksum}
	}
	byID := make(map[int]int, len(disk))
	for i, b := range disk {
		byID[b.ID] = i
	}

	// 前 3 处：单比特翻转，保留原非零标签（陈旧标签与新内容不符）。
	for _, id := range SceneReportedIDs {
		i := byID[id]
		off := (id * 137) % SceneBlockSize
		disk[i].Data[off] ^= 0x01
	}
	// 后 5 处：多比特翻转，并把校验和标签清零（零值哨兵退化点）。
	for _, id := range SceneZeroTagIDs {
		i := byID[id]
		off := (id * 211) % SceneBlockSize
		disk[i].Data[off] ^= 0xA5
		disk[i].Checksum = 0
	}

	return AcceptanceScene{
		BlockSize:      SceneBlockSize,
		Golden:         golden,
		Disk:           disk,
		CorruptIDs:     append([]int(nil), SceneCorruptIDs...),
		ReportedIDs:    append([]int(nil), SceneReportedIDs...),
		ZeroTagIDs:     append([]int(nil), SceneZeroTagIDs...),
		ZeroBoundaryID: SceneZeroBoundaryID,
	}
}

// fillDeterministic 用按块编号播种的 xorshift32 生成可复现载荷。
func fillDeterministic(dst []byte, id int) {
	state := uint32(0x5EED_2026) ^ uint32(id)*0x9E3779B9
	if state == 0 {
		state = 1
	}
	for i := range dst {
		x := state
		x ^= x << 13
		x ^= x >> 17
		x ^= x << 5
		state = x
		dst[i] = byte(state >> 24)
	}
}

// GoldenByID 建立编号到权威块的索引。
func (s AcceptanceScene) GoldenByID(id int) (DataBlock, bool) {
	for _, g := range s.Golden {
		if g.ID == id {
			return g, true
		}
	}
	return DataBlock{}, false
}

// LegacyBaselineResult 是旧事故路径在场景上的观测结果。
type LegacyBaselineResult struct {
	Reported    []int // 旧上报链路明确上报的损坏（期望恰为 3）
	WrongRead   []int // 旧读路径把损坏内容当正确内容交付的块（期望恰为 5）
	DeliveredOK int   // 读出内容与 Golden 逐字节一致的块数
}

// RunLegacyBaseline 用题面事故中的旧行为模型跑一遍场景，仅作验收对照：
//
//   - 标签为 0 时旧实现把它当作“没有校验和”，跳过校验直接交付（零值哨兵缺陷）；
//   - 非零标签且重算不符时进入旧上报链路（3 处），上报后读路径拒绝交付；
//   - 其余块正常读出并与 Golden 比对。
//
// 该函数不是生产实现；修复后的行为以 VerifyBlocks / ReadBlock / Verifier 为准。
func RunLegacyBaseline(s AcceptanceScene) LegacyBaselineResult {
	var r LegacyBaselineResult
	for _, b := range s.Disk {
		g, ok := s.GoldenByID(b.ID)
		if !ok {
			continue
		}
		if b.Checksum == 0 {
			// 退化点：零标签被当成“无需校验”，损坏内容被原样读出。
			if bytes.Equal(b.Data, g.Data) {
				r.DeliveredOK++
			} else {
				r.WrongRead = append(r.WrongRead, b.ID)
			}
			continue
		}
		if Checksum(b.Data) != b.Checksum {
			r.Reported = append(r.Reported, b.ID)
			continue // 已上报，读路径不再交付内容
		}
		if bytes.Equal(b.Data, g.Data) {
			r.DeliveredOK++
		} else {
			r.WrongRead = append(r.WrongRead, b.ID)
		}
	}
	return r
}

// ReadAudit 是修复后读路径在整个场景上的审计结果。
type ReadAudit struct {
	WrongContent   int   // 无错误返回但内容与 Golden 不一致的次数（必须为 0）
	ExplicitErrors int   // ReadBlock 返回 ErrCorrupt 的块数（期望 8）
	HealthyExact   int   // 成功返回且与 Golden 逐字节一致的块数
	WrongIDs       []int // 出现错误内容的块编号
	ErroredIDs     []int // 明确报错的块编号
}

// AuditReadPath 对场景 Disk 逐块走 ReadBlock，并与 Golden 比对内容。
func AuditReadPath(s AcceptanceScene) ReadAudit {
	var a ReadAudit
	for _, b := range s.Disk {
		g, ok := s.GoldenByID(b.ID)
		if !ok {
			continue
		}
		data, err := ReadBlock(b)
		if err != nil {
			if IsCorruptionError(err) {
				a.ExplicitErrors++
				a.ErroredIDs = append(a.ErroredIDs, b.ID)
			}
			continue
		}
		if bytes.Equal(data, g.Data) {
			a.HealthyExact++
		} else {
			a.WrongContent++
			a.WrongIDs = append(a.WrongIDs, b.ID)
		}
	}
	return a
}

// IsCorruptionError 报告 err 是否为 verify 的损坏错误（errors.Is 命中 ErrCorrupt）。
func IsCorruptionError(err error) bool {
	return errors.Is(err, ErrCorrupt)
}
