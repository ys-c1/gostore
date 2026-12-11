package verify

import (
	"errors"
	"fmt"
	"hash/crc32"
)

// ErrCorrupt 表示块内容与写入时记录的校验和不一致，即静默损坏。
// ReadBlock 检出损坏时返回的错误可用 errors.Is/errors.As 识别：
//
//	var c Corruption
//	if errors.As(err, &c) { /* c.ID / c.Stored / c.Computed */ }
var ErrCorrupt = errors.New("verify: block checksum mismatch")

// Checksum 计算块内容的 CRC32-IEEE 校验和（amd64 上走硬件/CLMUL 优化实现）。
//
// 边界事实：空内容的校验和就是 0。因此 0 是一个合法的校验和取值，
// 绝不能把 Sum==0 当作“没有校验和/跳过校验”的哨兵，否则校验和恰好为 0
// 的损坏块会被静默放行。
func Checksum(data []byte) uint32 {
	return crc32.ChecksumIEEE(data)
}

// DataBlock 是一个带载荷与权威校验和的块。
//
// Checksum 是写入路径记录在元数据/索引中的标签（对应骨架 Block.Sum），
// 校验时对 Data 重新计算得到 Now，二者无条件比较。
type DataBlock struct {
	ID       int
	Data     []byte
	Checksum uint32
}

// Corruption 描述一个被检出的损坏块。
type Corruption struct {
	ID       int    // 块编号
	Stored   uint32 // 记录的校验和（标签）
	Computed uint32 // 对当前内容重算的校验和
}

// Error 实现 error。
func (c Corruption) Error() string {
	return fmt.Sprintf("verify: block %d corrupt: stored checksum %#08x != computed %#08x",
		c.ID, c.Stored, c.Computed)
}

// Is 让 Corruption 与哨兵 ErrCorrupt 可用 errors.Is 匹配。
func (c Corruption) Is(target error) bool {
	return target == ErrCorrupt
}

// VerifyBlock 校验单个块：无条件重算 CRC32 并与记录值比较。
//
// 不做任何“校验和为 0 就跳过”的特殊处理——0 与其他 uint32 取值一视同仁。
// 返回的 ok 为 true 表示完整一致；否则返回的 Corruption 带有两侧校验和。
func VerifyBlock(b DataBlock) (Corruption, bool) {
	computed := crc32.ChecksumIEEE(b.Data)
	if computed == b.Checksum {
		return Corruption{}, true
	}
	return Corruption{ID: b.ID, Stored: b.Checksum, Computed: computed}, false
}

// VerifyBlocks 校验整批块，按输入顺序返回全部损坏块编号与细节。
//
// 即使前面已经发现损坏也会继续扫完整个批次，保证损坏检出率为 100%，
// 而不是遇到第一个 mismatch 就提前返回（那正是“8 处只上报 3 处”的一类成因）。
func VerifyBlocks(bs []DataBlock) []Corruption {
	var corrupt []Corruption
	for _, b := range bs {
		if c, ok := VerifyBlock(b); !ok {
			corrupt = append(corrupt, c)
		}
	}
	return corrupt
}

// CorruptIDs 是 VerifyBlocks 的编号便捷视图，保持输入顺序。
func CorruptIDs(cs []Corruption) []int {
	ids := make([]int, 0, len(cs))
	for _, c := range cs {
		ids = append(ids, c.ID)
	}
	return ids
}

// ReadBlock 是读路径的唯一入口：先校验，通过后才交付内容。
//
// 校验失败时返回 nil 与 *Corruption 值错误（errors.Is 命中 ErrCorrupt），
// 调用方拿不到任何字节，从链路上保证“读出错误内容”为 0。
func ReadBlock(b DataBlock) ([]byte, error) {
	if c, ok := VerifyBlock(b); !ok {
		return nil, c
	}
	return b.Data, nil
}
