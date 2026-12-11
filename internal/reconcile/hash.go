// Package reconcile 实现两副本之间的块级分层对账与定点修复。
//
// 背景：旧方案以 1GB 整段摘要为单位比较，一段不一致就重传整段，
// 60GB 副本在最坏形态下一次核对要传 60GB。本包改用：
//
//   - 固定大小块（默认 1MiB）作为传输与修复单位；
//   - 块指纹为双种子 xxHash64 组成的 128bit 摘要；
//   - F 叉 Merkle 式摘要树自顶向下剪枝比对，只交换不一致子树的摘要，
//     元数据流量与差异块数量同阶，而不是与全量块数同阶；
//   - 差异块经长度前缀帧流式拉取，接收端逐块重算指纹校验后写入；
//   - 全部报文与载荷经过计数连接，传输字节数可精确核算；
//   - 扫描/建库并行、缓冲复用、摘要用紧凑数组，常驻内存有界。
//
// 协议是与传输无关的帧协议：生产环境可把 net.Pipe 换成 TCP/Unix socket，
// 编解码与计数不变。
package reconcile

import (
	"encoding/binary"
	"math/bits"
)

// xxHash64 算法常量（xxHash r42 / XXH64）。
const (
	xxPrime1 uint64 = 0x9E3779B185EBCA87
	xxPrime2 uint64 = 0xC2B2AE3D27D4EB4F
	xxPrime3 uint64 = 0x165667B19E3779F9
	xxPrime4 uint64 = 0x85EBCA77C2B2AE63
	xxPrime5 uint64 = 0x27D4EB2F165667C5

	// fingerprintSeed2 是第二路 64bit 哈希的种子，与种子 0 组合成 128bit 块指纹。
	fingerprintSeed2 uint64 = 0x9E3779B97F4A7C15

	// digestSize 是摘要宽度（双 xxh64）。
	digestSize = 16
)

// Digest 是一个 128bit 摘要：前 8 字节为种子 0 的 xxh64，
// 后 8 字节为 fingerprintSeed2 种子的 xxh64，小端存放。
type Digest [digestSize]byte

// xxh64 计算 data 的 xxHash64（纯 Go 实现，确定性、跨进程/跨机器一致）。
func xxh64(data []byte, seed uint64) uint64 {
	n := len(data)
	var h uint64
	i := 0

	if n >= 32 {
		v1 := seed + xxPrime1 + xxPrime2
		v2 := seed + xxPrime2
		v3 := seed
		v4 := seed - xxPrime1

		for ; i+32 <= n; i += 32 {
			v1 = xxRound(v1, binary.LittleEndian.Uint64(data[i:]))
			v2 = xxRound(v2, binary.LittleEndian.Uint64(data[i+8:]))
			v3 = xxRound(v3, binary.LittleEndian.Uint64(data[i+16:]))
			v4 = xxRound(v4, binary.LittleEndian.Uint64(data[i+24:]))
		}

		h = bits.RotateLeft64(v1, 1) +
			bits.RotateLeft64(v2, 7) +
			bits.RotateLeft64(v3, 12) +
			bits.RotateLeft64(v4, 18)
		h = xxMergeAcc(h, v1)
		h = xxMergeAcc(h, v2)
		h = xxMergeAcc(h, v3)
		h = xxMergeAcc(h, v4)
	} else {
		h = seed + xxPrime5
	}

	h += uint64(n)

	for ; i+8 <= n; i += 8 {
		k1 := xxRound(0, binary.LittleEndian.Uint64(data[i:]))
		h ^= k1
		h = bits.RotateLeft64(h, 27)*xxPrime1 + xxPrime4
	}
	for ; i+4 <= n; i += 4 {
		h ^= uint64(binary.LittleEndian.Uint32(data[i:])) * xxPrime1
		h = bits.RotateLeft64(h, 23)*xxPrime2 + xxPrime3
	}
	for ; i < n; i++ {
		h ^= uint64(data[i]) * xxPrime5
		h = bits.RotateLeft64(h, 11) * xxPrime1
	}

	h ^= h >> 33
	h *= xxPrime2
	h ^= h >> 29
	h *= xxPrime3
	h ^= h >> 32
	return h
}

func xxRound(acc, lane uint64) uint64 {
	acc += lane * xxPrime2
	acc = bits.RotateLeft64(acc, 31)
	acc *= xxPrime1
	return acc
}

func xxMergeAcc(h, acc uint64) uint64 {
	h ^= xxRound(0, acc)
	h = h*xxPrime1 + xxPrime4
	return h
}

// Fingerprint 计算块内容的 128bit 指纹。两路独立种子使随机碰撞概率约 2^-128。
func Fingerprint(block []byte) Digest {
	var d Digest
	binary.LittleEndian.PutUint64(d[0:8], xxh64(block, 0))
	binary.LittleEndian.PutUint64(d[8:16], xxh64(block, fingerprintSeed2))
	return d
}

// nodeDomain 分隔内部节点摘要与叶子摘要，避免结构混淆。
var nodeDomain = [1]byte{0x4E} // 'N'

// NodeDigest 由一个节点的全部子摘要计算节点摘要。
// 输入顺序即子节点下标顺序，位置信息由树结构本身承载。
func NodeDigest(children []Digest) Digest {
	buf := make([]byte, 0, 1+len(children)*digestSize)
	buf = append(buf, nodeDomain[0])
	for i := range children {
		buf = append(buf, children[i][:]...)
	}
	var d Digest
	binary.LittleEndian.PutUint64(d[0:8], xxh64(buf, 0))
	binary.LittleEndian.PutUint64(d[8:16], xxh64(buf, fingerprintSeed2))
	return d
}

// decodeDigest 从线报字节解码摘要。
func decodeDigest(b []byte) Digest {
	var d Digest
	copy(d[:], b)
	return d
}

// putDigest 把摘要写入线报缓冲。
func putDigest(buf []byte, d Digest) {
	copy(buf, d[:])
}
