package verify

import "testing"

// BenchmarkChecksum4K 度量单块 4KiB CRC32-IEEE 的纯吞吐。
func BenchmarkChecksum4K(b *testing.B) {
	data := make([]byte, SceneBlockSize)
	fillDeterministic(data, 1)
	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	var sink uint32
	for i := 0; i < b.N; i++ {
		sink ^= Checksum(data)
	}
	if sink == 0xdeadbeef { // 防止编译器优化掉（实际几乎不可能）
		b.Fatal("unreachable")
	}
}

// BenchmarkVerifyBlock4K 度量单块完整校验（重算 + 比较 + 错误构造）。
func BenchmarkVerifyBlock4K(b *testing.B) {
	s := BuildAcceptanceScene()
	block := s.Golden[0]
	b.SetBytes(int64(len(block.Data)))
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		_, ok = VerifyBlock(block)
	}
	if !ok {
		b.Fatal("基准块应健康")
	}
}

// BenchmarkVerifyScene64 度量整个验收场景（65 块 ≈ 260KiB）的批量校验。
func BenchmarkVerifyScene64(b *testing.B) {
	s := BuildAcceptanceScene()
	b.SetBytes(int64(SceneBlockSize * SceneBlockCount))
	b.ResetTimer()
	var n int
	for i := 0; i < b.N; i++ {
		n = len(VerifyBlocks(s.Disk))
	}
	if n != len(SceneCorruptIDs) {
		b.Fatalf("基准场景损坏数=%d want %d", n, len(SceneCorruptIDs))
	}
}
