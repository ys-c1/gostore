package reconcile

import (
	"encoding/binary"
	"testing"
)

// TestXXH64KnownVectors 用公开标准向量与独立 Python 参照实现
// （/home/ys/recon-data-gostore-reconcile/scratch/xxh_ref.py 的同源转录）
// 生成的向量核对纯 Go xxh64，覆盖空串、短串、31/32/33 字节边界、
// 256 字节与 1MiB（走 32 字节四累加器 lane 循环）路径。
func TestXXH64KnownVectors(t *testing.T) {
	seed2 := fingerprintSeed2

	// 输入构造与 Python 参照逐字节一致。
	len31 := make([]byte, 31)
	for i := range len31 {
		len31[i] = byte((i*7 + 3) & 0xff)
	}
	len32 := make([]byte, 32)
	for i := range len32 {
		len32[i] = byte((i*7 + 3) & 0xff)
	}
	len33 := make([]byte, 33)
	for i := range len33 {
		len33[i] = byte((i*7 + 3) & 0xff)
	}
	range256 := make([]byte, 256)
	for i := range range256 {
		range256[i] = byte(i)
	}
	pattern1000 := make([]byte, 1000)
	for i := range pattern1000 {
		pattern1000[i] = byte((i*1103515245 + 12345) & 0xff)
	}
	block1m := make([]byte, 1<<20)
	for i := range block1m {
		block1m[i] = byte((i*131 + i>>8) & 0xff)
	}

	cases := []struct {
		name      string
		data      []byte
		seed0Want uint64
		seed2Want uint64
	}{
		{"empty", []byte{}, 17241709254077376921, 14138100816866770944},
		{"a", []byte("a"), 15154266338359012955, 11131892426046007497},
		{"abc", []byte("abc"), 4952883123889572249, 3373466177358769291},
		{"len31", len31, 11721285656260534553, 8454443041612958340},
		{"len32", len32, 2577116162849570199, 13790668104432944168},
		{"len33", len33, 5811842300876720004, 8849202863850973749},
		{"range256", range256, 2282408585429094475, 14711430322989599679},
		{"pattern1000", pattern1000, 4482443183819990027, 17404221874527793568},
		{"block1m", block1m, 15824928825300622579, 1831098662125708286},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := xxh64(tc.data, 0); got != tc.seed0Want {
				t.Fatalf("seed0 mismatch: got %#016x want %#016x", got, tc.seed0Want)
			}
			if got := xxh64(tc.data, seed2); got != tc.seed2Want {
				t.Fatalf("seed2 mismatch: got %#016x want %#016x", got, tc.seed2Want)
			}
		})
	}

	// 公开标准向量的十六进制形态（上面的十进制即这些值）。
	if got := xxh64(nil, 0); got != 0xEF46DB3751D8E999 {
		t.Fatalf("xxh64(empty) canonical mismatch: %#x", got)
	}
	if got := xxh64([]byte("a"), 0); got != 0xD24EC4F1A98C6E5B {
		t.Fatalf("xxh64(a) canonical mismatch: %#x", got)
	}
	if got := xxh64([]byte("abc"), 0); got != 0x44BC2CF5AD770999 {
		t.Fatalf("xxh64(abc) canonical mismatch: %#x", got)
	}
}

// TestFingerprintDistinct 验证不同内容指纹不同、同一内容稳定，
// 且 Digest 的两路种子确实都参与。
func TestFingerprintDistinct(t *testing.T) {
	base := make([]byte, 1<<16)
	for i := range base {
		base[i] = byte(i * 31)
	}
	same := Fingerprint(append([]byte(nil), base...))
	if Fingerprint(base) != same {
		t.Fatal("相同内容指纹必须稳定")
	}
	changed := append([]byte(nil), base...)
	changed[12345] ^= 0xff
	if Fingerprint(changed) == Fingerprint(base) {
		t.Fatal("单字节翻转必须改变指纹")
	}
	var zero Digest
	if Fingerprint(base) == zero {
		t.Fatal("指纹不应为全零")
	}
	// 小端编码可还原两路哈希。
	d := Fingerprint([]byte("abc"))
	if binary.LittleEndian.Uint64(d[0:8]) != xxh64([]byte("abc"), 0) {
		t.Fatal("Digest 前 8 字节应为 seed0 xxh64")
	}
	if binary.LittleEndian.Uint64(d[8:16]) != xxh64([]byte("abc"), fingerprintSeed2) {
		t.Fatal("Digest 后 8 字节应为 seed2 xxh64")
	}
}
