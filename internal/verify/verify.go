// Package verify 做校验和与静默损坏检测。
package verify

// Block 是带校验的块。
type Block struct {
	ID  int
	Sum uint32
	Now uint32
}

// Corrupt 返回损坏块编号。
func Corrupt(bs []Block) []int {
	var out []int
	for _, b := range bs {
		if b.Sum != b.Now {
			out = append(out, b.ID)
		}
	}
	return out
}

// Silent 判断是否发生静默损坏：内容变了但没报错。
func Silent(b Block, reported bool) bool {
	return b.Sum != b.Now && !reported
}
