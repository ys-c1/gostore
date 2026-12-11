// Package snapshot 做快照传输与安装。
package snapshot

// Meta 是快照元信息。
type Meta struct {
	Index  int
	Term   int
	Bytes  int
}

// Chunks 返回按块大小切分的块数。
func Chunks(m Meta, chunkBytes int) int {
	if chunkBytes <= 0 || m.Bytes <= 0 {
		return 0
	}
	return (m.Bytes + chunkBytes - 1) / chunkBytes
}

// Accept 判断是否接受快照：比本地更新才接受。
func Accept(local, incoming Meta) bool {
	return incoming.Index > local.Index
}

// Installable 判断快照是否完整。
func Installable(got, want int) bool { return want > 0 && got >= want }
