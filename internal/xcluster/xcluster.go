// Package xcluster 做跨集群同步与冲突标记。
package xcluster

// Record 是一条待同步记录。
type Record struct {
	Key    string
	Origin string
	Clock  int
}

// Prefer 判断本地记录是否应保留：时钟大者保留。
func Prefer(local, remote Record) bool {
	return local.Clock >= remote.Clock
}

// SameOrigin 判断是否来自同一源集群。
func SameOrigin(a, b Record) bool { return a.Origin == b.Origin }
