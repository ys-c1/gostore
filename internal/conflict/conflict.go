// Package conflict 做冲突解决与最后写赢。
package conflict

// Version 是带版本的值。
type Version struct {
	Key    string
	Value  string
	Clock  int
	Node   int
}

// Resolve 返回胜出的版本：时钟大者胜，相同则节点号小者胜。
func Resolve(a, b Version) Version {
	if a.Clock != b.Clock {
		if a.Clock > b.Clock {
			return a
		}
		return b
	}
	if a.Node <= b.Node {
		return a
	}
	return b
}

// Conflicted 判断两个版本是否冲突。
func Conflicted(a, b Version) bool {
	return a.Key == b.Key && a.Clock == b.Clock && a.Value != b.Value
}
