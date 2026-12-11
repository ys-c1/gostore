// Package compat 做协议版本协商与兼容判定。
package compat

// Version 是版本号。
type Version struct {
	Major int
	Minor int
}

// Compatible 判断两个版本能否互通：主版本相同即可。
func Compatible(a, b Version) bool {
	if a.Major <= 0 || b.Major <= 0 {
		return false
	}
	return a.Major == b.Major
}

// Negotiate 返回可用的最低版本。
func Negotiate(a, b Version) (Version, bool) {
	if !Compatible(a, b) {
		return Version{}, false
	}
	if a.Minor < b.Minor {
		return a, true
	}
	return b, true
}
