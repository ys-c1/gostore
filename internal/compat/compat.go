// Package compat 做协议版本协商与兼容判定。
//
// 兼容规则遵循语义化版本：主版本号是不兼容的协议变更，主版本不同即拒绝
// 互通；同主版本内允许旧次版本节点加入，协商取双方都支持的最低次版本。
package compat

import "strconv"

// Version 是版本号。
type Version struct {
	Major int
	Minor int
}

// valid 判定版本号自身是否合法：主版本必须为正，次版本不允许为负。
func (v Version) valid() bool {
	return v.Major > 0 && v.Minor >= 0
}

// String 渲染成 "主.次" 形式，非法版本返回 "0.0"。
func (v Version) String() string {
	if !v.valid() {
		return "0.0"
	}
	return strconv.Itoa(v.Major) + "." + strconv.Itoa(v.Minor)
}

// ParseVersion 解析 "主.次" 形式的版本号。
// 空串、字段缺失、非数字或数值非法都返回错误，绝不返回半成品版本。
func ParseVersion(s string) (Version, error) {
	dot := -1
	for i := 0; i < len(s); i++ {
		if s[i] == '.' {
			if dot >= 0 {
				return Version{}, errInvalidVersion(s)
			}
			dot = i
		}
	}
	if dot <= 0 || dot == len(s)-1 {
		return Version{}, errInvalidVersion(s)
	}
	major, err := strconv.Atoi(s[:dot])
	if err != nil {
		return Version{}, errInvalidVersion(s)
	}
	minor, err := strconv.Atoi(s[dot+1:])
	if err != nil {
		return Version{}, errInvalidVersion(s)
	}
	v := Version{Major: major, Minor: minor}
	if !v.valid() {
		return Version{}, errInvalidVersion(s)
	}
	return v, nil
}

// Compatible 判断两个版本能否互通：双方版本合法且主版本相同才兼容。
// 主版本不同（例如 2.x 对 3.x）一律拒绝，滚动升级期间不会跨主版本协商。
func Compatible(a, b Version) bool {
	if !a.valid() || !b.valid() {
		return false
	}
	return a.Major == b.Major
}

// Negotiate 返回可用的最低版本：兼容时取次版本较小者，
// 不兼容时 ok 为 false，返回零值 Version，调用方必须拒绝该连接。
func Negotiate(a, b Version) (Version, bool) {
	if !Compatible(a, b) {
		return Version{}, false
	}
	if a.Minor < b.Minor {
		return a, true
	}
	return b, true
}

// Result 是一次版本握手的结果。
type Result struct {
	// Local 与 Remote 是握手双方声明的版本。
	Local  Version
	Remote Version
	// Agreed 是协商出的协议版本；OK 为 false 时为零值，不可使用。
	Agreed Version
	// OK 为 false 表示协商失败，连接必须被拒绝。
	OK bool
}

// Handshake 无状态、无锁、零分配，可被任意多 goroutine 并发调用，
// 同一对版本在任意并发下得到完全一致的结果。
func Handshake(local, remote Version) Result {
	agreed, ok := Negotiate(local, remote)
	return Result{
		Local:  local,
		Remote: remote,
		Agreed: agreed,
		OK:     ok,
	}
}

// Handshaker 表示协议握手方，自身不可变，可安全并发使用。
// 不持有任何 map、缓存或可变状态，常驻开销仅为一个 Version 字面对量。
type Handshaker struct {
	local Version
}

// NewHandshaker 为指定本地版本创建握手方；版本非法时返回错误，
// 避免一个非法节点被放进集群后在每次握手时才暴露问题。
func NewHandshaker(local Version) (*Handshaker, error) {
	if !local.valid() {
		return nil, errInvalidVersion(local.String())
	}
	return &Handshaker{local: local}, nil
}

// Local 返回握手方的本地版本。
func (h *Handshaker) Local() Version { return h.local }

// Handshake 以本地版本与对端声明版本协商，语义同包级 Handshake。
func (h *Handshaker) Handshake(remote Version) Result {
	return Handshake(h.local, remote)
}

// versionError 承载解析/构造失败的原始输入。
type versionError struct{ msg string }

func (e *versionError) Error() string { return e.msg }

func errInvalidVersion(raw string) error {
	return &versionError{msg: "compat: invalid version: " + raw}
}
