package failback

import "errors"

// 构造期错误：路由器只在创建时校验一次，热路径不返回 error、不产生分支开销。
var (
	errSameNode  = errors.New("failback: primary 与 backup 不能是同一节点")
	errBadConfig = errors.New("failback: 配置非法，阈值必须为正且历史长度不小于阈值")
)

// ErrSameNode / ErrBadConfig 暴露给调用方做 errors.Is 判定。
var (
	ErrSameNode  = errSameNode
	ErrBadConfig = errBadConfig
)
