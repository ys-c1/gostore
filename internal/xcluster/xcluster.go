// Package xcluster 做跨集群同步与冲突标记。
//
// 两个集群可能同时改同一个键，同步记录到达顺序与时钟顺序无关。本包用
// (Clock, Origin) 全序做最后写入裁决：时钟大者胜；时钟相等时按源集群
// 标识字典序决胜，保证任意到达顺序、任意同步方向下两个集群得到同一个
// 结果，而不是“谁后到谁覆盖”或“本地永远赢”。
package xcluster

// Record 是一条待同步记录。Value 是该键在这次写入中的值。
type Record struct {
	Key    string
	Origin string
	Clock  int
	Value  int
}

// Compare 比较同一键的两条记录的裁决优先级。
//
// 返回 1 表示 a 严格更新、应保留 a；返回 -1 表示 b 严格更新；
// 返回 0 表示两条记录同序（Clock 与 Origin 都相同）。
//
// 排序规则是全序：先比 Clock（大者新），Clock 相等再比 Origin
// （字典序小者胜）。等时钟边界上这个确定性 tie-break 让双向同步收敛，
// 不依赖记录到达先后，也不依赖哪一端是本地。
func Compare(a, b Record) int {
	if a.Clock != b.Clock {
		if a.Clock > b.Clock {
			return 1
		}
		return -1
	}
	if a.Origin != b.Origin {
		if a.Origin < b.Origin {
			return 1
		}
		return -1
	}
	return 0
}

// Resolve 返回两条记录中应当保留的那一条。参数顺序不影响结果。
func Resolve(a, b Record) Record {
	if Compare(a, b) >= 0 {
		return a
	}
	return b
}

// Decide 是同步决策的纯函数入口，等价于 Resolve：给定本地与远端两条
// 同键记录，返回按时钟全序应当保留的记录。一次决策只做整数比较，
// 不碰地图、不加锁，耗时在百纳秒量级。
func Decide(local, remote Record) Record { return Resolve(local, remote) }

// Prefer 判断本地记录是否应保留：时钟大者保留；时钟相等时按 Origin
// 全序裁决。旧实现用 local.Clock >= remote.Clock，等时钟时恒偏本地，
// 双向同步会让两个集群各自保留自己的记录而无法收敛。
func Prefer(local, remote Record) bool {
	return Compare(local, remote) >= 0
}

// SameOrigin 判断是否来自同一源集群。
func SameOrigin(a, b Record) bool { return a.Origin == b.Origin }
