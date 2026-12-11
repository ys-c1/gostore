// Package xcluster 做跨集群同步与冲突标记。
//
// 与 internal/conflict 一样，跨集群的“保留哪条记录”必须是确定性的全序：
// 旧实现 Prefer(local, remote) 用 local.Clock >= remote.Clock，
// 时钟相同时本地与远端互相都“应保留”，两个集群各留自己的值，
// 同步永远不收敛。
//
// 现在改为：时钟大者保留；时钟相同按来源集群名（Origin）字典序小者保留；
// 再相同按 Key 字典序小者保留。比较满足反对称性——只有两条记录完全相同
// （同一来源在同一时钟上的重传）时双方才都返回 true，此时保留哪条都一样。
package xcluster

// Record 是一条待同步记录。
type Record struct {
	Key    string
	Origin string
	Clock  int
}

// Compare 返回记录的全序比较：>0 表示 a 应保留，<0 表示 b 应保留，
// 0 表示两条记录完全相同。满足 Compare(a,b) == -Compare(b,a)。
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
	if a.Key != b.Key {
		if a.Key < b.Key {
			return 1
		}
		return -1
	}
	return 0
}

// Prefer 判断本地记录是否应保留。时钟大者保留；时钟相同来源集群名
// 字典序小者保留；来源也相同则两条记录等价（同一写入的重传）。
// 除完全相同的记录外，Prefer(a,b) 与 Prefer(b,a) 不会同时为真。
func Prefer(local, remote Record) bool {
	return Compare(local, remote) >= 0
}

// Resolve 返回应保留的记录，结果与参数顺序无关。
func Resolve(a, b Record) Record {
	if Compare(a, b) >= 0 {
		return a
	}
	return b
}

// ResolveAll 把一组记录归并为一个胜出者；输入为空时第二个返回值为 false。
func ResolveAll(rs []Record) (Record, bool) {
	if len(rs) == 0 {
		return Record{}, false
	}
	out := rs[0]
	for _, r := range rs[1:] {
		out = Resolve(out, r)
	}
	return out, true
}

// SameOrigin 判断是否来自同一源集群。
func SameOrigin(a, b Record) bool { return a.Origin == b.Origin }
