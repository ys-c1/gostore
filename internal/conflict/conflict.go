// Package conflict 做冲突解决与最后写赢。
//
// 冲突解决必须是确定性的全序：同一组版本无论以什么顺序到达、在哪个
// 副本上合并，都必须收敛到同一个胜出者。旧实现只比较时钟和节点号，
// 当两个地域的时钟恰好相同、且节点号也各自从 1 开始时（两个地域都有
// “1 号节点”），大小关系退化为参数顺序：Resolve(a,b) 返回 a，
// Resolve(b,a) 返回 b。各副本按自己的到达顺序合并，读到的值因此不同。
//
// 现补齐为三层确定性比较：
//
//  1. 时钟大者胜；
//  2. 时钟相同，节点号小者胜；
//  3. 节点号也相同，值字典序小者胜（内容兜底，仍与到达顺序无关）。
//
// 三层都用版本自身的标识/内容比较，构成全序（相同则为同一版本），
// 可交换、可结合、幂等，所以任意合并顺序结果一致。
package conflict

// Version 是带版本的值。
type Version struct {
	Key   string
	Value string
	Clock int
	Node  int
}

// Compare 返回版本的全序比较：>0 表示 a 胜出，<0 表示 b 胜出，
// 0 表示两个版本完全相同。Compare 满足反对称性：Compare(a,b) == -Compare(b,a)。
func Compare(a, b Version) int {
	if a.Clock != b.Clock {
		if a.Clock > b.Clock {
			return 1
		}
		return -1
	}
	if a.Node != b.Node {
		if a.Node < b.Node {
			return 1
		}
		return -1
	}
	if a.Value != b.Value {
		if a.Value < b.Value {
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

// Resolve 返回胜出的版本：时钟大者胜；时钟相同节点号小者胜；
// 节点号也相同则值字典序小者胜。结果与参数顺序无关。
func Resolve(a, b Version) Version {
	if Compare(a, b) >= 0 {
		return a
	}
	return b
}

// ResolveAll 把一组版本归并为一个胜出者。第二个返回值在输入为空时为 false。
// 归并满足交换律、结合律与幂等性，因此与版本的到达顺序无关。
func ResolveAll(vs []Version) (Version, bool) {
	if len(vs) == 0 {
		return Version{}, false
	}
	out := vs[0]
	for _, v := range vs[1:] {
		out = Resolve(out, v)
	}
	return out, true
}

// Conflicted 判断两个版本是否冲突：同一个键、时钟相同、值不同。
func Conflicted(a, b Version) bool {
	return a.Key == b.Key && a.Clock == b.Clock && a.Value != b.Value
}
