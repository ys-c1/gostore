package vclock

// Relation 是两个向量时钟之间的因果关系。
type Relation int

const (
	// RelationConcurrent：两个时钟互有对方没有的更大分量，即真正并发。
	RelationConcurrent Relation = iota
	// RelationEqual：两个时钟的各分量完全相同。
	RelationEqual
	// RelationBefore：a 因果先于 b（a 的所有分量不大于 b，且至少一个严格更小）。
	RelationBefore
	// RelationAfter：a 因果后于 b。
	RelationAfter
)

// String 返回关系的中文名称，便于日志与验收报告阅读。
func (r Relation) String() string {
	switch r {
	case RelationEqual:
		return "equal"
	case RelationBefore:
		return "before"
	case RelationAfter:
		return "after"
	default:
		return "concurrent"
	}
}

// Clone 返回时钟的深拷贝。向量时钟在创建后视为不可变，
// 所有写入路径都通过 Clone/Merge 产出新 map，避免调用方共享底层 map 产生数据竞争。
func Clone(c Clock) Clock {
	if c == nil {
		return nil
	}
	out := make(Clock, len(c))
	for node, value := range c {
		out[node] = value
	}
	return out
}

// clocksEqual 按分量比较两个时钟：缺失分量按 0 处理，
// 因此 {1:0} 与 {} 视为相等。
func clocksEqual(a, b Clock) bool {
	for node, va := range a {
		if b[node] != va { // b 中缺失该键时取零值 0
			return false
		}
	}
	for node, vb := range b {
		if a[node] != vb {
			return false
		}
	}
	return true
}

// Compare 给出两个向量时钟的因果关系，是元数据冲突判定的唯一口径。
//
// 比较口径与既有 HappensBefore 完全一致：逐分量比较，缺失分量按 0；
// 任一时钟为空时沿用包内既有约定（vclock_test.go 锁定“空时钟不构成因果”），
// 此时非相等输入一律判为 RelationConcurrent。生产路径产生的时间戳至少含
// 写入节点自身的一个正分量，不会落到空时钟边界。
func Compare(a, b Clock) Relation {
	if clocksEqual(a, b) {
		return RelationEqual
	}
	if HappensBefore(a, b) {
		return RelationBefore
	}
	if HappensBefore(b, a) {
		return RelationAfter
	}
	return RelationConcurrent
}

// Dominates 判断 a 是否在向量时钟格上支配（大于等于）b：
// 对所有节点都有 a[node] >= b[node]（缺失按 0）。
func Dominates(a, b Clock) bool {
	for node, vb := range b {
		if a[node] < vb {
			return false
		}
	}
	return true
}
