package xcluster

// Round 是两个集群围绕同一个键的一轮并发写与同步。
//
// A、B 分别来自 originA、originB 两个集群的并发写入；High、Low 是按
// 时钟排出的较新/较旧记录。事故场景里 High 先到达、Low 后到达，
// 而缺陷实现按到达顺序无条件覆盖，于是每轮都被迟到的低时钟记录回滚。
type Round struct {
	Index   int
	Key     string
	A       Record
	B       Record
	High    Record
	Low     Record
	HighIsA bool
}

// BuildIncidentRounds 构造 n 轮题面事故负载。
//
// 每轮两条并发写的时钟是相邻的递增整数 2r+1 与 2r+2，因此跨轮次时
// 键时钟持续前进；哪一个集群拿到高时钟在奇偶轮交替，覆盖两个同步
// 方向。每轮的送达顺序固定为 High 先、Low 后——正是“后到的记录
// 覆盖时钟更大的记录”的事故时序。
func BuildIncidentRounds(n int, originA, originB, key string) []Round {
	rounds := make([]Round, 0, n)
	for r := 0; r < n; r++ {
		lowClock := 2*r + 1
		highClock := 2*r + 2
		var a, b, high, low Record
		highIsA := r%2 == 0
		if highIsA {
			a = Record{Key: key, Origin: originA, Clock: highClock, Value: 1000 + r}
			b = Record{Key: key, Origin: originB, Clock: lowClock, Value: 2000 + r}
			high, low = a, b
		} else {
			a = Record{Key: key, Origin: originA, Clock: lowClock, Value: 1000 + r}
			b = Record{Key: key, Origin: originB, Clock: highClock, Value: 2000 + r}
			high, low = b, a
		}
		rounds = append(rounds, Round{
			Index: r, Key: key, A: a, B: b, High: high, Low: low, HighIsA: highIsA,
		})
	}
	return rounds
}

// BuildEqualClockRounds 构造等时钟边界负载：同一轮两条记录时钟相同、
// 值不同、来源不同；时钟随轮次递增，使新一轮整体新于上一轮。
// 正确裁决必须按 Origin 字典序在两个集群上收敛到同一条记录。
func BuildEqualClockRounds(n int, originA, originB, key string) []Round {
	rounds := make([]Round, 0, n)
	for r := 0; r < n; r++ {
		clock := 1000 + r
		a := Record{Key: key, Origin: originA, Clock: clock, Value: 10000 + r}
		b := Record{Key: key, Origin: originB, Clock: clock, Value: 20000 + r}
		// 等时钟下的全序胜者是 Origin 字典序较小者，另一条是败者。
		var high, low Record
		if Compare(a, b) >= 0 {
			high, low = a, b
		} else {
			high, low = b, a
		}
		rounds = append(rounds, Round{
			Index: r, Key: key, A: a, B: b, High: high, Low: low,
			HighIsA: Compare(a, b) >= 0,
		})
	}
	return rounds
}
