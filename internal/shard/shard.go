// Package shard 做分片分配与再均衡。
package shard

// Assign 把 shards 个分片分给 nodes 个节点。
func Assign(shards, nodes int) ([]int, bool) {
	if shards < 0 || nodes <= 0 {
		return nil, false
	}
	out := make([]int, nodes)
	for i := 0; i < shards; i++ {
		out[i%nodes]++
	}
	return out, true
}

// Moved 返回再均衡需要搬迁的分片数。
func Moved(before, after []int) int {
	n := 0
	for i := range before {
		if i >= len(after) {
			n += before[i]
			continue
		}
		if before[i] > after[i] {
			n += before[i] - after[i]
		}
	}
	return n
}

// Skew 返回极差。
func Skew(v []int) int {
	if len(v) == 0 {
		return 0
	}
	min, max := v[0], v[0]
	for _, x := range v {
		if x < min {
			min = x
		}
		if x > max {
			max = x
		}
	}
	return max - min
}
