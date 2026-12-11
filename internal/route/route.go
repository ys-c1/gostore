// Package route 做一致性哈希路由与迁移判定。
package route

// Hash 返回键的简单哈希。
func Hash(key string) uint32 {
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return h
}

// Owner 返回键归属的节点下标。
func Owner(key string, nodes int) int {
	if nodes <= 0 {
		return -1
	}
	return int(Hash(key) % uint32(nodes))
}

// Moved 判断键在节点数变化后是否迁移。
func Moved(key string, before, after int) bool {
	if before <= 0 || after <= 0 {
		return false
	}
	return Owner(key, before) != Owner(key, after)
}

