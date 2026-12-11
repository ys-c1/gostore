// Package topology 做拓扑感知放置。
package topology

// Node 是一个节点。
type Node struct {
	ID   int
	Zone string
	Rack string
}

// Spread 判断副本是否分散在不同机架。
func Spread(ns []Node) bool {
	seen := map[string]bool{}
	for _, n := range ns {
		key := n.Zone + "/" + n.Rack
		if seen[key] {
			return false
		}
		seen[key] = true
	}
	return true
}

// Zones 返回副本覆盖的地域数。
func Zones(ns []Node) int {
	seen := map[string]bool{}
	for _, n := range ns {
		seen[n.Zone] = true
	}
	return len(seen)
}
