// Package tomb 做墓碑与删除传播。
package tomb

// Record 是一条记录。
type Record struct {
	Key      string
	Deleted  bool
	Version  int
}

// Merge 合并两条记录：版本大者胜，同版本删除优先。
func Merge(a, b Record) Record {
	if a.Version != b.Version {
		if a.Version > b.Version {
			return a
		}
		return b
	}
	if a.Deleted {
		return a
	}
	if b.Deleted {
		return b
	}
	return a
}

// Purgeable 判断墓碑是否可清理：已过保留期。
func Purgeable(r Record, now, retain int) bool {
	if !r.Deleted || retain <= 0 {
		return false
	}
	return now-r.Version >= retain
}
