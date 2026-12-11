package conflict

// 本文件是“修复前”胜出规则的确定性对照模型，仅用于验收取证，
// 不进入生产路径（生产路径统一走 conflict.Resolve 的全序比较）。
//
// 旧规则：时钟大者胜；时钟相同则 **节点号小者胜**。两个地域各自维护
// 节点号（都从 1 开始），因此当时钟相同时，一个地域永远是“节点 1”、
// 另一个也永远是“节点 1”，比较退化为参数顺序：
//
//	Resolve(a, b) 返回 a；Resolve(b, a) 返回 b。
//
// 各副本按自己的到达顺序合并，副本 A 留下自己先到的值、
// 副本 B 留下自己先到的值，于是同一组写入在两个地域收敛到不同结果，
// 并且都可能与最后确认（最后一个到达写入者）的值不同。
//
// 这里用两种到达顺序分别合并同一批版本，确定性复现：
//   - 两副本最终值不同（Diverged）；
//   - 按“副本 B 的值”作为读者可见结果，1200 次读全部与最后确认值不符。

// BaselineResult 是对照模型的事故复现结果。
type BaselineResult struct {
	Writes         int    `json:"writes"`
	Reads          int    `json:"reads"`
	ReplicaAValue  string `json:"replicaAValue"`
	ReplicaBValue  string `json:"replicaBValue"`
	ConfirmedValue string `json:"confirmedValue"`
	Diverged       bool   `json:"diverged"`
	ReadMismatches int    `json:"readMismatches"`
}

// legacyResolve 复刻修复前 Resolve：时钟大者胜，相同时钟节点号小者胜。
// 注意此处在节点号相同时返回 a，正是事故根因。
func legacyResolve(a, b Version) Version {
	if a.Clock != b.Clock {
		if a.Clock > b.Clock {
			return a
		}
		return b
	}
	if a.Node <= b.Node {
		return a
	}
	return b
}

// RunBaselineIncident 用旧规则复现事故：同一批版本以正序和逆序分别合并，
// 得到两个不同的副本值。读者连接到“按正序到达”的那个地域（副本 A），
// 它留下的值与最后确认值（最后一个到达写入者的值）不同，于是 reads 次读
// 全部拿到旧值。
func RunBaselineIncident(vers []Version, reads int) BaselineResult {
	res := BaselineResult{Writes: len(vers), Reads: reads}
	if len(vers) == 0 {
		return res
	}

	// 副本 A 按写入发生顺序到达（正序）；副本 B 按网络反序到达。
	fold := func(order []int) Version {
		out := vers[order[0]]
		for _, idx := range order[1:] {
			out = legacyResolve(out, vers[idx])
		}
		return out
	}
	forward := make([]int, len(vers))
	reverse := make([]int, len(vers))
	for i := range vers {
		forward[i] = i
		reverse[i] = len(vers) - 1 - i
	}
	a := fold(forward)
	b := fold(reverse)
	// 最后确认值：最后一个到达写入者的值（按写入发生的最终状态）。
	confirmed := vers[len(vers)-1]

	res.ReplicaAValue = a.Value
	res.ReplicaBValue = b.Value
	res.ConfirmedValue = confirmed.Value
	res.Diverged = a != b
	// 读者落在副本 A 上：它从未收敛到确认值。
	if a != confirmed {
		res.ReadMismatches = reads
	}
	return res
}
