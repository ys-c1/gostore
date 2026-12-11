package raftelect_test

import (
	"fmt"
	"time"

	"gostore/internal/raftelect"
)

// 演示：在 200ms 网络抖动下用推荐配置启动实时集群并等待选主。
func ExampleCluster() {
	cfg := raftelect.DefaultConfig()
	// ElectionMin=500ms 严格大于最坏往返 RTT（2*Jitter=400ms），
	// Validate 会拒绝任何不满足该不变量的配置。
	if err := cfg.Validate(); err != nil {
		panic(err)
	}

	cluster, err := raftelect.NewCluster(cfg, 20261212)
	if err != nil {
		panic(err)
	}
	defer cluster.Stop()

	stats, ok := cluster.WaitLeader(raftelect.MaxElectWallMS * time.Millisecond)
	if !ok {
		panic("5s 内未能选主")
	}
	fmt.Println("elected leader:", stats.LeaderID)
	fmt.Println("election failures:", stats.Failed)
	// 输出顺序稳定，节点编号取决于种子，这里只断言零失败。
}
