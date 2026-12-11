package main

import (
	"flag"
	"fmt"
	"os"

	"gostore/internal/quorum"
	"gostore/internal/replicaset"
)

func main() {
	nodes := flag.Int("nodes", 5, "副本总数")
	w := flag.Int("w", 3, "写副本数")
	r := flag.Int("r", 3, "读副本数")
	flag.Parse()

	cfg := quorum.Config{Nodes: *nodes, W: *w, R: *r}

	// 启动预检：读写集合必须必定相交，否则直接拒绝启动。
	// 五副本配 2 加 2（W+R == Nodes）在这里被拒绝。
	if err := quorum.Validate(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "preflight failed: %v (nodes=%d w=%d r=%d)\n",
			err, cfg.Nodes, cfg.W, cfg.R)
		os.Exit(1)
	}
	c, err := replicaset.New(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "preflight failed:", err)
		os.Exit(1)
	}

	fmt.Println("nodes", cfg.Nodes, "w", cfg.W, "r", cfg.R)
	fmt.Println("quorum", quorum.Quorum(cfg.Nodes))
	fmt.Println("min-intersection", quorum.MinIntersection(cfg))

	// 演示：写一个版本后从读集合读回，版本号不小于写入版本。
	c.Write(1)
	fmt.Println("write-version", 1, "read-version", c.Read())
}
