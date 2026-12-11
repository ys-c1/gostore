package main

import (
	"fmt"
	"os"
	"path/filepath"

	"gostore/internal/duracluster"
	"gostore/internal/quorum"
)

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "commit" {
		runCommitDemo()
		return
	}
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore demo | commit")
		os.Exit(2)
	}
	fmt.Println("quorum5", quorum.Quorum(5))
	fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
}

// runCommitDemo 用题面事故口径做最小现场演示：
// 1200 条记录在仅两副本落盘时不提交；第三副本补齐到 3/5 多数派后逐条提交；
// 原两副本毁盘后从第三副本 WAL 完整恢复。量化全门禁见 cmd/commitcheck 与
// scripts/verify.sh。
func runCommitDemo() {
	const n = 1200
	root, err := os.MkdirTemp("", "gostore-commit-demo-*")
	if err != nil {
		fmt.Fprintln(os.Stderr, "创建临时目录失败:", err)
		os.Exit(2)
	}
	defer os.RemoveAll(root)

	c, err := duracluster.New(duracluster.Config{Nodes: 5, Term: 1, DataDir: filepath.Join(root, "cluster")})
	if err != nil {
		fmt.Fprintln(os.Stderr, "建集群失败:", err)
		os.Exit(2)
	}
	defer c.Close()

	records := make([]duracluster.Record, 0, n)
	for i := 1; i <= n; i++ {
		rec, err := c.Propose([]byte(fmt.Sprintf("v-%06d", i)))
		if err != nil {
			fmt.Fprintln(os.Stderr, "提议失败:", err)
			os.Exit(1)
		}
		records = append(records, rec)
		if err := c.PersistOn(1, rec); err != nil {
			fmt.Fprintln(os.Stderr, "r1 落盘失败:", err)
			os.Exit(1)
		}
	}
	if c.CommitIndex() != 0 {
		fmt.Printf("演示失败：仅 2/5 落盘却提交了 commit=%d\n", c.CommitIndex())
		os.Exit(1)
	}
	fmt.Println("[1/4] 仅 r0+r1 两副本 fsync：commitIndex=0（旧规则此处会误提交 1200）")

	for _, rec := range records {
		if err := c.PersistOn(2, rec); err != nil {
			fmt.Fprintln(os.Stderr, "r2 落盘失败:", err)
			os.Exit(1)
		}
	}
	if c.CommitIndex() != n {
		fmt.Printf("演示失败：多数派补齐后 commit=%d， want %d\n", c.CommitIndex(), n)
		os.Exit(1)
	}
	fmt.Printf("[2/4] r2 补齐，恰好 3/5 多数派：commitIndex=%d（边界不退化）\n", c.CommitIndex())

	if err := c.Crash(0, true); err != nil {
		fmt.Fprintln(os.Stderr, "crash r0:", err)
		os.Exit(1)
	}
	if err := c.Crash(1, true); err != nil {
		fmt.Fprintln(os.Stderr, "crash r1:", err)
		os.Exit(1)
	}
	fmt.Println("[3/4] 原两落盘副本 r0/r1 同时故障并毁盘")

	res := c.RecoverFromSurvivors(records, 2, 3, 4)
	if res.Recovered != n || len(res.Missing) != 0 || len(res.Mismatch) != 0 {
		fmt.Printf("演示失败：恢复=%d/%d missing=%v mismatch=%v\n", res.Recovered, n, res.Missing, res.Mismatch)
		os.Exit(1)
	}
	fmt.Printf("[4/4] 从存活 r2 WAL 恢复 %d/%d 条，丢失=0，错配=0\n", res.Recovered, n)
	fmt.Println("commit demo 通过：多数派落盘才提交，双副本故障零丢失")
}
