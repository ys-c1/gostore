package main

import (
	"fmt"
	"os"

	"gostore/internal/quorum"
)

func main() {
	args := os.Args[1:]
	if len(args) == 0 {
		fmt.Println("usage: gostore <demo|logmatch>")
		fmt.Println("  demo     原 quorum 骨架演示")
		fmt.Println("  logmatch 索引 1200 任期不符 / 300 条已提交记录被覆盖事故的现场回放")
		return
	}
	switch args[0] {
	case "logmatch":
		os.Exit(runLogmatchDemo())
	case "demo", "quorum":
		runQuorumDemo()
	default:
		// 兼容骨架原有用法：带任意参数都输出 quorum 结果。
		runQuorumDemo()
	}
}

func runQuorumDemo() {
	fmt.Println("quorum5", quorum.Quorum(5))
	fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
}
