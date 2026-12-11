package main

import (
	"fmt"
	"os"

	"gostore/internal/quorum"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore [demo|member]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "member":
		runMemberDemo()
		return
	case "demo":
		// 既有骨架演示，保持原输出。
	default:
		fmt.Fprintf(os.Stderr, "未知子命令：%s（可选 demo|member）\n", os.Args[1])
		os.Exit(2)
	}
	fmt.Println("quorum5", quorum.Quorum(5))
	fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
}
