package main

import (
	"fmt"
	"os"

	"gostore/internal/quorum"
)

func main() {
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "witness" {
		if err := runWitnessDemo(args[1:]); err != nil {
			fmt.Fprintf(os.Stderr, "witness 演示失败：%v\n", err)
			os.Exit(1)
		}
		return
	}

	// 兼容骨架原有入口：无参数给出用法；其余参数打印法定人数冒烟结果。
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: gostore demo | gostore witness [--writes N] [--data-dir DIR]")
		os.Exit(2)
	}
	fmt.Println("quorum5", quorum.Quorum(5))
	fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
}
