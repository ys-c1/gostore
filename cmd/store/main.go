package main

import (
	"fmt"
	"os"

	"gostore/internal/crossdc"
	"gostore/internal/quorum"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore demo | gostore lagcheck")
		os.Exit(2)
	}

	switch os.Args[1] {
	case "demo":
		fmt.Println("quorum5", quorum.Quorum(5))
		fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
	case "lagcheck":
		// 经仓库主入口跑缩小版验收编排（内存 RSS 口径由独立驱动
		// cmd/lagcheck 在干净进程中度量）。
		rep := crossdc.RunAcceptance(crossdc.FastAcceptanceConfig())
		for _, c := range rep.Checks {
			mark := "PASS"
			if !c.OK {
				mark = "FAIL"
			}
			fmt.Printf("[%s] %s\n        %s\n", mark, c.Name, c.Detail)
		}
		if !rep.Pass {
			fmt.Fprintln(os.Stderr, "lagcheck 验收未通过")
			os.Exit(1)
		}
		fmt.Println("lagcheck 全部验收项通过")
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q: want demo | lagcheck\n", os.Args[1])
		os.Exit(2)
	}
}
