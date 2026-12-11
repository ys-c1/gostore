package main

import (
	"fmt"
	"os"

	"gostore/internal/quorum"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore <demo|merge>")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "merge":
		runMergeDemo()
	default:
		fmt.Println("quorum5", quorum.Quorum(5))
		fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
	}
}
