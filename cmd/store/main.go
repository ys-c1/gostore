package main

import (
	"fmt"
	"os"

	"gostore/internal/quorum"
	"gostore/internal/vclock"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore demo | gostore causal-demo")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "causal-demo":
		runCausalDemo()
	default: // 保持既有 demo 行为
		fmt.Println("quorum5", quorum.Quorum(5))
		fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
	}
}

// runCausalDemo 在一个进程内复现题目中的 300 条元数据事故，
// 直观展示修复前后版本向量判定的差异。完整量化闸门见 cmd/vclockcheck。
func runCausalDemo() {
	res := vclock.ReplayIncident(300)
	fmt.Println("===== 元数据版本向量因果判定演示（300 条）=====")
	fmt.Printf("首条事故时钟：节点1写 %v -> 节点2观测后写 %v，判定 %s\n",
		res.FirstNode1Clock, res.FirstNode2Clock, res.FirstVerdict)
	fmt.Printf("修复后：正确判为因果先后 %d 条，误判并发并触发人工合并 %d 条\n",
		res.FixedOrdered, res.FixedConflicts)
	fmt.Printf("修复前朴素戳模型对照：%d 条全部被误判为并发\n", res.NaiveConflicts)
	fmt.Printf("单 key 300 次链式更新冲突数：%d\n", res.SequentialConflicts)
	if res.FixedConflicts != 0 || res.NaiveConflicts != 300 {
		fmt.Println("causal-demo 自检失败")
		os.Exit(1)
	}
	fmt.Println("causal-demo PASS：因果顺序全部正确，误判为 0")
}
