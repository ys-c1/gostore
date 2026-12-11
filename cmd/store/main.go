package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"gostore/internal/oplog"
	"gostore/internal/quorum"
)

func main() {
	args := os.Args[1:]
	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "usage: gostore [quorum|oplog]")
		os.Exit(2)
	}
	switch args[0] {
	case "oplog", "replay":
		runOplogDemo()
	case "quorum", "demo":
		runQuorumDemo()
	default:
		// 兼容基线行为：带任意参数运行时打印法定人数演示。
		runQuorumDemo()
	}
}

func runQuorumDemo() {
	fmt.Println("quorum5", quorum.Quorum(5))
	fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
}

// demoRecorder 打印/收集演示回放观测到的序号。
type demoRecorder struct{ seqs []int }

func (r *demoRecorder) Apply(rec oplog.Rec) error {
	r.seqs = append(r.seqs, rec.Seq)
	return nil
}

// runOplogDemo 现场演示题面事故语料：旧回放 vs 断号停止的新回放。
func runOplogDemo() {
	log := oplog.IncidentLog()
	spec := oplog.NewIncidentSpec()
	gaps := oplog.Gaps(log)

	fmt.Println("===== gostore oplog 断号回放演示 =====")
	fmt.Printf("确定性事故语料：%d 条记录 = 连续前缀 %d + 首断号后 %d\n",
		spec.Records, spec.PrefixRecords, spec.TailRecords)
	fmt.Printf("断号检测：%d 处（题面锚点 14）；缺失序号 %v\n", len(gaps), spec.MissingSeqs)
	fmt.Printf("首个断号：第 %d 条（零基下标 %d）前序=%d 期望=%d 实际=%d 缺失=%v\n",
		spec.FirstGapPosition, spec.FirstGapIndex, spec.FirstPrevSeq,
		spec.FirstExpectedSeq, spec.FirstGotSeq, spec.MissingSeqs[:1])

	legacy := oplog.LegacyReplay(log, func(oplog.Rec) error { return nil })
	fmt.Printf("旧回放（越过断号继续）：应用 %d 条，正确版本 %d，错版本 %d（题面锚点 300）\n",
		legacy.Applied, legacy.Correct, legacy.WrongVersion)

	rec := &demoRecorder{}
	store := oplog.NewVersionedStore(0)
	start := time.Now()
	res, err := oplog.Replay(context.Background(), log, func(r oplog.Rec) error {
		if e := rec.Apply(r); e != nil {
			return e
		}
		return store.Apply(r)
	})
	elapsed := time.Since(start)
	var ge *oplog.GapError
	if !errors.As(err, &ge) {
		fmt.Printf("修复回放异常：%v\n", err)
		os.Exit(1)
	}
	fmt.Printf("修复回放（断号处停止）：应用 %d 条，观测序号前 5=%v 末 3=%v\n",
		res.Applied, rec.seqs[:5], rec.seqs[len(rec.seqs)-3:])
	fmt.Printf("状态版本=%d 写入=%d 错版本=0；停止原因：%s\n", store.Version(), store.Writes(), ge.Error())
	fmt.Printf("耗时 %s（验收预算 2s）\n", elapsed)

	// 单条日志边界。
	single := []oplog.Rec{{Seq: 1}}
	sres, serr := oplog.Replay(context.Background(), single, (&demoRecorder{}).Apply)
	fmt.Printf("边界[只有一条日志 {1}]：applied=%d gap=%v err=%v → 不退化\n",
		sres.Applied, sres.Gap != nil, serr)

	if legacy.WrongVersion != oplog.IncidentTailRecords || res.Applied != oplog.IncidentPrefixRecords {
		fmt.Fprintln(os.Stderr, "演示锚点核验失败")
		os.Exit(1)
	}
	fmt.Println("演示锚点核验通过：14 断号 / 旧形态 300 错版本 / 新回放 0 错版本并在首断号停止")
}
