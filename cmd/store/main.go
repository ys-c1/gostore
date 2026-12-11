package main

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	"gostore/internal/pipe"
	"gostore/internal/quorum"
)

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "pipe" {
		runPipeDemo()
		return
	}
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gostore demo | pipe")
		os.Exit(2)
	}
	fmt.Println("quorum5", quorum.Quorum(5))
	fmt.Println("valid", quorum.Valid(quorum.Config{Nodes: 5, W: 3, R: 3}))
}

// pipeDemoDownstream 是演示用下游：单批超过 timeoutBudget 即超时，
// 并记录观测到的批大小。
type pipeDemoDownstream struct {
	mu            sync.Mutex
	sizes         []int
	items         int64
	timeouts      int64
	maxSize       int
	timeoutBudget int
}

func (d *pipeDemoDownstream) Process(_ context.Context, batch []pipe.Item) error {
	n := len(batch)
	d.items += int64(n)
	d.mu.Lock()
	d.sizes = append(d.sizes, n)
	if n > d.maxSize {
		d.maxSize = n
	}
	d.mu.Unlock()
	if d.timeoutBudget > 0 && n > d.timeoutBudget {
		d.timeouts++
		return pipe.ErrDownstreamTimeout
	}
	return nil
}

// runPipeDemo 用题面事故口径做最小现场演示：8000 积压在旧形态一次全取必然超时，
// 经有上限管道后批批封顶、下游零超时。量化全门禁见 cmd/pipeverify 与 scripts/verify.sh。
func runPipeDemo() {
	const backlog, maxBatch, downstreamBudget, producers = 8000, 256, 1024, 8

	// 旧形态：无上限，8000 条作为单批一次全取。
	legacy := &pipeDemoDownstream{timeoutBudget: downstreamBudget}
	big := make([]pipe.Item, backlog)
	for i := range big {
		big[i] = pipe.Item{ID: uint64(i)}
	}
	_ = legacy.Process(context.Background(), big)
	fmt.Printf("[旧形态] 积压 %d 条一次全取：观测批大小=%v，下游超时=%d\n",
		backlog, legacy.sizes, legacy.timeouts)

	// 修复后：有界并发管道。
	down := &pipeDemoDownstream{timeoutBudget: downstreamBudget}
	p, err := pipe.NewPipeline[pipe.Item](pipe.Config{
		MaxBatch: maxBatch, QueueCap: 4096, Linger: 2 * time.Millisecond,
	}, down)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	var wg sync.WaitGroup
	per := backlog / producers
	for g := 0; g < producers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				id := uint64(g*per + i)
				if err := p.Submit(context.Background(), pipe.Item{ID: id}); err != nil {
					fmt.Fprintln(os.Stderr, err)
					os.Exit(1)
				}
			}
		}(g)
	}
	wg.Wait()
	if err := p.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	st := p.Stats()
	fmt.Printf("[新管道] %d 条经 %d 批下发，最大批=%d（上限 %d），下游超时=%d，管道超时计数=%d\n",
		down.items, len(down.sizes), down.maxSize, maxBatch, down.timeouts, st.Timeouts)
	if down.timeouts != 0 || st.Timeouts != 0 || down.maxSize > maxBatch {
		fmt.Println("pipe demo 未通过：存在超时或超上限批")
		os.Exit(1)
	}
	fmt.Println("pipe demo 通过：批大小受上限约束，下游超时为 0")
}
