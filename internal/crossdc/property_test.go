package crossdc

import (
	"fmt"
	"math/rand"
	"testing"
)

// referenceEvaluate 是 Evaluate 判定口径的独立直白实现，
// 与生产代码分开书写，用于随机对拍，防止阈值/陈旧分支被写反。
func referenceEvaluate(s Stat, nowMs, sampleAtMs int64, lagLimit, pendingLimit int, maxStaleMs int64) bool {
	if lagLimit <= 0 || pendingLimit <= 0 {
		return false
	}
	if maxStaleMs > 0 && nowMs-sampleAtMs > maxStaleMs {
		return false
	}
	return s.LagMs <= lagLimit && s.Pending <= pendingLimit
}

// TestEvaluateRandomOracle 用固定种子随机生成上万组统计/阈值/时间，
// 把 Evaluate 的结论与独立参考实现对拍。
func TestEvaluateRandomOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(20261212))
	for i := 0; i < 20000; i++ {
		s := Stat{LagMs: rng.Intn(5001), Pending: rng.Intn(3001)}
		now := int64(rng.Intn(100000))
		sampleAt := now - int64(rng.Intn(5001))
		lagLimit := rng.Intn(2001) // 偶尔为 0（非法）
		pendingLimit := rng.Intn(2001)
		maxStale := int64(rng.Intn(3001))
		v := Evaluate(s, now, sampleAt, lagLimit, pendingLimit, maxStale)
		want := referenceEvaluate(s, now, sampleAt, lagLimit, pendingLimit, maxStale)
		if v.OK() != want {
			t.Fatalf("第 %d 组裁决不一致：stat=%+v now=%d sampleAt=%d limits=%d/%d stale=%d got=%v want=%v reasons=%v",
				i, s, now, sampleAt, lagLimit, pendingLimit, maxStale, v.OK(), want, v.Reasons)
		}
		// 陈旧分支标记必须与参考口径一致。
		wantStale := maxStale > 0 && now-sampleAt > maxStale && lagLimit > 0 && pendingLimit > 0
		if v.Stale != wantStale {
			t.Fatalf("第 %d 组 stale 标记错误：got=%v want=%v", i, v.Stale, wantStale)
		}
	}
}

// TestEngineRandomScenariosInvariants 在随机负载速率、时长与断链
// 窗口下驱动真实 Engine 事件循环，断言零丢失切换的不变量：
// 成功提升时序号连续、双端校验和一致、快照始终自洽。
func TestEngineRandomScenariosInvariants(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for iter := 0; iter < 60; iter++ {
		e := NewEngine(DefaultConfig())
		rate := int64(500 + rng.Intn(2501)) // 500..3000 条/s
		var partStart, partEnd int64 = -1, -1
		if rng.Intn(2) == 0 {
			partStart = int64(80 + rng.Intn(160))
			partEnd = partStart + int64(20+rng.Intn(120))
		}
		totalEnd := int64(120 + rng.Intn(260))
		if partEnd+220 > totalEnd {
			totalEnd = partEnd + 220
		}

		acc := 0
		produced := 0
		for tm := int64(0); tm < totalEnd; tm++ {
			if tm == partStart {
				e.SetPartition(true, tm)
			}
			if tm == partEnd {
				e.SetPartition(false, tm)
			}
			acc += int(rate)
			n := acc / 1000
			acc -= n * 1000
			for i := 0; i < n; i++ {
				seq := e.CommitSeq() + 1
				e.Produce(tm, fmt.Sprintf("rand-k-%d-%d", iter, seq), fmt.Sprintf("rand-v-%d-%d", iter, seq))
				produced++
			}
			r := e.Tick(tm)
			if !r.Coherent() {
				t.Fatalf("iter=%d t=%d 快照不自洽：%+v", iter, tm, r)
			}
		}

		out := e.PromoteZeroLoss(20000)
		if !out.Promoted {
			t.Fatalf("iter=%d 最终切换应成功：%+v", iter, out)
		}
		if out.Missing != 0 || e.AppliedSeq() != uint64(produced) || e.CommitSeq() != uint64(produced) {
			t.Fatalf("iter=%d 丢失/计数错误：missing=%d applied=%d commit=%d produced=%d",
				iter, out.Missing, e.AppliedSeq(), e.CommitSeq(), produced)
		}
		if !out.Contiguous || !out.ChecksumMatch {
			t.Fatalf("iter=%d 连续性/校验和失败：contig=%v match=%v", iter, out.Contiguous, out.ChecksumMatch)
		}
		if got := LogChecksum(e.RemoteLog()); got != LogChecksum(e.LeaderLog()) {
			t.Fatalf("iter=%d 双端日志校验和不一致", iter)
		}
	}
}

// TestEnginePartitionAlwaysRefusesStalePromotion 对随机断链时刻与长度，
// 验证中断未恢复时 PromoteCurrent 一定被闸门拒绝（边界不退化）。
func TestEnginePartitionAlwaysRefusesStalePromotion(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for iter := 0; iter < 30; iter++ {
		e := NewEngine(DefaultConfig())
		loadTicks(e, int64(200+rng.Intn(300)), 1000)
		partAt := e.Now()
		e.SetPartition(true, partAt)
		// 断链后再跑若干 tick，期间持续有积压但不允许发送。
		length := int64(10 + rng.Intn(200))
		for tm := partAt + 1; tm <= partAt+length; tm++ {
			e.Produce(tm, "p-k", "p-v")
			e.Tick(tm)
		}
		cur := e.PromoteCurrent()
		if cur.Promoted || cur.Missing == 0 {
			t.Fatalf("iter=%d 中断中不应允许提升：%+v", iter, cur)
		}
		// 恢复后必须能零丢失切换。
		e.SetPartition(false, partAt+length+1)
		out := e.PromoteZeroLoss(20000)
		if !out.Promoted || out.Missing != 0 {
			t.Fatalf("iter=%d 恢复后应零丢失提升：%+v", iter, out)
		}
	}
}
