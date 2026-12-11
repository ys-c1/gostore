package witnesscluster

import (
	"os"
	"path/filepath"
	"testing"
)

// openAppendRaw 以追加方式打开文件用于制造半帧。
func openAppendRaw(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
}

// 题面规模：300 条写，2 个数据副本 + 1 个旁听节点。
func TestIncident300FixedZeroLossAndLegacyReproduces(t *testing.T) {
	pair, err := RunIncidentPair(t.TempDir(), 300)
	if err != nil {
		t.Fatalf("回放事故时间线失败：%v", err)
	}

	leg := pair.Legacy
	if leg.Degraded.Acked != 300 || leg.Degraded.Rejected != 0 {
		t.Fatalf("旧口径降级窗口应误确认 300 条：acked=%d rejected=%d",
			leg.Degraded.Acked, leg.Degraded.Rejected)
	}
	if leg.Recovery == nil || leg.Recovery.Missing != 300 || leg.Lost != 300 {
		t.Fatalf("旧口径必须复现 300 条丢失：recovery=%+v lost=%d", leg.Recovery, leg.Lost)
	}
	if leg.Recovery.SurvivorRecords != 0 {
		t.Fatalf("旧事故后存活数据副本应无记录：%+v", leg.Recovery)
	}
	if leg.Degraded.DataWatermarks[0] != 300 || leg.Degraded.DataWatermarks[1] != 0 {
		t.Fatalf("旧口径水位形状应为 [300 0]：%v", leg.Degraded.DataWatermarks)
	}
	if leg.Degraded.ObserverGrants != 300 {
		t.Fatalf("旁听节点应投出 300 张赞成票：%d", leg.Degraded.ObserverGrants)
	}

	fix := pair.Fixed
	if fix.Degraded.Acked != 0 || fix.Degraded.Rejected != 300 {
		t.Fatalf("修复口径在 d1 不可用时必须拒绝全部 300 条确认：acked=%d rejected=%d",
			fix.Degraded.Acked, fix.Degraded.Rejected)
	}
	if fix.Repair == nil || fix.Repair.Acked != 300 {
		t.Fatalf("d1 恢复后应逐条补齐并提交 300 条：repair=%+v", fix.Repair)
	}
	if fix.FinalCommitted != 300 || fix.Lost != 0 {
		t.Fatalf("修复口径最终提交应=300、丢失=0：committed=%d lost=%d",
			fix.FinalCommitted, fix.Lost)
	}
	rc := fix.Recovery
	if rc == nil || rc.Missing != 0 || rc.Mismatch != 0 || !rc.PayloadsConsistent {
		t.Fatalf("毁掉 d0 磁盘后必须从 d1 完整恢复 300 条：%+v", rc)
	}
	if rc.SurvivorRecords != 300 || rc.RecoveredFrom[2] != 300 {
		t.Fatalf("应从存活的 d1（ID=2）恢复 300 帧：%+v", rc)
	}
	if rc.FramesByReplica[1] != 300 || rc.FramesByReplica[2] != 300 {
		t.Fatalf("故障前两个数据副本应各有 300 帧：%+v", rc.FramesByReplica)
	}
	// 这里只做“计票确实在极小时间窗内完成”的健全性断言（2ms，约为
	// 实际成本的十万倍余量）；题面 0.05ms 的严格 SLA 由
	// cmd/witnesscheck 的 p99/批均统计门禁在独立精简驱动中测量，
	// 避免共享高负载机器上的调度尾噪让单测偶发失败。
	if fix.Degraded.DecisionMaxNS > 2_000_000 || fix.Repair.DecisionMaxNS > 2_000_000 {
		t.Fatalf("生产计票出现异常耗时：degraded=%dns repair=%dns",
			fix.Degraded.DecisionMaxNS, fix.Repair.DecisionMaxNS)
	}
}

// 小规模快速核对：8 条写同样的对照结论。
func TestIncidentSmallShape(t *testing.T) {
	pair, err := RunIncidentPair(t.TempDir(), 8)
	if err != nil {
		t.Fatal(err)
	}
	if pair.Legacy.Lost != 8 || pair.Legacy.Recovery.Missing != 8 {
		t.Fatalf("旧口径小事故应丢 8：%+v", pair.Legacy.Recovery)
	}
	if pair.Fixed.Lost != 0 || pair.Fixed.Recovery.Missing != 0 ||
		pair.Fixed.FinalCommitted != 8 {
		t.Fatalf("修复口径小事故应零丢失：%+v", pair.Fixed.Recovery)
	}
}

func TestConcurrentWritesIndexesAndWAL(t *testing.T) {
	res, err := RunConcurrentWrites(t.TempDir(), 16, 19)
	if err != nil {
		t.Fatalf("并发写失败：%v", err)
	}
	if res.Total != 304 || res.UniqueIndexes != 304 || res.DuplicateOrGaps != 0 ||
		!res.IndexesContiguous {
		t.Fatalf("并发索引必须恰为 1..304：%+v", res)
	}
	if !res.WALConsistent {
		t.Fatalf("两个数据副本 WAL 必须逐索引一致：frames=%v", res.WALFrames)
	}
	for id, n := range res.WALFrames {
		if n != 304 {
			t.Fatalf("副本 %d WAL 帧数=%d want 304", id, n)
		}
	}
}

func TestWALAppendReplayAndTornTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal.log")
	w, err := OpenWAL(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 5; i++ {
		if err := w.Append(Record{Index: uint64(i), Key: "k", Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	recs, err := ReplayFile(path)
	if err != nil {
		t.Fatalf("完整回放失败：%v", err)
	}
	if len(recs) != 5 || recs[4].Index != 5 || string(recs[4].Value) != "v" {
		t.Fatalf("回放内容错误：%+v", recs)
	}

	// 追加半帧（只写 2 字节帧头），回放应返回 5 条完整记录 + ErrTornTail。
	f, err := openAppendRaw(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0x00, 0x00}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	recs2, err := ReplayFile(path)
	if err != ErrTornTail {
		t.Fatalf("半帧应返回 ErrTornTail，实际 err=%v recs=%d", err, len(recs2))
	}
	if len(recs2) != 5 {
		t.Fatalf("半帧前的 5 条完整记录必须保留，实际 %d", len(recs2))
	}
}
