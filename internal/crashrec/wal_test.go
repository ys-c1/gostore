package crashrec

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

// seedWAL 按“前 committed 条已提交 + 后 uncommitted 条未提交”的顺序造一份日志，
// 键和值带索引，便于恢复后逐条对账。
func seedWAL(t *testing.T, dir string, committed, uncommitted, valuePad int) {
	t.Helper()
	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatalf("OpenWAL: %v", err)
	}
	total := committed + uncommitted
	for i := 1; i <= total; i++ {
		rec := Record{
			Entry: Entry{Index: i, Committed: i <= committed},
			Key:   fmt.Sprintf("key-%06d", i),
			Value: deterministicValue(i, valuePad),
		}
		if err := w.Append(rec); err != nil {
			t.Fatalf("Append index=%d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func deterministicValue(index, pad int) []byte {
	v := []byte(fmt.Sprintf("value-%06d", index))
	if pad > len(v) {
		out := make([]byte, pad)
		copy(out, v)
		for i := len(v); i < pad; i++ {
			out[i] = byte('a' + index%26)
		}
		return out
	}
	return v
}

func expectedKey(index int) string { return fmt.Sprintf("key-%06d", index) }

func TestFrameRoundTripWithBinaryPayload(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	binaryValue := []byte{0x00, 0x01, 0xff, 0xfe, '\n', 0x80}
	want := Record{
		Entry: Entry{Index: 42, Committed: true},
		Key:   "k\x00with-nul",
		Value: binaryValue,
	}
	if err := w.Append(want); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("应读回 1 帧，got %d", len(got))
	}
	if got[0].Entry != want.Entry {
		t.Fatalf("Entry 不一致：%+v want %+v", got[0].Entry, want.Entry)
	}
	if got[0].Key != want.Key || !bytes.Equal(got[0].Value, want.Value) {
		t.Fatalf("负载不一致：key=%q value=%v", got[0].Key, got[0].Value)
	}
}

func TestRecoverTruncatesToLastCommittedAndReopenSafe(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, 3, 2, 0) // 提交 1..3，未提交 4..5

	rep, err := RecoverDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep.LastCommitted != 3 || rep.KeptFrames != 3 || rep.DroppedFrames != 2 {
		t.Fatalf("恢复报告不符：%+v", rep)
	}
	if rep.TornTail {
		t.Fatal("完整日志不应有撕裂尾")
	}
	st, err := os.Stat(filepath.Join(dir, walFileName))
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != rep.CutBytes {
		t.Fatalf("文件大小 %d 与截断点 %d 不一致", st.Size(), rep.CutBytes)
	}

	// 模拟重启：全新句柄扫描，只能看到 1..3 且全部已提交、数据可对账。
	rs, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 3 {
		t.Fatalf("重启后应为 3 条，got %d", len(rs))
	}
	values := map[string][]byte{}
	for _, r := range rs {
		if !r.Entry.Committed || r.Entry.Index > 3 {
			t.Fatalf("重启后残留越界/未提交条目：%+v", r.Entry)
		}
		values[r.Key] = r.Value
	}
	for i := 1; i <= 3; i++ {
		if !bytes.Equal(values[expectedKey(i)], deterministicValue(i, 0)) {
			t.Fatalf("已提交索引 %d 的值读不回来", i)
		}
	}
	for i := 4; i <= 5; i++ {
		if _, ok := values[expectedKey(i)]; ok {
			t.Fatalf("未提交索引 %d 在重启后被读到", i)
		}
	}

	// 再次恢复幂等：索引不变，没有可再丢的帧。
	rep2, err := RecoverDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep2.LastCommitted != 3 || rep2.DroppedFrames != 0 || rep2.KeptFrames != 3 {
		t.Fatalf("二次恢复应幂等：%+v", rep2)
	}
}

func TestRecoverAllUncommittedTruncatesToEmpty(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, 0, 1200, 32)

	rep, err := RecoverDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep.LastCommitted != -1 {
		t.Fatalf("全部未提交时 LastCommitted 应为 -1，got %d", rep.LastCommitted)
	}
	if rep.DroppedFrames != 1200 || rep.KeptFrames != 0 || rep.CutBytes != 0 {
		t.Fatalf("应丢弃全部 1200 帧并截到 0：%+v", rep)
	}
	st, _ := os.Stat(filepath.Join(dir, walFileName))
	if st.Size() != 0 {
		t.Fatalf("截断后文件应为空，size=%d", st.Size())
	}
	rs, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 0 {
		t.Fatalf("空日志应读不到记录，got %d", len(rs))
	}
}

func TestRecoverEmptyAndMissingDir(t *testing.T) {
	// 目录存在但没有 WAL 文件。
	emptyDir := t.TempDir()
	rep, err := RecoverDir(emptyDir)
	if err != nil {
		t.Fatalf("缺失 WAL 不应报错：%v", err)
	}
	if rep.LastCommitted != -1 || rep.DroppedFrames != 0 {
		t.Fatalf("空恢复报告异常：%+v", rep)
	}

	// 有 WAL 文件但一帧未写。
	dir := t.TempDir()
	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rep, err = RecoverDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep.LastCommitted != -1 || rep.FileBytesBefore != 0 {
		t.Fatalf("空 WAL 恢复异常：%+v", rep)
	}
}

func TestRecoverTornTailAfterUncommitted(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, 500, 1200, 16)

	// 模拟崩溃在追加最后一帧的中途：写一个声称 400 字节、实际只有 12 字节体的坏帧头。
	path := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	hdr := make([]byte, headerLen)
	hdr[0], hdr[1], hdr[2], hdr[3] = walMagic0, walMagic1, walMagic2, walMagic3
	putU32(hdr[4:], 400+frameFixedLen) // 帧体长度声明很大
	if _, err := f.Write(hdr); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(make([]byte, 12)); err != nil { // 只写了 12 字节体
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	rep, err := RecoverDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if rep.LastCommitted != 500 {
		t.Fatalf("撕裂场景应保留到 500，got %d", rep.LastCommitted)
	}
	if !rep.TornTail {
		t.Fatal("应识别出撕裂尾")
	}
	if rep.DroppedFrames != 1200 {
		t.Fatalf("1200 条完整未提交帧应全部丢弃，got %d", rep.DroppedFrames)
	}
	rs, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != 500 {
		t.Fatalf("撕裂恢复后应只剩 500 条已提交，got %d", len(rs))
	}
}

func TestConcurrentAppendFramesStayIntact(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	const goroutines, perG = 16, 100
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := 0; j < perG; j++ {
				idx := g*perG + j + 1
				if err := w.Append(Record{
					Entry: Entry{Index: idx, Committed: true},
					Key:   expectedKey(idx),
					Value: deterministicValue(idx, 8),
				}); err != nil {
					t.Errorf("append %d: %v", idx, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rs, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(rs) != goroutines*perG {
		t.Fatalf("并发追加后帧数=%d want %d", len(rs), goroutines*perG)
	}
	seen := map[int]bool{}
	for _, r := range rs {
		if seen[r.Entry.Index] {
			t.Fatalf("索引 %d 重复（帧交错或丢失）", r.Entry.Index)
		}
		seen[r.Entry.Index] = true
		if !bytes.Equal(r.Value, deterministicValue(r.Entry.Index, 8)) {
			t.Fatalf("索引 %d 负载损坏", r.Entry.Index)
		}
	}
}

func TestCoordinatorConcurrentRecoverSameReport(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, 1000, 1200, 64)
	c := NewCoordinator(dir)

	const n = 32
	var wg sync.WaitGroup
	reps := make([]*Report, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			reps[i], errs[i] = c.Recover()
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d recover: %v", i, err)
		}
		if reps[i] != reps[0] {
			t.Fatalf("goroutine %d 拿到不同的 Report", i)
		}
		if reps[i].LastCommitted != 1000 || reps[i].DroppedFrames != 1200 {
			t.Fatalf("goroutine %d 观测异常：%+v", i, reps[i])
		}
	}
}

func TestConcurrentRecoverDirIndexConsistent(t *testing.T) {
	dir := t.TempDir()
	seedWAL(t, dir, 1000, 1200, 64)

	const n = 16
	var wg sync.WaitGroup
	indices := make([]int, n)
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r, err := RecoverDir(dir)
			if err != nil {
				errs[i] = err
				return
			}
			indices[i] = r.LastCommitted
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("并发恢复 %d: %v", i, err)
		}
		if indices[i] != 1000 {
			t.Fatalf("并发恢复 %d 观测索引=%d，want 1000", i, indices[i])
		}
	}
}

func TestWALRecoverOnOpenHandleThenAppend(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if err := w.Append(Record{Entry: Entry{Index: i, Committed: true}, Key: expectedKey(i)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 4; i <= 6; i++ {
		if err := w.Append(Record{Entry: Entry{Index: i}, Key: expectedKey(i)}); err != nil {
			t.Fatal(err)
		}
	}
	// 不 Close 直接恢复：验证实例锁路径与“句柄仍开着时截断”。
	rep, err := w.Recover()
	if err != nil {
		t.Fatal(err)
	}
	if rep.LastCommitted != 3 || rep.DroppedFrames != 3 {
		t.Fatalf("开句柄恢复报告异常：%+v", rep)
	}
	// 截断后经同一 O_APPEND 句柄继续追加新的已提交条目，必须落在截断点之后。
	if err := w.Append(Record{Entry: Entry{Index: 7, Committed: true}, Key: expectedKey(7)}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rs, err := ReadAll(dir)
	if err != nil {
		t.Fatal(err)
	}
	got := map[int]bool{}
	for _, r := range rs {
		got[r.Entry.Index] = true
	}
	if len(rs) != 4 || !got[1] || !got[2] || !got[3] || !got[7] {
		t.Fatalf("恢复后追加结果异常，indices=%v（want 1,2,3,7）", got)
	}
}

func putU32(b []byte, v uint32) {
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
}
