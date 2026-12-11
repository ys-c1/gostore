package compactlog

import (
	"fmt"
	"reflect"
	"testing"
)

func TestCompact(t *testing.T) {
	es := []Entry{{1, "a", false}, {2, "b", false}, {3, "a", false}}
	if n := Compact(es); n != 2 {
		t.Fatalf("保留应为 2：%d", n)
	}
	if got := Retained(es); !reflect.DeepEqual(got, []Entry{{2, "b", false}, {3, "a", false}}) {
		t.Fatalf("保留条目错误：%+v", got)
	}
	// 保留条目为索引 2、3，最小保留索引减一 = 1；索引 1 已被覆盖，可安全截断。
	if SafeIndex(es) != 1 {
		t.Fatalf("安全截断点应为 1：%d", SafeIndex(es))
	}
	if SafeIndex(nil) != 0 {
		t.Fatal("空日志应返回 0")
	}
}

// 300 个键各有多条历史：压缩后必须每个键恰好保留一条，不能全局只留一条。
func TestCompactManyKeys(t *testing.T) {
	const keys = 300
	es := make([]Entry, 0, keys*5)
	idx := 1
	for round := 0; round < 5; round++ {
		for k := 0; k < keys; k++ {
			es = append(es, Entry{Index: idx, Key: fmt.Sprintf("k%03d", k)})
			idx++
		}
	}
	if n := Compact(es); n != keys {
		t.Fatalf("300 个键应保留 300 条，实际 %d", n)
	}
	got := Retained(es)
	if len(got) != keys {
		t.Fatalf("保留条目数应为 %d：%d", keys, len(got))
	}
	seen := map[string]bool{}
	latest := map[string]int{}
	for _, e := range es {
		seen[e.Key] = false
		if e.Index > latest[e.Key] {
			latest[e.Key] = e.Index
		}
	}
	for _, e := range got {
		if seen[e.Key] {
			t.Fatalf("键 %s 保留了多条", e.Key)
		}
		seen[e.Key] = true
		if e.Index != latest[e.Key] {
			t.Fatalf("键 %s 保留索引 %d，应为最新 %d", e.Key, e.Index, latest[e.Key])
		}
	}
	for k, ok := range seen {
		if !ok {
			t.Fatalf("键 %s 在压缩结果中丢失", k)
		}
	}
}

// 单键日志边界：只有一个键、多条历史时保留最新一条，不退化也不多留。
func TestCompactSingleKey(t *testing.T) {
	es := []Entry{{1, "k", false}, {2, "k", false}, {3, "k", true}, {4, "k", false}}
	if n := Compact(es); n != 1 {
		t.Fatalf("单键应恰好保留 1 条：%d", n)
	}
	got := Retained(es)
	if len(got) != 1 || got[0].Index != 4 {
		t.Fatalf("单键应保留索引 4：%+v", got)
	}
	if SafeIndex(es) != 3 {
		t.Fatalf("可安全截断到 3：%d", SafeIndex(es))
	}
}

// 同索引重写：后出现的条目生效，且仍然只计一条。
func TestCompactSameIndexTie(t *testing.T) {
	es := []Entry{{5, "k", false}, {5, "k", true}}
	if n := Compact(es); n != 1 {
		t.Fatalf("同索引重写应保留 1 条：%d", n)
	}
	got := Retained(es)
	if len(got) != 1 || !got[0].Del {
		t.Fatalf("同索引应以后到的删除墓碑为准：%+v", got)
	}
}
