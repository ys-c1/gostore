package topology

import "testing"

func TestTopology(t *testing.T) {
	ok := []Node{{ID: 1, Zone: "a", Rack: "r1"}, {ID: 2, Zone: "b", Rack: "r1"}}
	if !Spread(ok) {
		t.Fatal("不同地域应判分散")
	}
	bad := []Node{{ID: 1, Zone: "a", Rack: "r1"}, {ID: 2, Zone: "a", Rack: "r1"}}
	if Spread(bad) {
		t.Fatal("同机架不应判分散")
	}
	if Zones(bad) != 1 || Zones(ok) != 2 {
		t.Fatal("地域计数不对")
	}
}
