package placement

import "testing"

func TestAvailabilityOnlyChangesOnBoundary(t *testing.T) {
	e, err := New([]Shape{{Resources{2, 4}, 0}}, []Host{{0, Resources{4, 8}, 0, true, 1}, {1, Resources{2, 4}, 0, true, 1}})
	if err != nil {
		t.Fatal(err)
	}
	first := e.Availability(nil)[0]
	rs := make([]Reservation, 3)
	for i := range rs {
		rs[i], err = e.Reserve(Job{uint64(i + 1), 0}, 2, false)
		if err != nil {
			t.Fatal(err)
		}
		v := e.Availability(nil)[0]
		if i < 2 && v != first {
			t.Fatal("nonboundary revision changed")
		}
	}
	empty := e.Availability(nil)[0]
	if empty.Available || empty.Revision != first.Revision+1 {
		t.Fatal(empty)
	}
	if _, err = e.Release(rs[0]); err != nil {
		t.Fatal(err)
	}
	full := e.Availability(nil)[0]
	if !full.Available || full.Revision != empty.Revision+1 {
		t.Fatal(full)
	}
	if _, err = e.Release(rs[0]); err != nil {
		t.Fatal(err)
	}
	if e.Availability(nil)[0] != full {
		t.Fatal("duplicate release emitted transition")
	}
}
