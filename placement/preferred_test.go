package placement

import (
	"errors"
	"testing"
)

func TestPreferredReservation(t *testing.T) {
	shapes := []Shape{{Need: Resources{2, 2}}, {Need: Resources{8, 8}}, {Need: Resources{2, 2}, Class: 1}}
	hosts := []Host{{0, Resources{8, 8}, 0, true, 1}, {1, Resources{8, 8}, 0, true, 1}, {2, Resources{8, 8}, 1, true, 1}, {3, Resources{8, 8}, 0, false, 1}}
	e, err := New(shapes, hosts)
	if err != nil {
		t.Fatal(err)
	}
	r, err := e.ReservePreferred(Job{1, 0}, 1, true, []int{2, 3, 1}, 0)
	if err != nil || r.HostID != 1 {
		t.Fatalf("warm placement %+v %v", r, err)
	}
	retry, err := e.ReservePreferred(Job{1, 0}, 1, true, []int{0}, 0)
	if err != nil || retry != r {
		t.Fatal("retry changed reservation")
	}
	if _, err := e.ReservePreferred(Job{2, 0}, 1, true, []int{99}, 0); !errors.Is(err, ErrInvalid) {
		t.Fatal("invalid hint accepted")
	}
	r2, err := e.ReservePreferred(Job{2, 1}, 1, true, []int{1, 2, 3}, 2048)
	if err != nil || r2.HostID != 0 {
		t.Fatalf("hint bypassed eligibility %+v %v", r2, err)
	}
	if err = e.Check(); err != nil {
		t.Fatal(err)
	}
}
func TestPreferredPreservesLargerShape(t *testing.T) {
	shapes := []Shape{{Need: Resources{2, 2}}, {Need: Resources{8, 8}}}
	hosts := []Host{{0, Resources{8, 8}, 0, true, 1}, {1, Resources{8, 8}, 0, true, 1}}
	e, _ := New(shapes, hosts)
	r, err := e.ReservePreferred(Job{1, 0}, 2, true, []int{0}, 0)
	if err != nil || r.HostID != 0 {
		t.Fatal(r, err)
	}
	r, err = e.ReservePreferred(Job{2, 0}, 2, true, []int{1}, 2048)
	if err != nil || r.HostID != 0 {
		t.Fatalf("warm hint destroyed larger feasible shape: %+v %v", r, err)
	}
	if err = e.Check(); err != nil {
		t.Fatal(err)
	}
}

func TestPreferredHintCannotReopenDrainedHost(t *testing.T) {
	e, err := New([]Shape{{Need: Resources{2, 2}}}, []Host{{0, Resources{8, 8}, 0, true, 1}, {1, Resources{8, 8}, 0, true, 1}})
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := e.ApplyHost(Host{0, Resources{8, 8}, 0, false, 3}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := e.ApplyHost(Host{0, Resources{8, 8}, 0, true, 2}); ok || err != nil {
		t.Fatal(ok, err)
	}
	r, err := e.ReservePreferred(Job{1, 0}, 2, true, []int{0}, 2048)
	if err != nil || r.HostID != 1 {
		t.Fatal(r, err)
	}
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
}
