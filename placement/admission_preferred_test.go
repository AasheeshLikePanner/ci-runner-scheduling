package placement

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestAdmissionPreferredUsesAuthority(t *testing.T) {
	shapes := []Shape{{Need: Resources{2, 2}}, {Need: Resources{2, 2}, Class: 1}}
	hosts := []Host{{0, Resources{2, 2}, 0, true, 1}, {1, Resources{2, 2}, 0, true, 1}, {2, Resources{2, 2}, 1, true, 1}}
	a, err := NewAdmission(shapes, hosts, 1, 4, true)
	if err != nil {
		t.Fatal(err)
	}
	d, _, err := a.SubmitPreferred(Job{1, 0}, 0, 0, []int{2, 1}, 0)
	if err != nil || d.State != Primary || d.Reservation.HostID != 1 {
		t.Fatal(d, err)
	}
	retry, _, err := a.SubmitPreferred(Job{1, 0}, 0, 10, []int{0}, 2048)
	if err != nil || retry != d {
		t.Fatal(retry, err)
	}
	if _, _, err = a.SubmitPreferred(Job{2, 0}, 100, 100, []int{99}, 0); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	// Invalid hints must not advance the clock or bypass eligibility.
	second, _, err := a.SubmitPreferred(Job{2, 0}, 1, 1, []int{1, 2}, 2048)
	if err != nil || second.State != Primary || second.Reservation.HostID != 0 {
		t.Fatal(second, err)
	}
	waiting, _, err := a.SubmitPreferred(Job{3, 0}, 2, 20, []int{1}, 2048)
	if err != nil || waiting.State != Waiting {
		t.Fatal(waiting, err)
	}
	if _, err = a.ApplyHost(Host{1, Resources{2, 2}, 0, false, 3}, 3); err != nil {
		t.Fatal(err)
	}
	if _, err = a.ApplyHost(Host{1, Resources{2, 2}, 0, true, 2}, 4); err != nil {
		t.Fatal(err)
	}
	if out, err := a.Release(d.Reservation, 5); err != nil || len(out) != 0 {
		t.Fatal(out, err)
	}
	p := filepath.Join(t.TempDir(), "checkpoint")
	if err = a.Checkpoint(p); err != nil {
		t.Fatal(err)
	}
	a, err = RestoreAdmission(p)
	if err != nil {
		t.Fatal(err)
	}
	out, err := a.Release(second.Reservation, 6)
	if err != nil || len(out) != 1 || out[0].Job.ID != 3 || out[0].Reservation.HostID != 0 {
		t.Fatal(out, err)
	}
	if err = a.Check(); err != nil {
		t.Fatal(err)
	}
}
