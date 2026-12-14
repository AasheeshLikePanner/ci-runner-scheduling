package placement

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"
)

func TestAdmissionCheckpointRecovery(t *testing.T) {
	a, err := NewAdmission([]Shape{{Need: Resources{2, 2}}}, []Host{{ID: 0, Total: Resources{2, 2}, Online: true, Version: 1}}, 1, 4, false)
	if err != nil {
		t.Fatal(err)
	}
	submit := func(id uint64, now, deadline int64) Decision {
		t.Helper()
		d, _, err := a.Submit(Job{id, 0}, now, deadline)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	old := submit(1, 0, 0)
	if _, err = a.Release(old.Reservation, 0); err != nil {
		t.Fatal(err)
	}
	if err = a.RetireThrough(1); err != nil {
		t.Fatal(err)
	}
	live := submit(2, 1, 1)
	over := submit(3, 1, 1)
	w1 := submit(5, 2, 10)
	w2 := submit(4, 2, 20)
	if live.State != Primary || over.State != Overflow || w1.State != Waiting || w2.State != Waiting {
		t.Fatal("bad fixture")
	}
	p := filepath.Join(t.TempDir(), "snapshot")
	if err = a.Checkpoint(p); err != nil {
		t.Fatal(err)
	}
	b, err := RestoreAdmission(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []Decision{live, over, w1, w2} {
		if got, ok := b.Lookup(d.Job.ID); !ok || got != d {
			t.Fatalf("decision changed: %+v", got)
		}
	}
	if _, _, err = b.Submit(Job{1, 0}, 2, 2); !errors.Is(err, ErrRetired) {
		t.Fatal(err)
	}
	if n, ok := b.NextDeadline(); !ok || n != 10 {
		t.Fatal(n, ok)
	}
	// Compare both state machines, including queue insertion order (IDs 5 then 4).
	x, err := a.Release(live.Reservation, 3)
	if err != nil {
		t.Fatal(err)
	}
	y, err := b.Release(live.Reservation, 3)
	if err != nil || !reflect.DeepEqual(x, y) || len(y) != 1 || y[0].Job.ID != 5 {
		t.Fatal(x, y, err)
	}
	x, err = a.Advance(20)
	if err != nil {
		t.Fatal(err)
	}
	y, err = b.Advance(20)
	if err != nil || !reflect.DeepEqual(x, y) || len(y) != 1 || y[0].Job.ID != 4 {
		t.Fatal(x, y, err)
	}
	if err = b.Check(); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Release(live.Reservation, 20); err != nil {
		t.Fatal(err)
	}
	// A valid checksum does not make an inconsistent snapshot acceptable.
	var image admissionImage
	if err = readSnapshot(p, &image); err != nil {
		t.Fatal(err)
	}
	image.WaitingOrder = append(image.WaitingOrder, image.WaitingOrder[0])
	if err = writeSnapshot(p, image); err != nil {
		t.Fatal(err)
	}
	if _, err = RestoreAdmission(p); err == nil {
		t.Fatal("accepted duplicate waiting record")
	}
}

func TestAdmissionCheckpointRejectsMismatchedShape(t *testing.T) {
	a, e := NewAdmission([]Shape{{Need: Resources{1, 1}}, {Need: Resources{2, 2}}}, []Host{{ID: 0, Total: Resources{2, 2}, Online: true, Version: 1}}, 1, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	if _, _, e = a.Submit(Job{1, 0}, 0, 0); e != nil {
		t.Fatal(e)
	}
	p := filepath.Join(t.TempDir(), "snapshot")
	if e = a.Checkpoint(p); e != nil {
		t.Fatal(e)
	}
	var image admissionImage
	if e = readSnapshot(p, &image); e != nil {
		t.Fatal(e)
	}
	image.Records[0].Decision.Job.Shape = 1
	if e = writeSnapshot(p, image); e != nil {
		t.Fatal(e)
	}
	if _, e = RestoreAdmission(p); e == nil {
		t.Fatal("accepted mismatched decision and allocation shape")
	}
}
