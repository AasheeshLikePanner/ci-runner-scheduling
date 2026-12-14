//go:build linux || darwin

package placement

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestJournalPreferredReplayAndCompaction(t *testing.T) {
	p := filepath.Join(t.TempDir(), "journal")
	j, err := CreateJournal(p, []Shape{{Need: Resources{2, 2}}}, []Host{{0, Resources{2, 2}, 0, true, 1}, {1, Resources{2, 2}, 0, true, 1}}, 1, 4, true)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { j.Close() }()
	d, _, err := j.SubmitPreferred(Job{1, 0}, 0, 0, []int{1}, 0)
	if err != nil || d.State != Primary || d.Reservation.HostID != 1 {
		t.Fatal(d, err)
	}
	if _, _, err = j.SubmitPreferred(Job{2, 0}, 100, 100, []int{99}, 0); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	d2, _, err := j.Submit(Job{2, 0}, 1, 1)
	if err != nil || d2.State != Primary || d2.Reservation.HostID != 0 {
		t.Fatal(d2, err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = OpenJournal(p)
	if err != nil {
		t.Fatal(err)
	}
	retry, _, err := j.SubmitPreferred(Job{1, 0}, 2, 20, []int{0}, 2048)
	if err != nil || retry != d {
		t.Fatal(retry, err)
	}
	if err = j.Compact(); err != nil {
		t.Fatal(err)
	}
	if err = j.Close(); err != nil {
		t.Fatal(err)
	}
	j, err = OpenJournal(p)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err := j.Lookup(1)
	if err != nil || !ok || got != d {
		t.Fatal(got, ok, err)
	}
	if _, err = j.Release(d.Reservation, 3); err != nil {
		t.Fatal(err)
	}
	if _, err = j.Release(d2.Reservation, 3); err != nil {
		t.Fatal(err)
	}
	if err = j.Check(); err != nil {
		t.Fatal(err)
	}
}
