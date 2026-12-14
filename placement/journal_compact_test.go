//go:build linux || darwin

package placement

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestJournalCompactRecovery(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	j := journalFixture(t, path)
	for i := 1; i <= 100; i++ {
		d := journalSubmit(t, j, uint64(i), 0, 0)
		if _, e := j.Release(d.Reservation, 0); e != nil {
			t.Fatal(e)
		}
	}
	if e := j.RetireThrough(100); e != nil {
		t.Fatal(e)
	}
	live := journalSubmit(t, j, 101, 0, 0)
	if d := journalSubmit(t, j, 102, 0, 0); d.State != Overflow {
		t.Fatal(d)
	}
	if d := journalSubmit(t, j, 103, 1, 10); d.State != Waiting {
		t.Fatal(d)
	}
	if _, e := j.ApplyHost(Host{ID: 0, Total: Resources{2, 2}, Online: true, Version: 2}, 2); e != nil {
		t.Fatal(e)
	}
	before, e := os.Stat(path)
	if e != nil {
		t.Fatal(e)
	}
	// An opener that acquired the old file descriptor before replacement must
	// not be allowed to write to the detached inode after the old lock is gone.
	old, e := os.OpenFile(path, os.O_RDWR, 0)
	if e != nil {
		t.Fatal(e)
	}
	defer old.Close()
	if e = j.Compact(); e != nil {
		t.Fatal(e)
	}
	after, e := os.Stat(path)
	if e != nil {
		t.Fatal(e)
	}
	if after.Size() >= before.Size()/4 || after.Mode().Perm() != 0600 {
		t.Fatal(before.Size(), after.Size(), after.Mode())
	}
	if e = lockJournal(old); e != nil {
		t.Fatal(e)
	}
	if e = checkJournalPath(old, path); e == nil {
		t.Fatal("accepted detached inode")
	}
	if other, e := OpenJournal(path); e == nil {
		other.Close()
		t.Fatal("second writer acquired compacted inode")
	}
	if e = j.Close(); e != nil {
		t.Fatal(e)
	}
	j, e = OpenJournal(path)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	if _, _, e = j.Submit(Job{100, 0}, 2, 2); !errors.Is(e, ErrRetired) {
		t.Fatal(e)
	}
	if d := journalSubmit(t, j, 101, 2, 2); d != live {
		t.Fatal(d, live)
	}
	if d, ok, e := j.Lookup(102); e != nil || !ok || d.State != Overflow {
		t.Fatal(d, ok, e)
	}
	if d, ok, e := j.NextDeadline(); e != nil || !ok || d != 10 {
		t.Fatal(d, ok, e)
	}
	if _, e = j.ApplyHost(Host{ID: 0, Total: Resources{2, 2}, Online: false, Version: 1}, 2); e != nil {
		t.Fatal(e)
	}
	if ds, e := j.Release(live.Reservation, 3); e != nil || len(ds) != 1 || ds[0].Job.ID != 103 || ds[0].State != Primary || ds[0].Reservation.Token <= live.Reservation.Token {
		t.Fatal(ds, e)
	}
	if e = j.Check(); e != nil {
		t.Fatal(e)
	}
	if e = j.Close(); e != nil {
		t.Fatal(e)
	}
	j, e = OpenJournal(path)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	if d, ok, e := j.Lookup(103); e != nil || !ok || d.State != Primary {
		t.Fatal(d, ok, e)
	}
}

func TestJournalCompactConcurrent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	j := parallelJournal(t, path)
	const n = 512
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < n; i += 16 {
				d, _, e := j.Submit(Job{uint64(i + 1), 0}, 0, 0)
				if e != nil || d.State != Primary {
					t.Errorf("submit %v %v", d, e)
					return
				}
				if _, e = j.Release(d.Reservation, 0); e != nil {
					t.Error(e)
					return
				}
			}
		}(w)
	}
	for i := 0; i < 8; i++ {
		if e := j.Compact(); e != nil {
			t.Fatal(e)
		}
	}
	wg.Wait()
	if e := j.Check(); e != nil {
		t.Fatal(e)
	}
	if e := j.Close(); e != nil {
		t.Fatal(e)
	}
	j, e := OpenJournal(path)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	if e = j.RetireThrough(n); e != nil {
		t.Fatal(e)
	}
	if e = j.Compact(); e != nil {
		t.Fatal(e)
	}
	if e = j.Check(); e != nil {
		t.Fatal(e)
	}
}

func TestJournalRejectsAliasesAndUnsafePermissions(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "journal")
	j := journalFixture(t, path)
	j.Close()
	alias := filepath.Join(dir, "alias")
	if e := os.Symlink(path, alias); e != nil {
		t.Fatal(e)
	}
	if j, e := OpenJournal(alias); e == nil {
		j.Close()
		t.Fatal("accepted symlink")
	}
	os.Remove(alias)
	if e := os.Link(path, alias); e != nil {
		t.Fatal(e)
	}
	if j, e := OpenJournal(path); e == nil {
		j.Close()
		t.Fatal("accepted hard link")
	}
	os.Remove(alias)
	if e := os.Chmod(path, 0644); e != nil {
		t.Fatal(e)
	}
	if j, e := OpenJournal(path); e == nil {
		j.Close()
		t.Fatal("accepted shared file")
	}
}
