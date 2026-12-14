//go:build linux || darwin

package placement

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func journalFixture(t testing.TB, path string) *Journal {
	t.Helper()
	j, e := CreateJournal(path, []Shape{{Need: Resources{2, 2}}}, []Host{{ID: 0, Total: Resources{2, 2}, Online: true, Version: 1}}, 1, 4, false)
	if e != nil {
		t.Fatal(e)
	}
	return j
}
func journalSubmit(t testing.TB, j *Journal, id uint64, now, deadline int64) Decision {
	t.Helper()
	d, _, e := j.Submit(Job{id, 0}, now, deadline)
	if e != nil {
		t.Fatal(e)
	}
	return d
}

// Child is killed without Close after a sequence of fsynced commands. The
// parent recovers from the actual on-disk log, not an in-memory clone.
func TestJournalCrashRecovery(t *testing.T) {
	if p := os.Getenv("ADMISSION_JOURNAL_CRASH_CHILD"); p != "" {
		j := journalFixture(t, p)
		d := journalSubmit(t, j, 1, 0, 0)
		if _, e := j.Release(d.Reservation, 0); e != nil {
			t.Fatal(e)
		}
		if e := j.RetireThrough(1); e != nil {
			t.Fatal(e)
		}
		if journalSubmit(t, j, 2, 1, 1).State != Primary {
			t.Fatal("primary")
		}
		if journalSubmit(t, j, 3, 1, 1).State != Overflow {
			t.Fatal("overflow")
		}
		if journalSubmit(t, j, 4, 2, 10).State != Waiting {
			t.Fatal("waiting")
		}
		if _, e := j.ApplyHost(Host{ID: 0, Total: Resources{2, 2}, Online: true, Version: 2}, 3); e != nil {
			t.Fatal(e)
		}
		if e := j.Compact(); e != nil {
			t.Fatal(e)
		}
		if _, e := j.Advance(3); e != nil {
			t.Fatal(e)
		}
		fmt.Println("JOURNAL_READY")
		for {
			_, _ = os.Stdin.Read(make([]byte, 1))
		}
	}
	p := filepath.Join(t.TempDir(), "journal")
	c := exec.Command(os.Args[0], "-test.run=^TestJournalCrashRecovery$")
	c.Env = append(os.Environ(), "ADMISSION_JOURNAL_CRASH_CHILD="+p)
	stdin, e := c.StdinPipe()
	if e != nil {
		t.Fatal(e)
	}
	defer stdin.Close()
	stdout, e := c.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	c.Stderr = os.Stderr
	if e = c.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() {
		if c.ProcessState == nil {
			c.Process.Kill()
			c.Wait()
		}
	}()
	scan := bufio.NewScanner(stdout)
	ready := false
	for scan.Scan() {
		if scan.Text() == "JOURNAL_READY" {
			ready = true
			break
		}
		t.Log(scan.Text())
	}
	if !ready {
		t.Fatal("child did not reach acknowledged operations")
	}
	if e = c.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	if e = c.Wait(); e == nil {
		t.Fatal("child did not terminate by signal")
	}
	j, e := OpenJournal(p)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	if _, _, e = j.Submit(Job{1, 0}, 3, 3); !errors.Is(e, ErrRetired) {
		t.Fatal(e)
	}
	live := journalSubmit(t, j, 2, 3, 3)
	if live.State != Primary || live.Reservation.Token != 2 {
		t.Fatal(live)
	}
	if d, ok, e := j.Lookup(3); e != nil || !ok || d.State != Overflow {
		t.Fatal(d, ok, e)
	}
	if d, ok, e := j.NextDeadline(); e != nil || !ok || d != 10 {
		t.Fatal(d, ok, e)
	}
	if ds, e := j.Release(live.Reservation, 4); e != nil || len(ds) != 1 || ds[0].Job.ID != 4 || ds[0].State != Primary {
		t.Fatal(ds, e)
	}
	if e = j.Check(); e != nil {
		t.Fatal(e)
	}
}

func TestJournalTornTailAndCorruption(t *testing.T) {
	p := filepath.Join(t.TempDir(), "journal")
	j := journalFixture(t, p)
	if _, e := OpenJournal(p); e == nil {
		t.Fatal("second writer admitted")
	}
	original := journalSubmit(t, j, 1, 0, 0)
	if e := j.Close(); e != nil {
		t.Fatal(e)
	}
	clean, e := os.ReadFile(p)
	if e != nil {
		t.Fatal(e)
	}
	f, e := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.Write([]byte{1, 2, 3}); e != nil {
		t.Fatal(e)
	}
	f.Close()
	j, e = OpenJournal(p)
	if e != nil {
		t.Fatal(e)
	}
	if got := journalSubmit(t, j, 1, 0, 0); got != original {
		t.Fatal(got)
	}
	j.Close()
	// A complete frame whose checksum fails must not be silently discarded.
	clean[len(clean)-1] ^= 1
	if e = os.WriteFile(p, clean, 0600); e != nil {
		t.Fatal(e)
	}
	if j, e = OpenJournal(p); e == nil {
		j.Close()
		t.Fatal("accepted corruption")
	}
}

func TestJournalUncertainWritePoisonsWriter(t *testing.T) {
	j := journalFixture(t, filepath.Join(t.TempDir(), "journal"))
	defer j.Close()
	if e := j.f.Close(); e != nil {
		t.Fatal(e)
	}
	if _, _, e := j.Submit(Job{1, 0}, 0, 0); !errors.Is(e, ErrJournalUnavailable) {
		t.Fatal(e)
	}
	if _, _, e := j.Lookup(1); !errors.Is(e, ErrJournalUnavailable) {
		t.Fatal(e)
	}
	if _, _, e := j.Submit(Job{2, 0}, 0, 0); !errors.Is(e, ErrJournalUnavailable) {
		t.Fatal(e)
	}
}

func BenchmarkJournalAdmission(b *testing.B) {
	j := journalFixture(b, filepath.Join(b.TempDir(), "journal"))
	defer j.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d := journalSubmit(b, j, uint64(i+1), 0, 0)
		if _, e := j.Release(d.Reservation, 0); e != nil {
			b.Fatal(e)
		}
	}
}

func TestJournalIncompletePayloadAndUnacknowledgedFrame(t *testing.T) {
	p := filepath.Join(t.TempDir(), "journal")
	j := journalFixture(t, p)
	first := journalSubmit(t, j, 1, 0, 0)
	// Simulate a command persisted before the state machine or caller saw it.
	if e := appendJournal(j.f, journalCommand{Kind: "submit", Job: Job{2, 0}, Now: 1, Deadline: 10}); e != nil {
		t.Fatal(e)
	}
	if e := j.Close(); e != nil {
		t.Fatal(e)
	}
	f, e := os.OpenFile(p, os.O_RDWR, 0600)
	if e != nil {
		t.Fatal(e)
	}
	off, e := f.Seek(0, 2)
	if e != nil {
		t.Fatal(e)
	}
	if e = appendJournal(f, journalCommand{Kind: "release", Reservation: first.Reservation, Now: 2}); e != nil {
		t.Fatal(e)
	}
	if e = f.Truncate(off + 12); e != nil {
		t.Fatal(e)
	}
	f.Close()
	j, e = OpenJournal(p)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	if d := journalSubmit(t, j, 2, 1, 10); d.State != Waiting {
		t.Fatal(d)
	}
	if ds, e := j.Release(first.Reservation, 2); e != nil || len(ds) != 1 || ds[0].Job.ID != 2 {
		t.Fatal(ds, e)
	}
	if e = j.Check(); e != nil {
		t.Fatal(e)
	}
}

func TestJournalReplaysErrorsWithStateEffects(t *testing.T) {
	p := filepath.Join(t.TempDir(), "journal")
	j := journalFixture(t, p)
	journalSubmit(t, j, 1, 0, 0)
	journalSubmit(t, j, 2, 1, 3)
	// An invalid release still advances the logical clock and expires the queue.
	ds, e := j.Release(Reservation{}, 3)
	if !errors.Is(e, ErrStale) || len(ds) != 1 || ds[0].Job.ID != 2 || ds[0].State != Overflow {
		t.Fatal(ds, e)
	}
	if e = j.Close(); e != nil {
		t.Fatal(e)
	}
	j, e = OpenJournal(p)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	if d, ok, e := j.Lookup(2); e != nil || !ok || d.State != Overflow || d.At != 3 {
		t.Fatal(d, ok, e)
	}
	if _, _, e = j.Submit(Job{3, 0}, 2, 2); !errors.Is(e, ErrStale) {
		t.Fatal(e)
	}
}
