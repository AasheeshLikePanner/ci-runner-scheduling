package placement

import (
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

func TestRetirePrefixAtomicAndCheckpoint(t *testing.T) {
	e := fixture(t, 65)
	x, err := e.Reserve(Job{1, 0}, 4, false)
	if err != nil {
		t.Fatal(err)
	}
	y, err := e.Reserve(Job{3, 0}, 4, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.Release(x); err != nil {
		t.Fatal(err)
	}
	if err := e.RetireThrough(3); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if e.Retention() != (Retention{0, 0, 2}) {
		t.Fatal(e.Retention())
	}
	if err := e.RetireThrough(2); err != nil {
		t.Fatal(err)
	}
	if e.Retention() != (Retention{2, 1, 1}) {
		t.Fatal(e.Retention())
	}
	if _, err := e.Reserve(Job{2, 0}, 4, false); !errors.Is(err, ErrRetired) {
		t.Fatal(err)
	}
	if _, err := e.Release(x); !errors.Is(err, ErrRetired) {
		t.Fatal(err)
	}
	if err := e.RetireThrough(1); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
	p := filepath.Join(t.TempDir(), "state")
	if err := e.Checkpoint(p); err != nil {
		t.Fatal(err)
	}
	re, err := Restore(p)
	if err != nil {
		t.Fatal(err)
	}
	if re.Retention() != e.Retention() {
		t.Fatal(re.Retention())
	}
	if got, err := re.Reserve(Job{3, 0}, 4, false); err != nil || got != y {
		t.Fatal(got, err)
	}
	if _, err := re.Reserve(Job{1, 0}, 4, false); !errors.Is(err, ErrRetired) {
		t.Fatal(err)
	}
	if _, err := re.Release(y); err != nil {
		t.Fatal(err)
	}
	if err := re.RetireThrough(3); err != nil {
		t.Fatal(err)
	}
	if re.Stats().Completed != 2 || re.Retention() != (Retention{3, 2, 0}) {
		t.Fatal(re.Stats(), re.Retention())
	}
	if err := re.Check(); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionRetirementAndConcurrentLateRetries(t *testing.T) {
	a := newTestAdmission(t, 2)
	x := submitTest(t, a, 1, 0, 0, 0)
	if d := submitTest(t, a, 2, 0, 0, 10); d.State != Waiting {
		t.Fatal(d)
	}
	if d := submitTest(t, a, 3, 0, 0, 0); d.State != Overflow {
		t.Fatal(d)
	}
	if err := a.RetireThrough(3); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if a.Retention() != (Retention{0, 0, 3}) {
		t.Fatal(a.Retention())
	}
	if _, err := a.Advance(10); err != nil {
		t.Fatal(err)
	}
	if err := a.RetireThrough(3); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, err := a.Release(x.Reservation, 10); err != nil {
		t.Fatal(err)
	}
	if err := a.RetireThrough(3); err != nil {
		t.Fatal(err)
	}
	if a.Retention() != (Retention{3, 3, 0}) {
		t.Fatal(a.Retention())
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := uint64(1); id <= 3; id++ {
				if _, _, err := a.Submit(Job{id, 0}, 10, 10); !errors.Is(err, ErrRetired) {
					t.Error(err)
				}
				if _, ok := a.Lookup(id); ok {
					t.Error("retired lookup found")
				}
			}
			if _, err := a.Release(x.Reservation, 10); !errors.Is(err, ErrRetired) {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	y := submitTest(t, a, 4, 0, 10, 10)
	if y.State != Primary || y.Reservation.Token <= x.Reservation.Token {
		t.Fatal(y)
	}
	if err := a.Check(); err != nil {
		t.Fatal(err)
	}
}

func TestRetirementLinearizesWithSubmission(t *testing.T) {
	for i := 0; i < 256; i++ {
		a := newTestAdmission(t, 0)
		start := make(chan struct{})
		var wg sync.WaitGroup
		var d Decision
		var submitErr, retireErr error
		wg.Add(2)
		go func() { defer wg.Done(); <-start; d, _, submitErr = a.Submit(Job{1, 0}, 0, 0) }()
		go func() { defer wg.Done(); <-start; retireErr = a.RetireThrough(1) }()
		close(start)
		wg.Wait()
		if retireErr == nil {
			if !errors.Is(submitErr, ErrRetired) {
				t.Fatal(submitErr, retireErr)
			}
		} else {
			if !errors.Is(retireErr, ErrConflict) || submitErr != nil || d.State != Primary {
				t.Fatal(d, submitErr, retireErr)
			}
			if _, err := a.Release(d.Reservation, 0); err != nil {
				t.Fatal(err)
			}
			if err := a.RetireThrough(1); err != nil {
				t.Fatal(err)
			}
		}
		if err := a.Check(); err != nil {
			t.Fatal(err)
		}
	}
}
