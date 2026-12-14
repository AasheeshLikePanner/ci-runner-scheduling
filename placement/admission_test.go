package placement

import (
	"errors"
	"sync"
	"testing"
)

func newTestAdmission(t *testing.T, limit int) *Admission {
	t.Helper()
	a, err := NewAdmission([]Shape{{Need: Resources{4, 8}}, {Need: Resources{2, 4}}}, []Host{{ID: 0, Total: Resources{4, 8}, Online: true, Version: 1}}, 4, limit, false)
	if err != nil {
		t.Fatal(err)
	}
	return a
}
func submitTest(t *testing.T, a *Admission, id uint64, shape int, now, deadline int64) Decision {
	t.Helper()
	d, _, err := a.Submit(Job{id, shape}, now, deadline)
	if err != nil {
		t.Fatal(err)
	}
	return d
}
func TestAdmissionRecoveryAndDeadline(t *testing.T) {
	a := newTestAdmission(t, 3)
	first := submitTest(t, a, 1, 0, 0, 0)
	if first.State != Primary {
		t.Fatal(first)
	}
	if d := submitTest(t, a, 2, 0, 1, 10); d.State != Waiting {
		t.Fatal(d)
	}
	if d := submitTest(t, a, 3, 1, 2, 3); d.State != Waiting {
		t.Fatal(d)
	}
	ds, err := a.Release(first.Reservation, 4)
	if err != nil || len(ds) != 2 || ds[0].Job.ID != 3 || ds[0].State != Overflow || ds[0].At != 3 || ds[1].Job.ID != 2 || ds[1].State != Primary {
		t.Fatalf("%+v %v", ds, err)
	}
	if d := submitTest(t, a, 3, 1, 5, 3); d != ds[0] {
		t.Fatal(d)
	}
	if d, ok := a.Lookup(2); !ok || d != ds[1] {
		t.Fatal(d)
	}
	if ds, err := a.Release(first.Reservation, 5); err != nil || len(ds) != 0 {
		t.Fatal(ds, err)
	}
	if err := a.Check(); err != nil {
		t.Fatal(err)
	}
}
func TestAdmissionBoundAndStaleHost(t *testing.T) {
	a := newTestAdmission(t, 1)
	first := submitTest(t, a, 1, 0, 0, 0)
	if d := submitTest(t, a, 2, 0, 1, 20); d.State != Waiting {
		t.Fatal(d)
	}
	if d := submitTest(t, a, 3, 0, 2, 20); d.State != Overflow {
		t.Fatal(d)
	}
	if _, err := a.ApplyHost(Host{ID: 0, Total: Resources{4, 8}, Version: 2, Online: false}, 3); err != nil {
		t.Fatal(err)
	}
	if ds, err := a.Release(first.Reservation, 4); err != nil || len(ds) != 0 {
		t.Fatal(ds, err)
	}
	if ds, err := a.ApplyHost(Host{ID: 0, Total: Resources{4, 8}, Version: 1, Online: true}, 5); err != nil || len(ds) != 0 {
		t.Fatal(ds, err)
	}
	ds, err := a.ApplyHost(Host{ID: 0, Total: Resources{4, 8}, Version: 3, Online: true}, 6)
	if err != nil || len(ds) != 1 || ds[0].Job.ID != 2 || ds[0].State != Primary {
		t.Fatal(ds, err)
	}
	if _, _, err := a.Submit(Job{2, 1}, 6, 10); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	if _, err := a.Advance(5); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
	if err := a.Check(); err != nil {
		t.Fatal(err)
	}
}
func TestAdmissionConcurrentRetries(t *testing.T) {
	a := newTestAdmission(t, 0)
	var wg sync.WaitGroup
	d := make([]Decision, 64)
	for i := range d {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			var err error
			d[i], _, err = a.Submit(Job{1, 0}, 0, 0)
			if err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()
	for _, v := range d {
		if v != d[0] || v.State != Primary {
			t.Fatal(v)
		}
	}
	if _, err := a.Release(d[0].Reservation, 1); err != nil {
		t.Fatal(err)
	}
	if v, ok := a.Lookup(1); !ok || v != d[0] {
		t.Fatal(v)
	}
	if err := a.Check(); err != nil {
		t.Fatal(err)
	}
}
func TestAdmissionSkipsBlockedShape(t *testing.T) {
	a := newTestAdmission(t, 4)
	x := submitTest(t, a, 1, 1, 0, 0)
	y := submitTest(t, a, 2, 1, 0, 0)
	submitTest(t, a, 3, 0, 1, 10)
	submitTest(t, a, 4, 1, 2, 10)
	ds, err := a.Release(x.Reservation, 3)
	if err != nil || len(ds) != 1 || ds[0].Job.ID != 4 {
		t.Fatal(ds, err)
	}
	if _, err := a.Release(y.Reservation, 4); err != nil {
		t.Fatal(err)
	}
	if err := a.Check(); err != nil {
		t.Fatal(err)
	}
}

func TestAdmissionConcurrentQueueBound(t *testing.T) {
	a := newTestAdmission(t, 1000)
	first := submitTest(t, a, 1, 0, 0, 0)
	var wg sync.WaitGroup
	const clients = 24
	const jobs = 12000
	for w := 0; w < clients; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < jobs; i += clients {
				j := Job{uint64(i + 2), 0}
				d, _, err := a.Submit(j, 1, 100)
				if err != nil || d.State == Primary {
					t.Errorf("unexpected decision %v %v", d, err)
				}
				if d2, _, err := a.Submit(j, 1, 100); err != nil || d2 != d {
					t.Errorf("retry %v %v", d2, err)
				}
			}
		}(w)
	}
	wg.Wait()
	ds, err := a.Release(first.Reservation, 2)
	if err != nil || len(ds) != 1 || ds[0].State != Primary {
		t.Fatal(ds, err)
	}
	expired, err := a.Advance(100)
	if err != nil || len(expired) != 999 {
		t.Fatalf("expired %d %v", len(expired), err)
	}
	if _, err := a.Release(ds[0].Reservation, 101); err != nil {
		t.Fatal(err)
	}
	st, ad := a.Stats()
	if st.Active != 0 || st.Completed != 2 || ad.PeakPending != 1000 || ad.QueueFull != 11000 || ad.Expired != 999 {
		t.Fatal(st, ad)
	}
	if err := a.Check(); err != nil {
		t.Fatal(err)
	}
}
