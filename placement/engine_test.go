package placement

import (
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
)

func fixture(t testing.TB, n int) *Engine {
	t.Helper()
	h := make([]Host, n)
	for i := range h {
		h[i] = Host{i, Resources{32, 64}, uint16(i % 2), true, 1}
	}
	e, err := New([]Shape{{Resources{2, 4}, 0}, {Resources{8, 24}, 0}, {Resources{16, 32}, 0}, {Resources{2, 4}, 1}}, h)
	if err != nil {
		t.Fatal(err)
	}
	return e
}
func TestConcurrentReservations(t *testing.T) {
	e := fixture(t, 129)
	var id atomic.Uint64
	var wg sync.WaitGroup
	for w := 0; w < 24; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 4000; i++ {
				j := Job{id.Add(1), i % 4}
				r, err := e.Reserve(j, 16, true)
				if errors.Is(err, ErrNoCapacity) {
					continue
				}
				if err != nil {
					t.Error(err)
					return
				}
				dup, err := e.Reserve(j, 16, true)
				if err != nil || dup != r {
					t.Error("retry not idempotent")
					return
				}
				if ok, err := e.Release(r); !ok || err != nil {
					t.Error("release", err)
					return
				}
				if ok, err := e.Release(r); ok || err != nil {
					t.Error("duplicate release", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
	if e.Stats().Active != 0 {
		t.Fatal("leak")
	}
}
func TestStaleHostAndRelease(t *testing.T) {
	e := fixture(t, 1)
	r, err := e.Reserve(Job{1, 2}, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := e.ApplyHost(Host{0, Resources{32, 64}, 0, false, 3}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if ok, err := e.ApplyHost(Host{0, Resources{32, 64}, 0, true, 2}); ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := e.Reserve(Job{2, 0}, 1, false); !errors.Is(err, ErrNoCapacity) {
		t.Fatal(err)
	}
	if _, err := e.ApplyHost(Host{0, Resources{2, 4}, 0, true, 4}); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	bad := r
	bad.Token++
	if _, err := e.Release(bad); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
	if _, err := e.Release(r); err != nil {
		t.Fatal(err)
	}
	if _, err := e.Reserve(Job{1, 2}, 1, false); !errors.Is(err, ErrFinished) {
		t.Fatal(err)
	}
	if ok, err := e.ApplyHost(Host{0, Resources{32, 64}, 0, true, 5}); !ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err := e.Reserve(Job{2, 0}, 1, false); err != nil {
		t.Fatal(err)
	}
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
}
func TestRandomizedLedger(t *testing.T) {
	e := fixture(t, 137)
	rng := rand.New(rand.NewSource(17))
	live := []Reservation{}
	versions := make([]uint64, 137)
	for i := range versions {
		versions[i] = 1
	}
	for i := 1; i <= 50000; i++ {
		switch rng.Intn(5) {
		case 0:
			if len(live) > 0 {
				idx := rng.Intn(len(live))
				if _, err := e.Release(live[idx]); err != nil {
					t.Fatal(err)
				}
				live[idx] = live[len(live)-1]
				live = live[:len(live)-1]
			}
		case 1:
			host := rng.Intn(137)
			versions[host]++
			if _, err := e.ApplyHost(Host{host, Resources{32, 64}, uint16(host % 2), rng.Intn(2) == 0, versions[host]}); err != nil {
				t.Fatal(err)
			}
		default:
			r, err := e.Reserve(Job{uint64(i), rng.Intn(4)}, 1+rng.Intn(32), i%2 == 0)
			if err == nil {
				live = append(live, r)
			} else if !errors.Is(err, ErrNoCapacity) {
				t.Fatal(err)
			}
		}
		if i%1000 == 0 {
			if err := e.Check(); err != nil {
				t.Fatal(i, err)
			}
		}
	}
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
}
func TestFullFleet(t *testing.T) {
	e := fixture(t, 65)
	var rs []Reservation
	for i := uint64(1); ; i++ {
		r, err := e.Reserve(Job{i, 0}, 16, false)
		if errors.Is(err, ErrNoCapacity) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		rs = append(rs, r)
	}
	if len(rs) != 33*16 {
		t.Fatal(len(rs))
	}
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
	for _, r := range rs {
		if _, err := e.Release(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
}
func BenchmarkPlacement(b *testing.B) {
	e := fixture(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := e.Reserve(Job{uint64(i + 1), i % 4}, 16, false)
		if err != nil {
			b.Fatal(err)
		}
		if _, err = e.Release(r); err != nil {
			b.Fatal(err)
		}
	}
}

func TestObserverOutOfOrder(t *testing.T) {
	e := fixture(t, 1)
	v, _ := e.View(0)
	o, err := NewObserver(e.shapes, []CapacityView{v})
	if err != nil {
		t.Fatal(err)
	}
	r1, err := e.Reserve(Job{1, 2}, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	v1, _ := e.View(0)
	r2, err := e.Reserve(Job{2, 2}, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	v2, _ := e.View(0)
	if _, err = o.Apply(v2); err != nil {
		t.Fatal(err)
	}
	if n, _ := o.Feasible(0); n != 0 {
		t.Fatal(n)
	}
	if ok, err := o.Apply(v1); ok || err != nil {
		t.Fatal(ok, err)
	}
	if n, _ := o.Feasible(0); n != 0 {
		t.Fatal("stale event reopened capacity")
	}
	if _, err = e.Release(r1); err != nil {
		t.Fatal(err)
	}
	v3, _ := e.View(0)
	if _, err = o.Apply(v3); err != nil {
		t.Fatal(err)
	}
	if n, _ := o.Feasible(0); n != 1 {
		t.Fatal(n)
	}
	if ok, err := o.Apply(v2); ok || err != nil {
		t.Fatal(ok, err)
	}
	if _, err = e.Release(r2); err != nil {
		t.Fatal(err)
	}
	if err = e.Check(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkConcurrentPlacement(b *testing.B) {
	e := fixture(b, 10000)
	var ids atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := ids.Add(1)
			r, err := e.Reserve(Job{id, int(id % 4)}, 16, false)
			if err != nil {
				b.Error(err)
				return
			}
			if ok, err := e.Release(r); !ok || err != nil {
				b.Error(err)
				return
			}
		}
	})
	b.StopTimer()
	if err := e.Check(); err != nil {
		b.Fatal(err)
	}
}

func TestSameJobConcurrent(t *testing.T) {
	e := fixture(t, 17)
	var wg sync.WaitGroup
	results := make(chan Reservation, 64)
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := e.Reserve(Job{1, 0}, 16, false)
			if err != nil {
				t.Error(err)
				return
			}
			results <- r
		}()
	}
	wg.Wait()
	close(results)
	var first Reservation
	for r := range results {
		if first.Token == 0 {
			first = r
		}
		if r != first {
			t.Fatal("duplicate reservation")
		}
	}
	if e.Stats().Active != 1 {
		t.Fatal(e.Stats())
	}
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
}
