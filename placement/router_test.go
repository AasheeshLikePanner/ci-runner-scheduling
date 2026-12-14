package placement

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestDeltaRecoversDroppedTransitions(t *testing.T) {
	e, err := New([]Shape{{Resources{2, 4}, 0}, {Resources{4, 8}, 0}}, []Host{{0, Resources{4, 8}, 0, true, 1}})
	if err != nil {
		t.Fatal(err)
	}
	router, err := NewTransitionRouter(1, e.Availability(nil), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ticket, ok := router.Begin(1, 0)
	if !ok {
		t.Fatal("initial")
	}
	res, err := e.Reserve(Job{1, 1}, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	head, delta, err := e.AvailabilityDelta(0, nil)
	if err != nil || len(delta) != 2 {
		t.Fatalf("%v %v", delta, err)
	}
	if _, _, err = router.CompleteDelta(ticket, 0, 0, head, delta, Placed); err != nil {
		t.Fatal(err)
	}
	if _, ok = router.Begin(1, time.Millisecond); ok {
		t.Fatal("negative hint ignored")
	}
	if _, err = e.Release(res); err != nil {
		t.Fatal(err)
	} // deliberately drop stream event
	if _, ok = router.Begin(1, 999*time.Millisecond); ok {
		t.Fatal("periodic probe too early")
	}
	probe, ok := router.Begin(1, time.Second)
	if !ok {
		t.Fatal("lost event permanently blocked shape")
	}
	base := router.Cursor()
	next, values, err := e.AvailabilityDelta(base, nil)
	if err != nil || len(values) != 2 {
		t.Fatalf("%v %v", values, err)
	}
	if _, _, err = router.CompleteDelta(probe, time.Second, base, next, values, Unknown); err != nil {
		t.Fatal(err)
	}
	if router.Cursor() != next {
		t.Fatal("cursor not advanced")
	}
	if _, empty, err := e.AvailabilityDelta(next, nil); err != nil || len(empty) != 0 {
		t.Fatal(empty, err)
	}
	if _, _, err = e.AvailabilityDelta(next+1, nil); !errors.Is(err, ErrStale) {
		t.Fatal(err)
	}
}

func TestRouterOutOfOrderResponsesAndEpochFence(t *testing.T) {
	initial := []Availability{{0, 1, true, 0}}
	r, err := NewTransitionRouter(1, initial, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := r.Begin(0, 0)
	b, _ := r.Begin(0, 0)
	if _, _, err = r.CompleteDelta(b, time.Millisecond, 0, 3, []Availability{{0, 3, false, 0}}, NoCapacity); err != nil {
		t.Fatal(err)
	}
	if _, stale, err := r.CompleteDelta(a, 2*time.Millisecond, 0, 2, []Availability{{0, 2, true, 0}}, Placed); err != nil || stale != 1 {
		t.Fatal(stale, err)
	}
	if r.Cursor() != 3 {
		t.Fatal("watermark moved backwards")
	}
	if _, _, err = r.CompleteDelta(a, 2*time.Millisecond, 0, 2, initial, Placed); !errors.Is(err, ErrStale) {
		t.Fatal("duplicate accepted", err)
	}
	if _, err = r.Observe(1, []Availability{{0, 4, true, 0}}); err != nil {
		t.Fatal(err)
	}
	c, ok := r.Begin(0, 3*time.Millisecond)
	if !ok {
		t.Fatal("positive transition did not reopen")
	}
	if err = r.Reset(2, initial); err != nil {
		t.Fatal(err)
	}
	if _, _, err = r.CompleteDelta(c, 4*time.Millisecond, 3, 4, nil, Placed); !errors.Is(err, ErrStale) {
		t.Fatal("old response", err)
	}
	if _, err = r.Observe(1, []Availability{{0, 99, false, 0}}); !errors.Is(err, ErrStale) {
		t.Fatal("old event", err)
	}
	if r.Cursor() != 0 {
		t.Fatal("cursor survived reset")
	}
}

func TestRouterRejectsPartialInvalidMessages(t *testing.T) {
	r, _ := NewTransitionRouter(1, []Availability{{0, 1, true, 0}, {1, 1, true, 0}}, time.Second)
	if _, err := r.Observe(1, []Availability{{0, 2, false, 0}, {3, 1, false, 0}}); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if r.known[0].Revision != 1 {
		t.Fatal("partial mutation")
	}
	if _, err := r.Observe(1, []Availability{{0, 1, false, 0}}); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	a, _ := r.Begin(0, 0)
	if _, _, err := r.CompleteDelta(a, 0, 0, 2, []Availability{{0, 2, false, 0}}, NoCapacity); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	if r.Cursor() != 0 {
		t.Fatal("advanced over incomplete snapshot")
	}
}

func TestPressureRouterBoundsConcurrentAttemptsAndExpiresLeases(t *testing.T) {
	r, err := NewPressureRouter(1, []Availability{{0, 1, true, 2}}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var wins atomic.Int32
	var wg sync.WaitGroup
	tickets := make(chan RouteTicket, 128)
	for i := 0; i < 128; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if a, ok := r.Begin(0, 0); ok {
				wins.Add(1)
				tickets <- a
			}
		}()
	}
	wg.Wait()
	close(tickets)
	if wins.Load() != 2 {
		t.Fatal(wins.Load())
	}
	old := <-tickets
	if _, ok := r.Begin(0, time.Second); ok {
		t.Fatal("limit exceeded")
	}
	fresh, ok := r.Begin(0, 5*time.Second)
	if !ok {
		t.Fatal("lost reply leaked in-flight slot")
	}
	if _, _, err = r.Complete(old, 5*time.Second, nil, Placed); !errors.Is(err, ErrStale) {
		t.Fatal("late response accepted", err)
	}
	if _, _, err = r.Complete(fresh, 5*time.Second, nil, Unknown); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Begin(0, 5*time.Second); !ok {
		t.Fatal("completion did not release slot")
	}
}

func TestPressureDeltaOnlyOnBucketChange(t *testing.T) {
	hosts := make([]Host, 5)
	for i := range hosts {
		hosts[i] = Host{i, Resources{2, 4}, 0, true, 1}
	}
	e, err := New([]Shape{{Resources{2, 4}, 0}}, hosts)
	if err != nil {
		t.Fatal(err)
	}
	base, v, err := e.PressureDelta(0, nil)
	if err != nil || v[0].Headroom != 4 {
		t.Fatal(v, err)
	}
	for i := 0; i < 2; i++ {
		if _, err = e.Reserve(Job{uint64(i + 1), 0}, 1, false); err != nil {
			t.Fatal(err)
		}
	}
	head, v, err := e.PressureDelta(base, nil)
	if err != nil || head <= base || len(v) != 1 || v[0].Headroom != 2 {
		t.Fatal(v, head, err)
	}
	if _, v, err = e.PressureDelta(head, nil); err != nil || len(v) != 0 {
		t.Fatal(v, err)
	}
}
