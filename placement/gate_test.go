package placement

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestGateSingleRecoveryAndStaleResults(t *testing.T) {
	g, _ := NewGate(1, GateConfig{250 * time.Millisecond, 30 * time.Second, 100 * time.Millisecond, time.Second})
	a, _ := g.Begin(0, 0, 0, 0)
	b, _ := g.Begin(0, 0, 0, 0)
	if !g.Complete(a, 0, 0, NoCapacity) || g.Complete(b, time.Millisecond, 0, Placed) {
		t.Fatal("stale healthy outcome")
	}
	if _, ok := g.Begin(0, 50*time.Millisecond, 1, 1); ok {
		t.Fatal("early probe")
	}
	var wins atomic.Int32
	var winner Ticket
	var wg sync.WaitGroup
	for i := 0; i < 128; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if x, ok := g.Begin(0, 100*time.Millisecond, 1, 1); ok {
				wins.Add(1)
				winner = x
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatal(wins.Load())
	}
	if !g.Complete(winner, 101*time.Millisecond, 1, Unknown) {
		t.Fatal("unknown outcome")
	}
	if _, ok := g.Begin(0, 102*time.Millisecond, 1, 1); ok {
		t.Fatal("probe leak")
	}
	c, ok := g.Begin(0, 400*time.Millisecond, 0, 1)
	if !ok {
		t.Fatal("periodic recovery")
	}
	if g.Complete(winner, 401*time.Millisecond, 1, Placed) {
		t.Fatal("stale recovery")
	}
	if !g.Complete(c, 401*time.Millisecond, 1, Placed) {
		t.Fatal("recovery")
	}
	if _, ok := g.Begin(0, 402*time.Millisecond, 0, 1); !ok {
		t.Fatal("healthy")
	}
}

func TestGateExpiredProbe(t *testing.T) {
	g, _ := NewGate(1, GateConfig{time.Millisecond, time.Second, 0, 10 * time.Millisecond})
	a, _ := g.Begin(0, 0, 0, 0)
	g.Complete(a, 0, 1, NoCapacity)
	b, ok := g.Begin(0, time.Millisecond, 0, 1)
	if !ok {
		t.Fatal("missing first probe")
	}
	if _, ok := g.Begin(0, 2*time.Millisecond, 1, 2); ok {
		t.Fatal("overlapping probe")
	}
	c, ok := g.Begin(0, 11*time.Millisecond, 1, 2)
	if !ok {
		t.Fatal("expired probe prevents recovery")
	}
	if g.Complete(b, 12*time.Millisecond, 1, Placed) {
		t.Fatal("expired result accepted")
	}
	if !g.Complete(c, 12*time.Millisecond, 2, Placed) {
		t.Fatal("new result rejected")
	}
}
