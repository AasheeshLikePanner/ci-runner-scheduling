package placement

import (
	"sync"
	"time"
)

// Gate is a concurrency-safe routing hint, not a resource reservation. A
// negative placement result opens a shape-specific circuit. Recovery allows
// exactly one half-open probe; successful authoritative placement closes it.
// Callers must report outcomes, including cancellation/transport errors.
// Time is supplied by the caller (a monotonic elapsed duration in production).
type Gate struct {
	mu     sync.Mutex
	config GateConfig
	states []gateState
}
type GateConfig struct{ Initial, Max, Quiet, ProbeTimeout time.Duration }
type gateState struct {
	epoch, generation                  uint64
	until, failedAt, delay, probeUntil time.Duration
	blocked, probing                   bool
}

// Ticket is opaque and belongs to one gate. Complete each ticket at most once.
type Ticket struct {
	gate     *Gate
	shape    int
	epoch    uint64
	halfOpen bool
}
type Outcome uint8

const (
	Placed Outcome = iota + 1
	NoCapacity
	Unknown // cancellation or uncertain transport outcome; not proof of capacity exhaustion
)

func NewGate(shapes int, config GateConfig) (*Gate, error) {
	if shapes < 1 || shapes > 64 || config.Initial <= 0 || config.Max < config.Initial || config.Quiet < 0 || config.Quiet > config.Max || config.ProbeTimeout <= 0 {
		return nil, ErrInvalid
	}
	return &Gate{config: config, states: make([]gateState, shapes)}, nil
}

// Begin uses generation only as an advisory reason to retry. Generation must
// come from an epoch-fenced observer for this shape. It is not proof of capacity.
func (g *Gate) Begin(shape int, now time.Duration, hint int, generation uint64) (Ticket, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if shape < 0 || shape >= len(g.states) || now < 0 {
		return Ticket{}, false
	}
	s := &g.states[shape]
	if !s.blocked {
		return Ticket{g, shape, s.epoch, false}, true
	}
	if s.probing && now >= s.probeUntil {
		s.probing = false
		s.epoch++
	}
	if s.probing || (now < s.until && !(hint > 0 && generation > s.generation && now-s.failedAt >= g.config.Quiet)) {
		return Ticket{}, false
	}
	s.probing = true
	s.probeUntil = now + g.config.ProbeTimeout
	if s.probeUntil < now {
		s.probeUntil = time.Duration(1<<63 - 1)
	}
	// Every half-open attempt has its own epoch; a stale completion cannot
	// close a later circuit or release another caller's recovery probe.
	s.epoch++
	return Ticket{g, shape, s.epoch, true}, true
}
func (g *Gate) Complete(t Ticket, now time.Duration, generation uint64, outcome Outcome) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if t.gate != g || t.shape < 0 || t.shape >= len(g.states) || now < 0 || outcome < Placed || outcome > Unknown {
		return false
	}
	s := &g.states[t.shape]
	if t.epoch != s.epoch || (t.halfOpen && (!s.probing || now >= s.probeUntil)) {
		return false
	}
	if outcome == Unknown && !t.halfOpen {
		return true
	} // do not block a healthy shape on a network error
	if outcome == Placed {
		if t.halfOpen {
			*s = gateState{epoch: s.epoch + 1}
		}
		return true
	}
	if outcome == NoCapacity || t.halfOpen {
		// For unknown half-open outcomes, keep the current cooldown rather than
		// doubling it as if capacity were definitely exhausted.
		if s.delay == 0 {
			s.delay = g.config.Initial
		} else if outcome == NoCapacity {
			s.delay += min(s.delay, g.config.Max-s.delay)
		}
		s.blocked = true
		s.probing = false
		s.epoch++
		s.failedAt = now
		s.generation = generation
		if now > time.Duration(1<<63-1)-s.delay {
			s.until = time.Duration(1<<63 - 1)
		} else {
			s.until = now + s.delay
		}
	}
	return true
}
