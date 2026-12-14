package placement

import (
	"sync"
	"time"
)

// TransitionRouter uses authoritative shape-availability transitions and
// opportunistic response snapshots. It does not grant capacity or authorize
// fallback after an ambiguous remote allocation; reconcile that job first.
// All times are monotonic elapsed durations in one router process.
type TransitionRouter struct {
	mu       sync.Mutex
	cursor   uint64
	epoch    uint64
	known    []Availability
	next     []time.Duration
	period   time.Duration
	gate     *Gate
	limited  bool
	inflight []map[*bool]time.Duration
}

type RouteTicket struct {
	owner  *TransitionRouter
	epoch  uint64
	ticket Ticket
	done   *bool // accessed only under owner's lock; copies share completion state
}

func NewTransitionRouter(epoch uint64, initial []Availability, period time.Duration) (*TransitionRouter, error) {
	if epoch == 0 || len(initial) == 0 || len(initial) > 64 || period <= 0 {
		return nil, ErrInvalid
	}
	r := &TransitionRouter{period: period}
	if err := r.Reset(epoch, initial); err != nil {
		return nil, err
	}
	return r, nil
}

// NewPressureRouter additionally bounds in-flight probes using conservative
// eligible-host buckets. This is a routing throttle, not capacity ownership.
func NewPressureRouter(epoch uint64, initial []Availability, period time.Duration) (*TransitionRouter, error) {
	r := &TransitionRouter{period: period, limited: true}
	if period <= 0 {
		return nil, ErrInvalid
	}
	if err := r.Reset(epoch, initial); err != nil {
		return nil, err
	}
	return r, nil
}
func (r *TransitionRouter) validHint(v Availability) bool {
	return v.Headroom >= 0 && v.Headroom <= 64 && (!r.limited || (v.Available == (v.Headroom > 0)))
}

// Reset requires a new authority epoch and complete ordered snapshot. Old
// stream events and in-flight response tickets cannot modify the new epoch.
func (r *TransitionRouter) Reset(epoch uint64, snapshot []Availability) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if epoch <= r.epoch || len(snapshot) == 0 || len(snapshot) > 64 || (r.epoch != 0 && len(snapshot) != len(r.known)) {
		return ErrInvalid
	}
	for i, v := range snapshot {
		if v.Shape != i || v.Revision == 0 || !r.validHint(v) {
			return ErrInvalid
		}
	}
	g, err := NewGate(len(snapshot), GateConfig{Initial: min(25*time.Millisecond, r.period), Max: r.period, Quiet: 0, ProbeTimeout: 5 * time.Second})
	if err != nil {
		return err
	}
	r.epoch = epoch
	r.cursor = 0
	r.known = append([]Availability(nil), snapshot...)
	r.next = make([]time.Duration, len(snapshot))
	r.gate = g
	r.inflight = make([]map[*bool]time.Duration, len(snapshot))
	return nil
}

// apply validates the entire message before mutation. A message must contain
// at most one record per shape. Duplicate revisions must agree on the value.
func (r *TransitionRouter) apply(values []Availability) (int, error) {
	var seen uint64
	for _, v := range values {
		if v.Shape < 0 || v.Shape >= len(r.known) || v.Revision == 0 || !r.validHint(v) {
			return 0, ErrInvalid
		}
		bit := uint64(1) << uint(v.Shape)
		if seen&bit != 0 {
			return 0, ErrInvalid
		}
		seen |= bit
		old := r.known[v.Shape]
		if v.Revision == old.Revision && (v.Available != old.Available || v.Headroom != old.Headroom) {
			return 0, ErrConflict
		}
	}
	stale := 0
	for _, v := range values {
		old := r.known[v.Shape]
		if v.Revision > old.Revision {
			r.known[v.Shape] = v
		} else if v.Revision < old.Revision {
			stale++
		}
	}
	return stale, nil
}
func (r *TransitionRouter) Observe(epoch uint64, values []Availability) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if epoch != r.epoch {
		return 0, ErrStale
	}
	return r.apply(values)
}

// Begin returns permission to attempt authoritative placement, not a promise
// of success. A known-negative shape gets a periodic liveness probe even if
// every transition notification was lost. Gate serializes half-open attempts.
func (r *TransitionRouter) Begin(shape int, now time.Duration) (RouteTicket, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if shape < 0 || shape >= len(r.known) || now < 0 {
		return RouteTicket{}, false
	}
	v := r.known[shape]
	hint := 0
	if v.Available {
		hint = 1
	} else if now < r.next[shape] {
		return RouteTicket{}, false
	}
	if r.limited {
		m := r.inflight[shape]
		for token, expiry := range m {
			if now >= expiry {
				delete(m, token)
			}
		}
		if len(m) >= max(1, v.Headroom) {
			return RouteTicket{}, false
		}
	}
	t, ok := r.gate.Begin(shape, now, hint, v.Revision)
	if !ok {
		return RouteTicket{}, false
	}
	if now > time.Duration(1<<63-1)-r.period {
		r.next[shape] = time.Duration(1<<63 - 1)
	} else {
		r.next[shape] = now + r.period
	}
	done := new(bool)
	if r.limited {
		if r.inflight[shape] == nil {
			r.inflight[shape] = make(map[*bool]time.Duration)
		}
		expiry := now + 5*time.Second
		if expiry < now {
			expiry = time.Duration(1<<63 - 1)
		}
		r.inflight[shape][done] = expiry
	}
	return RouteTicket{r, r.epoch, t, done}, true
}

// Complete consumes a ticket once. The snapshot (if supplied) is absolute and
// revision-fenced; it may be newer than the placement outcome. Unknown is not
// proof that allocation failed, and must not cause an unsafe retry elsewhere.
func (r *TransitionRouter) Complete(t RouteTicket, now time.Duration, values []Availability, outcome Outcome) (bool, int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.complete(t, now, values, outcome)
}

// Cursor is the highest complete response watermark, not the highest event
// seen. Individual notifications cannot advance it across a lost transition.
func (r *TransitionRouter) Cursor() uint64 { r.mu.Lock(); defer r.mu.Unlock(); return r.cursor }

// CompleteDelta applies a stateless authority response. Only a delta based on
// a cursor already covered by this router can advance its complete watermark.
// The authority must return all changed shapes after base, at one atomic head.
func (r *TransitionRouter) CompleteDelta(t RouteTicket, now time.Duration, base, head uint64, values []Availability, outcome Outcome) (bool, int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t.owner != r || t.epoch != r.epoch || t.done == nil || *t.done {
		return false, 0, ErrStale
	}
	if base > r.cursor || head == 0 || head < base || (base == 0 && len(values) != len(r.known)) {
		return false, 0, ErrInvalid
	}
	ok, stale, err := r.complete(t, now, values, outcome)
	if err == nil && head > r.cursor {
		r.cursor = head
	}
	return ok, stale, err
}
func (r *TransitionRouter) complete(t RouteTicket, now time.Duration, values []Availability, outcome Outcome) (bool, int, error) {
	if t.owner != r || t.epoch != r.epoch || t.done == nil || *t.done {
		return false, 0, ErrStale
	}
	if now < 0 || outcome < Placed || outcome > Unknown {
		return false, 0, ErrInvalid
	}
	if r.limited {
		expiry, ok := r.inflight[t.ticket.shape][t.done]
		if !ok || now >= expiry {
			delete(r.inflight[t.ticket.shape], t.done)
			*t.done = true
			return false, 0, ErrStale
		}
	}
	stale, err := r.apply(values)
	if err != nil {
		return false, 0, err
	}
	*t.done = true
	if r.limited {
		delete(r.inflight[t.ticket.shape], t.done)
	}
	return r.gate.Complete(t.ticket, now, r.known[t.ticket.shape].Revision, outcome), stale, nil
}
