package placement

import "math/bits"

// Availability is a compact view of whether any host can currently fit each
// configured shape. In the boolean feed, revisions change only at zero crossings;
// the optional pressure feed has separate revisions for headroom buckets.
// It is advisory outside the allocator lock. An authority restart requires a new
// stream epoch and a full snapshot; revisions alone are not cross-epoch fences.
type Availability struct {
	Shape     int
	Revision  uint64
	Available bool
	Headroom  int // zero for legacy boolean feed; positive conservative host-count bucket for pressure feed
}

func (e *Engine) Availability(dst []Availability) []Availability {
	e.mu.Lock()
	defer e.mu.Unlock()
	dst = dst[:0]
	for i, n := range e.counts {
		dst = append(dst, Availability{i, e.availabilityRevision[i], n > 0, 0})
	}
	return dst
}

// AvailabilityDelta returns current absolute values for shapes that changed
// after since. The global head and records come from the same lock. A caller
// must reset its cursor on authority restart; no history or per-client server
// state is retained. A zero cursor requests a complete snapshot.
func (e *Engine) AvailabilityDelta(since uint64, dst []Availability) (uint64, []Availability, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if since > e.availabilitySequence {
		return 0, nil, ErrStale
	}
	dst = dst[:0]
	for i, changed := range e.availabilityChanged {
		if changed > since {
			dst = append(dst, Availability{i, e.availabilityRevision[i], e.counts[i] > 0, 0})
		}
	}
	return e.availabilitySequence, dst, nil
}

// headroom is a conservative power-of-two bucket of eligible hosts. It is not
// a credit or reservation; different shapes may refer to the same host.
func headroom(n int) int {
	if n <= 0 {
		return 0
	}
	return min(64, 1<<(bits.Len(uint(n))-1))
}
func (e *Engine) PressureDelta(since uint64, dst []Availability) (uint64, []Availability, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.pressureRevision == nil {
		if since != 0 {
			return 0, nil, ErrStale
		}
		e.pressureSequence = 1
		e.pressureRevision = make([]uint64, len(e.shapes))
		e.pressureChanged = make([]uint64, len(e.shapes))
		for i := range e.shapes {
			e.pressureRevision[i] = 1
			e.pressureChanged[i] = 1
		}
	}
	if since > e.pressureSequence {
		return 0, nil, ErrStale
	}
	dst = dst[:0]
	for i, ch := range e.pressureChanged {
		if ch > since {
			n := headroom(e.counts[i])
			dst = append(dst, Availability{i, e.pressureRevision[i], n > 0, n})
		}
	}
	return e.pressureSequence, dst, nil
}
