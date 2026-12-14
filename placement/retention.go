package placement

// Retention reports retained job records, not the number of allocated hosts.
// Retired is the number of known decisions removed, while Through also fences
// identities never observed by this authority.
type Retention struct {
	Through  uint64
	Retired  uint64
	Retained int
}

// RetireThrough forgets completed IDs up to and including through, and rejects
// every future use of those IDs. The caller must own the ID namespace and have
// durably finalized the entire prefix, including gaps. This is not a TTL and
// does not infer that an external operation completed. A live reservation
// blocks the whole retirement transaction. Persist the watermark with the
// authoritative state before acknowledging it to external clients.
func (e *Engine) RetireThrough(through uint64) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.retireLocked(through)
}

func (e *Engine) retireLocked(through uint64) error {
	if through < e.retiredThrough {
		return ErrStale
	}
	if through == e.retiredThrough {
		return nil
	}
	removed := 0
	for id, r := range e.jobs {
		if id <= through {
			if !r.done {
				return ErrConflict
			}
			removed++
		}
	}
	e.jobs = compactPrefix(e.jobs, through, removed)
	e.retiredCompleted += removed
	e.retiredThrough = through
	return nil
}

// Rebuild when removing at least half of the live entries, rather than
// retaining a map sized for historical peak traffic. Small retirements avoid
// the copying cost. This operation is deliberately off the admission hot path.
func compactPrefix[V any](m map[uint64]V, through uint64, removed int) map[uint64]V {
	if removed == 0 {
		return m
	}
	if removed == len(m) {
		return make(map[uint64]V)
	}
	if removed >= len(m)-removed {
		next := make(map[uint64]V, len(m)-removed)
		for id, r := range m {
			if id > through {
				next[id] = r
			}
		}
		return next
	}
	for id := range m {
		if id <= through {
			delete(m, id)
		}
	}
	return m
}

func (e *Engine) Retention() Retention {
	e.mu.Lock()
	defer e.mu.Unlock()
	return Retention{e.retiredThrough, uint64(e.retiredCompleted), len(e.jobs)}
}

// RetireThrough atomically retires both admission decisions and their allocator
// records. Waiting jobs and live primary allocations block retirement. The
// caller is responsible for durable finalization of external overflow jobs and
// for ensuring there are no unresolved requests in the retired prefix.
func (a *Admission) RetireThrough(through uint64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.engine.mu.Lock()
	defer a.engine.mu.Unlock()
	if through < a.engine.retiredThrough {
		return ErrStale
	}
	if through == a.engine.retiredThrough {
		return nil
	}
	removed := 0
	for id, r := range a.records {
		if id <= through {
			if r.decision.State == Waiting {
				return ErrConflict
			}
			removed++
		}
	}
	if err := a.engine.retireLocked(through); err != nil {
		return err
	}
	a.records = compactPrefix(a.records, through, removed)
	a.retiredRequests += uint64(removed)
	return nil
}

func (a *Admission) Retention() Retention {
	a.mu.Lock()
	defer a.mu.Unlock()
	return Retention{a.engine.retiredThrough, a.retiredRequests, len(a.records)}
}
