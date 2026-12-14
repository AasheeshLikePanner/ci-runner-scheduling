package placement

import "sync"

// CapacityView is an absolute snapshot of eligible free resources, stamped by
// the authority. The revision changes on allocations, releases and host updates.
// Epoch fencing across authority restarts is the caller's responsibility.
type CapacityView struct {
	ID       int
	Free     Resources
	Class    uint16
	Online   bool
	Revision uint64
}

func (e *Engine) View(id int) (CapacityView, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if id < 0 || id >= len(e.hosts) {
		return CapacityView{}, ErrInvalid
	}
	h := e.hosts[id]
	return CapacityView{id, h.Total.sub(h.used), h.Class, h.Online, h.revision}, nil
}

// Observer is a lossy, asynchronous routing hint. It never reserves capacity.
// A negative observation is bypassed periodically by the routing layer; a
// positive one must always go through an authoritative placement check.
type Observer struct {
	mu         sync.Mutex
	shapes     []Shape
	hosts      []CapacityView
	counts     []int
	generation []uint64
}

func NewObserver(shapes []Shape, initial []CapacityView) (*Observer, error) {
	if len(shapes) == 0 || len(shapes) > 64 || len(initial) == 0 {
		return nil, ErrInvalid
	}
	o := &Observer{shapes: append([]Shape(nil), shapes...), hosts: make([]CapacityView, len(initial)), counts: make([]int, len(shapes)), generation: make([]uint64, len(shapes))}
	for _, s := range shapes {
		if !s.Need.valid() {
			return nil, ErrInvalid
		}
	}
	for i, v := range initial {
		if v.ID != i {
			return nil, ErrInvalid
		}
		if _, err := o.Apply(v); err != nil {
			return nil, err
		}
	}
	return o, nil
}
func viewFits(v CapacityView, s Shape) bool {
	return v.Online && v.Class == s.Class && v.Free.fits(s.Need)
}
func (o *Observer) Apply(v CapacityView) (bool, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if v.ID < 0 || v.ID >= len(o.hosts) || v.Revision == 0 || v.Free.CPU < 0 || v.Free.RAM < 0 || v.Free.CPU > 1<<20 || v.Free.RAM > 1<<20 {
		return false, ErrInvalid
	}
	old := o.hosts[v.ID]
	if v.Revision <= old.Revision {
		return false, nil
	}
	if old.Revision != 0 && old.Class != v.Class {
		return false, ErrConflict
	}
	for i, s := range o.shapes {
		a, b := viewFits(old, s), viewFits(v, s)
		if a && !b {
			o.counts[i]--
		} else if b && !a {
			o.counts[i]++
			o.generation[i]++
		}
	}
	o.hosts[v.ID] = v
	return true, nil
}
func (o *Observer) Feasible(shape int) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if shape < 0 || shape >= len(o.shapes) {
		return 0, ErrInvalid
	}
	return o.counts[shape], nil
}

// Hint returns a count and the number of transitions into eligibility. A change
// is a reason to reconsider a negative result, never proof of free capacity.
func (o *Observer) Hint(shape int) (int, uint64, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if shape < 0 || shape >= len(o.shapes) {
		return 0, 0, ErrInvalid
	}
	return o.counts[shape], o.generation[shape], nil
}
