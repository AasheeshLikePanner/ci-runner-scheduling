package placement

import (
	"container/heap"
	"container/list"
	"errors"
	"math/bits"
	"sync"
)

// Admission owns an allocator. All capacity changes and decisions pass through
// this authority. Times are monotonic milliseconds supplied by the caller.
// Callers must consume returned decisions even when a subsequent mutation
// returns an error, and call Advance at NextDeadline even when idle.
// It does not perform external provisioning. The engine is private and all
// access is serialized by a.mu; internal allocator calls avoid a second lock.
type Admission struct {
	mu                      sync.Mutex
	checkpointMu            sync.Mutex
	engine                  *Engine
	queues                  []list.List
	deadlines               deadlineHeap
	records                 map[uint64]*admissionRecord
	pending, limit, samples int
	waitingMask             uint64
	retiredRequests         uint64
	now                     int64
	preserve                bool
	stats                   AdmissionStats
}

type AdmissionState uint8

const (
	Waiting AdmissionState = iota
	Primary
	Overflow
)

type Decision struct {
	Job         Job
	State       AdmissionState
	At          int64
	Reservation Reservation
}
type AdmissionStats struct{ Requests, Checks, NegativeChecks, Deferred, Expired, QueueFull, PeakPending, StaleHostUpdates uint64 }
type admissionRecord struct {
	decision  Decision
	deadline  int64
	elem      *list.Element
	heapIndex int
}
type deadlineHeap []*admissionRecord

func (h deadlineHeap) Len() int { return len(h) }
func (h deadlineHeap) Less(i, j int) bool {
	return h[i].deadline < h[j].deadline || h[i].deadline == h[j].deadline && h[i].decision.Job.ID < h[j].decision.Job.ID
}
func (h deadlineHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].heapIndex = i; h[j].heapIndex = j }
func (h *deadlineHeap) Push(x any) {
	r := x.(*admissionRecord)
	r.heapIndex = len(*h)
	*h = append(*h, r)
}
func (h *deadlineHeap) Pop() any {
	a := *h
	r := a[len(a)-1]
	a[len(a)-1] = nil
	*h = a[:len(a)-1]
	r.heapIndex = -1
	return r
}

func NewAdmission(shapes []Shape, hosts []Host, samples, limit int, preserve bool) (*Admission, error) {
	if samples < 1 || limit < 0 {
		return nil, ErrInvalid
	}
	e, err := New(shapes, hosts)
	if err != nil {
		return nil, err
	}
	return &Admission{engine: e, queues: make([]list.List, len(shapes)), records: make(map[uint64]*admissionRecord), samples: samples, limit: limit, preserve: preserve}, nil
}
func (a *Admission) remove(r *admissionRecord) {
	shape := r.decision.Job.Shape
	a.queues[shape].Remove(r.elem)
	if a.queues[shape].Len() == 0 {
		a.waitingMask &^= uint64(1) << uint(shape)
	}
	r.elem = nil
	heap.Remove(&a.deadlines, r.heapIndex)
	a.pending--
}
func (a *Admission) advance(now int64) ([]Decision, error) {
	if now < a.now {
		return nil, ErrStale
	}
	a.now = now
	var out []Decision
	for len(a.deadlines) > 0 && a.deadlines[0].deadline <= now {
		r := a.deadlines[0]
		a.remove(r)
		r.decision.State = Overflow
		r.decision.At = r.deadline
		a.stats.Expired++
		out = append(out, r.decision)
	}
	return out, nil
}

// Advance expires waiting work even when no capacity events arrive.
func (a *Admission) Advance(now int64) ([]Decision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.advance(now)
}
func (a *Admission) NextDeadline() (int64, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.deadlines) == 0 {
		return 0, false
	}
	return a.deadlines[0].deadline, true
}

// Submit returns an idempotent decision plus any expirations at now. A job
// may wait until deadline; deadline==now requests immediate admission.
func (a *Admission) Submit(j Job, now, deadline int64) (Decision, []Decision, error) {
	return a.submit(j, now, deadline, nil, 0)
}

// SubmitPreferred uses authorized warm-host hints for the initial placement.
// A waiting job has no eligible hosts when submitted. Its later admission
// uses fresh capacity, not retained (possibly stale) locality hints. Valid
// retry hints cannot change the original decision or extend its deadline.
func (a *Admission) SubmitPreferred(j Job, now, deadline int64, preferred []int, maxPenalty int64) (Decision, []Decision, error) {
	return a.submit(j, now, deadline, preferred, maxPenalty)
}

func (a *Admission) submit(j Job, now, deadline int64, preferred []int, maxPenalty int64) (Decision, []Decision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if j.ID == 0 || j.Shape < 0 || j.Shape >= len(a.queues) {
		return Decision{}, nil, ErrInvalid
	}
	if err := validatePreference(len(a.engine.hosts), preferred, maxPenalty); err != nil {
		return Decision{}, nil, err
	}
	if j.ID <= a.engine.retiredThrough {
		return Decision{}, nil, ErrRetired
	}
	if now < a.now {
		return Decision{}, nil, ErrStale
	}
	if r, ok := a.records[j.ID]; ok && r.decision.Job != j {
		return Decision{}, nil, ErrConflict
	}
	if _, ok := a.records[j.ID]; !ok && deadline < now {
		return Decision{}, nil, ErrInvalid
	}
	out, err := a.advance(now)
	if err != nil {
		return Decision{}, nil, err
	}
	if r, ok := a.records[j.ID]; ok {
		return r.decision, out, nil
	}
	a.stats.Checks++
	r := &admissionRecord{decision: Decision{Job: j, At: now}, deadline: deadline, heapIndex: -1}
	res, err := a.engine.reservePreferredLocked(j, a.samples, a.preserve, false, preferred, maxPenalty)
	if err == nil {
		r.decision.State = Primary
		r.decision.Reservation = res
	} else if !errors.Is(err, ErrNoCapacity) {
		return Decision{}, out, err
	} else {
		a.stats.NegativeChecks++
		if deadline == now || a.pending >= a.limit {
			r.decision.State = Overflow
			if deadline > now {
				a.stats.QueueFull++
			}
		} else {
			r.elem = a.queues[j.Shape].PushBack(r)
			a.waitingMask |= uint64(1) << uint(j.Shape)
			heap.Push(&a.deadlines, r)
			a.pending++
			a.stats.Deferred++
			a.stats.PeakPending = max(a.stats.PeakPending, uint64(a.pending))
		}
	}
	a.stats.Requests++
	a.records[j.ID] = r
	return r.decision, out, nil
}

// drain selects the oldest eligible shape head. Unplaceable shapes do not block
// other shapes. No speculative allocation calls are issued for ineligible work.
func (a *Admission) drain() ([]Decision, error) {
	var out []Decision
	for a.pending > 0 {
		var best *admissionRecord
		// Engine is exclusively owned by Admission, which serializes all changes.
		// Intersect waiting and exactly eligible shapes; never scan blocked shapes.
		mask := a.waitingMask & a.engine.readyShapes
		for mask != 0 {
			i := bits.TrailingZeros64(mask)
			mask &= mask - 1
			a.stats.Checks++
			f := a.queues[i].Front()
			r := f.Value.(*admissionRecord)
			if best == nil || r.decision.At < best.decision.At || r.decision.At == best.decision.At && r.decision.Job.ID < best.decision.Job.ID {
				best = r
			}
		}
		if best == nil {
			break
		}
		res, err := a.engine.reserveLocked(best.decision.Job, a.samples, a.preserve, false)
		if err != nil {
			return out, err
		}
		a.remove(best)
		best.decision.State = Primary
		best.decision.At = a.now
		best.decision.Reservation = res
		out = append(out, best.decision)
	}
	return out, nil
}
func (a *Admission) Release(r Reservation, now int64) ([]Decision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	out, err := a.advance(now)
	if err != nil {
		return nil, err
	}
	ok, err := a.engine.releaseLocked(r)
	if err != nil || !ok {
		return out, err
	}
	next, err := a.drain()
	return append(out, next...), err
}
func (a *Admission) ApplyHost(h Host, now int64) ([]Decision, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	out, err := a.advance(now)
	if err != nil {
		return nil, err
	}
	ok, err := a.engine.applyHostLocked(h)
	if err == nil && !ok {
		a.stats.StaleHostUpdates++
	}
	if err != nil || !ok {
		return out, err
	}
	next, err := a.drain()
	return append(out, next...), err
}

// Lookup reconciles a lost submission or completion response without issuing
// a new placement. The original decision remains stable until explicit retirement.
func (a *Admission) Lookup(id uint64) (Decision, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	r, ok := a.records[id]
	if !ok {
		return Decision{}, false
	}
	return r.decision, true
}
func (a *Admission) Stats() (Stats, AdmissionStats) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.engine.Stats(), a.stats
}
func (a *Admission) Check() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.pending != len(a.deadlines) {
		return ErrConflict
	}
	n := 0
	var mask uint64
	for i := range a.queues {
		if a.queues[i].Len() > 0 {
			mask |= uint64(1) << uint(i)
		}
		for f := a.queues[i].Front(); f != nil; f = f.Next() {
			r := f.Value.(*admissionRecord)
			if a.records[r.decision.Job.ID] != r || r.elem != f || r.decision.State != Waiting || r.decision.Job.Shape != i || r.heapIndex < 0 || r.heapIndex >= len(a.deadlines) || a.deadlines[r.heapIndex] != r {
				return ErrConflict
			}
			n++
		}
	}
	if n != a.pending || mask != a.waitingMask {
		return ErrConflict
	}
	if err := a.engine.Check(); err != nil {
		return err
	}
	var waiting, primary int
	for id, r := range a.records {
		if r.decision.Job.ID != id || id <= a.engine.retiredThrough {
			return ErrConflict
		}
		rec, exists := a.engine.jobs[id]
		switch r.decision.State {
		case Waiting:
			waiting++
			if exists || r.elem == nil {
				return ErrConflict
			}
		case Primary:
			primary++
			if !exists || rec.r != r.decision.Reservation || rec.r.Shape != r.decision.Job.Shape || rec.r.JobID != id || r.elem != nil {
				return ErrConflict
			}
		case Overflow:
			if exists || r.elem != nil {
				return ErrConflict
			}
		default:
			return ErrConflict
		}
	}
	if waiting != a.pending || primary != len(a.engine.jobs) || a.retiredRequests > a.stats.Requests || uint64(len(a.records)) != a.stats.Requests-a.retiredRequests {
		return ErrConflict
	}
	return nil
}
