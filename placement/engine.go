// Package placement implements a single-process, versioned capacity index.
// It is an advisory/experimental allocator, not a replacement for Nomad.
package placement

import (
	"errors"
	"fmt"
	"math/bits"
	"sync"
)

type Resources struct{ CPU, RAM int }

func (r Resources) fits(q Resources) bool     { return r.CPU >= q.CPU && r.RAM >= q.RAM }
func (r Resources) add(q Resources) Resources { return Resources{r.CPU + q.CPU, r.RAM + q.RAM} }
func (r Resources) sub(q Resources) Resources { return Resources{r.CPU - q.CPU, r.RAM - q.RAM} }
func (r Resources) valid() bool               { return r.CPU > 0 && r.RAM > 0 && r.CPU <= 1<<20 && r.RAM <= 1<<20 }

type Shape struct {
	Need  Resources
	Class uint16
}

// Class represents an exact, externally validated placement compatibility group.
type Host struct {
	ID      int
	Total   Resources
	Class   uint16
	Online  bool
	Version uint64
}
type Job struct {
	ID    uint64
	Shape int
}
type Reservation struct {
	JobID, Token  uint64
	HostID, Shape int
}
type hostState struct {
	Host
	used        Resources
	allocations int
	revision    uint64
}
type record struct {
	r    Reservation
	done bool
}
type Stats struct {
	Active, Completed, Hosts int
	Attempts, Misses         uint64
}

var (
	ErrInvalid    = errors.New("invalid input")
	ErrConflict   = errors.New("conflicting job identity")
	ErrNoCapacity = errors.New("no eligible capacity")
	ErrFinished   = errors.New("job already completed")
	ErrStale      = errors.New("stale reservation")
	ErrRetired    = errors.New("job identity retired")
)

type Engine struct {
	mu           sync.Mutex
	checkpointMu sync.Mutex
	shapes       []Shape
	classShapes  map[uint16]uint64
	readyShapes  uint64
	hosts        []hostState
	// One bit per eligible host for each configured shape. Updated under the
	// same lock as resource accounting, so a negative answer is exact locally.
	masks                             [][]uint64
	nonempty                          [][]uint64
	linearScan                        bool // reference iterator for controlled benchmarks
	counts                            []int
	availabilityRevision              []uint64
	availabilityChanged               []uint64
	availabilitySequence              uint64
	pressureSequence                  uint64
	pressureRevision, pressureChanged []uint64
	cursor                            []int
	jobs                              map[uint64]record
	token                             uint64
	retiredThrough                    uint64
	retiredCompleted                  int
	stats                             Stats
}

func New(shapes []Shape, hosts []Host) (*Engine, error) {
	if len(shapes) == 0 || len(shapes) > 64 || len(hosts) == 0 {
		return nil, ErrInvalid
	}
	e := &Engine{classShapes: make(map[uint16]uint64), shapes: append([]Shape(nil), shapes...), hosts: make([]hostState, len(hosts)), masks: make([][]uint64, len(shapes)), nonempty: make([][]uint64, len(shapes)), counts: make([]int, len(shapes)), availabilityRevision: make([]uint64, len(shapes)), availabilityChanged: make([]uint64, len(shapes)), availabilitySequence: 1, cursor: make([]int, len(shapes)), jobs: make(map[uint64]record)}
	for i, s := range shapes {
		if !s.Need.valid() {
			return nil, ErrInvalid
		}
		e.classShapes[s.Class] |= uint64(1) << uint(i)
		e.availabilityRevision[i] = 1
		e.availabilityChanged[i] = 1
		e.masks[i] = make([]uint64, (len(hosts)+63)/64)
		e.nonempty[i] = make([]uint64, (len(e.masks[i])+63)/64)
	}
	for i, h := range hosts {
		if h.ID != i || !h.Total.valid() || h.Version == 0 {
			return nil, ErrInvalid
		}
		e.hosts[i] = hostState{Host: h}
		e.refresh(i)
	}
	e.stats.Hosts = len(hosts)
	return e, nil
}
func (e *Engine) eligible(h hostState, s Shape) bool {
	return h.Online && h.Class == s.Class && h.Total.sub(h.used).fits(s.Need)
}
func (e *Engine) refresh(id int) {
	e.hosts[id].revision++
	h := e.hosts[id]
	w, b := id/64, uint64(1)<<uint(id%64)
	for remaining := e.classShapes[h.Class]; remaining != 0; remaining &= remaining - 1 {
		i := bits.TrailingZeros64(remaining)
		s := e.shapes[i]
		old := e.masks[i][w]&b != 0
		next := e.eligible(h, s)
		if old == next {
			continue
		}
		before := e.counts[i] > 0
		oldBucket := 0
		if e.pressureRevision != nil {
			oldBucket = headroom(e.counts[i])
		}
		wasNonempty := e.masks[i][w] != 0
		if next {
			e.masks[i][w] |= b
			e.counts[i]++
		} else {
			e.masks[i][w] &^= b
			e.counts[i]--
		}
		if wasNonempty != (e.masks[i][w] != 0) {
			bit := uint64(1) << uint(w%64)
			if wasNonempty {
				e.nonempty[i][w/64] &^= bit
			} else {
				e.nonempty[i][w/64] |= bit
			}
		}
		if e.pressureRevision != nil && oldBucket != headroom(e.counts[i]) {
			e.pressureSequence++
			e.pressureRevision[i]++
			e.pressureChanged[i] = e.pressureSequence
		}
		if before != (e.counts[i] > 0) {
			e.readyShapes ^= uint64(1) << uint(i)
			e.availabilityRevision[i]++
			e.availabilitySequence++
			e.availabilityChanged[i] = e.availabilitySequence
		}
	}
}

// ApplyHost is an absolute capacity/health update, not a free-capacity delta.
// Old or duplicated revisions are ignored; existing reservations are retained
// when a host drains. Resizing below committed resources is rejected.
func (e *Engine) ApplyHost(h Host) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.applyHostLocked(h)
}

func (e *Engine) applyHostLocked(h Host) (bool, error) {
	if h.ID < 0 || h.ID >= len(e.hosts) || h.Version == 0 || !h.Total.valid() {
		return false, ErrInvalid
	}
	old := &e.hosts[h.ID]
	if h.Version <= old.Version {
		return false, nil
	}
	if h.Class != old.Class || !h.Total.fits(old.used) {
		return false, ErrConflict
	}
	old.Host = h
	e.refresh(h.ID)
	return true, nil
}
func (e *Engine) Feasible(shape int) (int, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if shape < 0 || shape >= len(e.shapes) {
		return 0, ErrInvalid
	}
	return e.counts[shape], nil
}

// Reserve is linearizable within this engine. A retry of a live job gets the
// same token. Finished IDs cannot be reused. RetireThrough may reclaim
// tombstones using an externally established, monotonic job-ID watermark.
func (e *Engine) Reserve(j Job, samples int, preserve bool) (Reservation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.reserveLocked(j, samples, preserve, true)
}

// TryReserve performs an authoritative eligibility check and reservation in one
// critical section. A negative answer does not issue a placement attempt.
func (e *Engine) TryReserve(j Job, samples int, preserve bool) (Reservation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.reserveLocked(j, samples, preserve, false)
}

func (e *Engine) reserveLocked(j Job, samples int, preserve, countMiss bool) (Reservation, error) {
	return e.reservePreferredLocked(j, samples, preserve, countMiss, nil, 0)
}

// ReservePreferred accepts at most 64 advisory warm-host candidates. The caller
// must obtain these from its own authorized cache namespace. Hints never grant
// capacity: eligibility and reservation are checked under the same engine lock.
// maxPenalty bounds the extra normalized fragmentation score (0..2048).
// When preserve is set a hint cannot eliminate more larger CPU shapes than the
// baseline selection. Cache contents are neither read nor exposed by this API.
// Hints are advisory, not part of job identity; retries return the same token.
func (e *Engine) ReservePreferred(j Job, samples int, preserve bool, preferred []int, maxPenalty int64) (Reservation, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := validatePreference(len(e.hosts), preferred, maxPenalty); err != nil {
		return Reservation{}, err
	}
	return e.reservePreferredLocked(j, samples, preserve, true, preferred, maxPenalty)
}

// A single validation rule for every placement entry point, including replay.
func validatePreference(hostCount int, preferred []int, maxPenalty int64) error {
	if len(preferred) > 64 || maxPenalty < 0 || maxPenalty > 2048 {
		return ErrInvalid
	}
	for _, id := range preferred {
		if id < 0 || id >= hostCount {
			return ErrInvalid
		}
	}
	return nil
}

func (e *Engine) reservePreferredLocked(j Job, samples int, preserve, countMiss bool, preferred []int, maxPenalty int64) (Reservation, error) {
	if j.ID == 0 || j.Shape < 0 || j.Shape >= len(e.shapes) || samples < 1 {
		return Reservation{}, ErrInvalid
	}
	if j.ID <= e.retiredThrough {
		return Reservation{}, ErrRetired
	}
	if r, ok := e.jobs[j.ID]; ok {
		if r.r.Shape != j.Shape {
			return Reservation{}, ErrConflict
		}
		if r.done {
			return Reservation{}, ErrFinished
		}
		return r.r, nil
	}
	if e.counts[j.Shape] == 0 {
		if countMiss {
			e.stats.Attempts++
			e.stats.Misses++
		}
		return Reservation{}, ErrNoCapacity
	}
	e.stats.Attempts++
	best := e.choose(j.Shape, samples, preserve)
	if best < 0 {
		panic("capacity index invariant violated")
	}
	if len(preferred) > 0 {
		best = e.prefer(j.Shape, best, preserve, preferred, maxPenalty)
	}
	if e.token == ^uint64(0) {
		return Reservation{}, ErrConflict
	}
	e.token++
	r := Reservation{j.ID, e.token, best, j.Shape}
	h := &e.hosts[best]
	h.used = h.used.add(e.shapes[j.Shape].Need)
	h.allocations++
	e.refresh(best)
	e.jobs[j.ID] = record{r: r}
	e.stats.Active++
	return r, nil
}

// Sample feasible hosts from a rotating position in the bitset; no random
// full-fleet scan. Score uses normalized residual capacity, with an optional
// penalty for eliminating the ability to place larger configured shapes.
func (e *Engine) choose(shape, samples int, preserve bool) int {
	mask := e.masks[shape]
	n := len(e.hosts)
	start := e.cursor[shape]
	best := -1
	var score int64
	seen := 0
	need := e.shapes[shape].Need
	classMask := e.classShapes[e.shapes[shape].Class]
	useSummary := !e.linearScan && e.counts[shape] <= n/128
	visit := func(id int) {
		v, _ := placementScore(e.hosts[id], need, classMask, e.shapes, preserve)
		if best < 0 || v < score {
			best, score = id, v
		}
		seen++
	}
	// Two ranges, [start,n) and [0,start), with exact bounds in partial words.
	for pass := 0; pass < 2 && seen < samples; pass++ {
		lo, hi := start, n
		if pass == 1 {
			lo, hi = 0, start
		}
		for w := lo / 64; w < len(mask) && w*64 < hi && seen < samples; w++ {
			if useSummary && mask[w] == 0 {
				w = nextNonempty(e.nonempty[shape], w)
				if w >= len(mask) || w*64 >= hi {
					break
				}
			}
			v := mask[w]
			if w == lo/64 {
				v &= ^uint64(0) << uint(lo%64)
			}
			if hi%64 != 0 && w == hi/64 {
				v &= (uint64(1) << uint(hi%64)) - 1
			}
			for v != 0 && seen < samples {
				b := bits.TrailingZeros64(v)
				visit(w*64 + b)
				v &= v - 1
			}
		}
	}
	if best >= 0 {
		e.cursor[shape] = (best + 1) % n
	}
	return best
}

// placementScore uses the existing binpack and larger-CPU-shape heuristic.
func placementScore(h hostState, need Resources, classMask uint64, shapes []Shape, preserve bool) (int64, int) {
	before := h.Total.sub(h.used)
	after := before.sub(need)
	v := int64(after.CPU)*1024/int64(h.Total.CPU) + int64(after.RAM)*1024/int64(h.Total.RAM)
	lost := 0
	if preserve {
		for remaining := classMask; remaining != 0; remaining &= remaining - 1 {
			s := shapes[bits.TrailingZeros64(remaining)]
			if s.Need.CPU > need.CPU && before.fits(s.Need) && !after.fits(s.Need) {
				lost++
			}
		}
	}
	return v + 256*int64(lost), lost
}

func (e *Engine) prefer(shape, baseline int, preserve bool, candidates []int, slack int64) int {
	s := e.shapes[shape]
	classMask := e.classShapes[s.Class]
	baseScore, baseLost := placementScore(e.hosts[baseline], s.Need, classMask, e.shapes, preserve)
	best := -1
	var score int64
	for _, id := range candidates {
		if e.masks[shape][id/64]&(uint64(1)<<uint(id%64)) == 0 {
			continue
		}
		v, lost := placementScore(e.hosts[id], s.Need, classMask, e.shapes, preserve)
		if lost > baseLost || v > baseScore+slack {
			continue
		}
		if best < 0 || v < score {
			best, score = id, v
		}
	}
	if best < 0 {
		return baseline
	}
	e.cursor[shape] = (best + 1) % len(e.hosts)
	return best
}

// Release accepts only the original reservation token and is idempotent.
// A delayed release can never free a different reservation.
func (e *Engine) Release(r Reservation) (bool, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.releaseLocked(r)
}

func (e *Engine) releaseLocked(r Reservation) (bool, error) {
	if r.JobID != 0 && r.JobID <= e.retiredThrough {
		return false, ErrRetired
	}
	rec, ok := e.jobs[r.JobID]
	if !ok || rec.r != r {
		return false, ErrStale
	}
	if rec.done {
		return false, nil
	}
	h := &e.hosts[r.HostID]
	h.used = h.used.sub(e.shapes[r.Shape].Need)
	h.allocations--
	e.refresh(r.HostID)
	rec.done = true
	e.jobs[r.JobID] = rec
	e.stats.Active--
	e.stats.Completed++
	return true, nil
}
func (e *Engine) Stats() Stats { e.mu.Lock(); defer e.mu.Unlock(); return e.stats }

// Check is deliberately expensive and independent of the fast path. It checks
// the ledger, physical resource bounds and every bit of the capacity index.
func (e *Engine) Check() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	used := make([]Resources, len(e.hosts))
	counts := make([]int, len(e.hosts))
	active, done := 0, 0
	for id, v := range e.jobs {
		if id <= e.retiredThrough {
			return errors.New("retired identity retained")
		}
		if v.done {
			done++
			continue
		}
		active++
		used[v.r.HostID] = used[v.r.HostID].add(e.shapes[v.r.Shape].Need)
		counts[v.r.HostID]++
	}
	if active != e.stats.Active || e.retiredCompleted < 0 || e.retiredCompleted > e.stats.Completed || done != e.stats.Completed-e.retiredCompleted {
		return errors.New("ledger count mismatch")
	}
	for i, h := range e.hosts {
		if used[i] != h.used || counts[i] != h.allocations || !h.Total.fits(h.used) || h.used.CPU < 0 || h.used.RAM < 0 {
			return fmt.Errorf("host %d accounting mismatch", i)
		}
	}
	var ready uint64
	for s, shape := range e.shapes {
		n := 0
		for i, h := range e.hosts {
			actual := e.masks[s][i/64]&(uint64(1)<<uint(i%64)) != 0
			expected := e.eligible(h, shape)
			if actual != expected {
				return fmt.Errorf("host %d shape %d index mismatch", i, s)
			}
			if actual {
				n++
			}
		}
		for w, v := range e.masks[s] {
			if (v != 0) != (e.nonempty[s][w/64]&(uint64(1)<<uint(w%64)) != 0) {
				return fmt.Errorf("shape %d word %d summary mismatch", s, w)
			}
		}
		if n != e.counts[s] {
			return errors.New("index count mismatch")
		}
		if n > 0 {
			ready |= uint64(1) << uint(s)
		}
	}
	if ready != e.readyShapes {
		return errors.New("ready shape mask mismatch")
	}
	return nil
}

// nextNonempty skips runs of empty eligibility words without changing cursor order.
func nextNonempty(summary []uint64, start int) int {
	for i := start / 64; i < len(summary); i++ {
		v := summary[i]
		if i == start/64 {
			v &= ^uint64(0) << uint(start%64)
		}
		if v != 0 {
			return i*64 + bits.TrailingZeros64(v)
		}
	}
	return len(summary) * 64
}
