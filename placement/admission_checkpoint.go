package placement

import (
	"container/heap"
	"container/list"
)

type admissionImage struct {
	Format          int
	Engine          checkpoint
	Samples, Limit  int
	Preserve        bool
	Now             int64
	Stats           AdmissionStats
	RetiredRequests uint64
	Records         []admissionImageRecord
	WaitingOrder    []uint64
}
type admissionImageRecord struct {
	Decision Decision
	Deadline int64
}

// Checkpoint writes a consistent admission image, including pending deadlines,
// stable overflow decisions and retirement fences. It is not a WAL: reconcile
// all decisions issued after this snapshot before resuming external execution.
// Use the same logical clock domain on restore. Never restore an older image
// over live state. Concurrent checkpoints serialize their publication.
func (a *Admission) Checkpoint(path string) error {
	a.checkpointMu.Lock()
	defer a.checkpointMu.Unlock()
	return writeSnapshot(path, a.snapshot())
}

func (a *Admission) snapshot() admissionImage {
	a.mu.Lock()
	defer a.mu.Unlock()
	c := admissionImage{Format: 1, Engine: a.engine.snapshotLocked(), Samples: a.samples, Limit: a.limit, Preserve: a.preserve, Now: a.now, Stats: a.stats, RetiredRequests: a.retiredRequests, Records: make([]admissionImageRecord, 0, len(a.records)), WaitingOrder: make([]uint64, 0, a.pending)}
	for _, r := range a.records {
		c.Records = append(c.Records, admissionImageRecord{r.decision, r.deadline})
	}
	for i := range a.queues {
		for f := a.queues[i].Front(); f != nil; f = f.Next() {
			c.WaitingOrder = append(c.WaitingOrder, f.Value.(*admissionRecord).decision.Job.ID)
		}
	}
	return c
}

// RestoreAdmission reconstructs the exact waiting order, reservations and
// retry decisions. Expired jobs are handled by Advance, not silently dropped.
func RestoreAdmission(path string) (*Admission, error) {
	var c admissionImage
	if err := readSnapshot(path, &c); err != nil {
		return nil, err
	}
	return restoreAdmissionImage(c)
}

func restoreAdmissionImage(c admissionImage) (*Admission, error) {
	if c.Format != 1 || c.Samples < 1 || c.Limit < 0 || c.Now < 0 || len(c.WaitingOrder) > c.Limit || c.Stats.PeakPending < uint64(len(c.WaitingOrder)) {
		return nil, ErrInvalid
	}
	e, err := restoreEngine(c.Engine)
	if err != nil {
		return nil, err
	}
	a := &Admission{engine: e, queues: make([]list.List, len(e.shapes)), records: make(map[uint64]*admissionRecord, len(c.Records)), samples: c.Samples, limit: c.Limit, preserve: c.Preserve, now: c.Now, stats: c.Stats, retiredRequests: c.RetiredRequests}
	for _, v := range c.Records {
		d := v.Decision
		id := d.Job.ID
		if id <= e.retiredThrough || d.Job.Shape < 0 || d.Job.Shape >= len(e.shapes) || d.At < 0 || d.At > c.Now || v.Deadline < d.At || (d.State != Primary && d.Reservation != (Reservation{})) || (d.State == Waiting && v.Deadline <= c.Now) {
			return nil, ErrInvalid
		}
		if _, ok := a.records[id]; ok {
			return nil, ErrConflict
		}
		a.records[id] = &admissionRecord{decision: d, deadline: v.Deadline, heapIndex: -1}
	}
	for _, id := range c.WaitingOrder {
		r, ok := a.records[id]
		if !ok || r.decision.State != Waiting || r.elem != nil {
			return nil, ErrConflict
		}
		s := r.decision.Job.Shape
		q := &a.queues[s]
		if tail := q.Back(); tail != nil && tail.Value.(*admissionRecord).decision.At > r.decision.At {
			return nil, ErrConflict
		}
		r.elem = q.PushBack(r)
		a.waitingMask |= uint64(1) << uint(s)
		heap.Push(&a.deadlines, r)
		a.pending++
	}
	if err := a.Check(); err != nil {
		return nil, err
	}
	return a, nil
}
