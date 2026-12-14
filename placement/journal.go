//go:build linux || darwin

package placement

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// Journal serializes commands, fsyncs them before applying them, and replays
// commands on restart. It owns the Admission instance and its logical clock.
// It is a single-node log, not replicated consensus or external VM fencing.
// A complete but unacknowledged command may be replayed after a crash. Clients
// must retry with the same identity and reconcile external execution separately.
// Never externally unlink or replace a live journal, or access it by a hard-link
// alias. Compact swaps locked inodes internally. Do not mix older writers.
type Journal struct {
	path    string
	mu      sync.Mutex // serializes disk and authoritative state
	queueMu sync.Mutex
	pending []*journalRequest
	drained chan struct{}
	closing bool
	// The queue is bounded; only one drain goroutine exists at a time.
	f      *os.File
	a      *Admission
	failed error
}

var ErrJournalUnavailable = errors.New("admission journal unavailable")
var ErrJournalBusy = errors.New("admission journal queue full")

const journalBatchSize = 128
const journalQueueLimit = 4096

type journalResult struct {
	decision Decision
	events   []Decision
	err      error
}
type journalRequest struct {
	op   journalCommand
	done chan journalResult
}

const maxJournalFrame = 256 << 20

type journalConfig struct {
	Format         int
	Shapes         []Shape
	Hosts          []Host
	Samples, Limit int
	Preserve       bool
	Image          *admissionImage `json:",omitempty"`
}

type journalCommand struct {
	Kind          string
	Job           Job
	Reservation   Reservation
	Host          Host
	Now, Deadline int64
	Through       uint64
	Preferred     []int `json:",omitempty"`
	MaxPenalty    int64 `json:",omitempty"`
}

func lockJournal(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}

// CreateJournal creates a new log; it never overwrites existing state.
func CreateJournal(path string, shapes []Shape, hosts []Host, samples, limit int, preserve bool) (*Journal, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	a, err := NewAdmission(shapes, hosts, samples, limit, preserve)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
		}
	}()
	if err = lockJournal(f); err != nil {
		return nil, err
	}
	if err = appendJournal(f, journalConfig{Format: 1, Shapes: shapes, Hosts: hosts, Samples: samples, Limit: limit, Preserve: preserve}); err != nil {
		return nil, err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	err = d.Sync()
	d.Close()
	if err != nil {
		return nil, err
	}
	ok = true
	return &Journal{f: f, a: a, path: path}, nil
}

// OpenJournal recovers a log. Only an incomplete final frame is discarded.
// A complete frame with a bad checksum or malformed header fails closed.
func OpenJournal(path string) (*Journal, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			f.Close()
		}
	}()
	if err = lockJournal(f); err != nil {
		return nil, err
	}
	// A racing opener may have opened the old inode just before compaction.
	// After locking it, verify it is still the inode named by the path.
	if err = checkJournalPath(f, path); err != nil {
		return nil, err
	}
	var c journalConfig
	if err = readJournal(f, &c); err != nil {
		return nil, fmt.Errorf("journal config: %w", err)
	}
	var a *Admission
	switch c.Format {
	case 1:
		if c.Image != nil {
			return nil, ErrInvalid
		}
		a, err = NewAdmission(c.Shapes, c.Hosts, c.Samples, c.Limit, c.Preserve)
	case 2:
		if c.Image == nil || len(c.Shapes) != 0 || len(c.Hosts) != 0 || c.Samples != 0 || c.Limit != 0 || c.Preserve {
			return nil, ErrInvalid
		}
		a, err = restoreAdmissionImage(*c.Image)
	default:
		return nil, ErrInvalid
	}
	if err != nil {
		return nil, err
	}
	for {
		off, err := f.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, err
		}
		var op journalCommand
		err = readJournal(f, &op)
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			if err = f.Truncate(off); err != nil {
				return nil, err
			}
			if _, err = f.Seek(off, io.SeekStart); err != nil {
				return nil, err
			}
			if err = f.Sync(); err != nil {
				return nil, err
			}
			break
		}
		if err != nil {
			return nil, err
		}
		if !op.valid() || (op.Kind == "submit_preferred" && validatePreference(len(a.engine.hosts), op.Preferred, op.MaxPenalty) != nil) {
			return nil, ErrInvalid
		}
		// Semantic errors are part of the deterministic command stream (some
		// commands advance time before returning an error). Do not skip them.
		op.apply(a)
	}
	if err = a.Check(); err != nil {
		return nil, err
	}
	ok = true
	return &Journal{f: f, a: a, path: path}, nil
}

func appendJournal(f *os.File, value any) error {
	frame, err := encodeJournal(value)
	if err != nil {
		return err
	}
	return syncJournal(f, frame)
}

func encodeJournal(value any) ([]byte, error) {
	b, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if len(b) == 0 || len(b) > maxJournalFrame {
		return nil, ErrInvalid
	}
	var header [8]byte
	n := uint32(len(b))
	binary.LittleEndian.PutUint32(header[:4], n)
	binary.LittleEndian.PutUint32(header[4:], ^n)
	sum := sha256.Sum256(b)
	frame := make([]byte, 0, len(header)+len(b)+len(sum))
	frame = append(frame, header[:]...)
	frame = append(frame, b...)
	frame = append(frame, sum[:]...)
	return frame, nil
}

func syncJournal(f *os.File, frame []byte) error {
	n, err := f.Write(frame)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	return f.Sync()
}

func readJournal(f *os.File, value any) error {
	var header [8]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		return err
	}
	n := binary.LittleEndian.Uint32(header[:4])
	if n == 0 || n > maxJournalFrame || binary.LittleEndian.Uint32(header[4:]) != ^n {
		return errors.New("invalid journal frame header")
	}
	// Avoid allocating a huge buffer for a truncated or corrupt tail.
	pos, err := f.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if st.Size()-pos < int64(n)+sha256.Size {
		return io.ErrUnexpectedEOF
	}
	b := make([]byte, int(n))
	if _, err = io.ReadFull(f, b); err != nil {
		return err
	}
	var sum [sha256.Size]byte
	if _, err = io.ReadFull(f, sum[:]); err != nil {
		return err
	}
	if sha256.Sum256(b) != sum {
		return errors.New("journal checksum mismatch")
	}
	if err := decodeStrict(b, value); err != nil {
		return fmt.Errorf("invalid journal payload: %v", err)
	}
	return nil
}

func (op journalCommand) valid() bool {
	switch op.Kind {
	case "submit", "release", "host", "advance", "retire":
		return len(op.Preferred) == 0 && op.MaxPenalty == 0
	case "submit_preferred":
		return len(op.Preferred) <= 64 && op.MaxPenalty >= 0 && op.MaxPenalty <= 2048
	}
	return false
}

func (op journalCommand) apply(a *Admission) (Decision, []Decision, error) {
	switch op.Kind {
	case "submit":
		return a.Submit(op.Job, op.Now, op.Deadline)
	case "submit_preferred":
		return a.SubmitPreferred(op.Job, op.Now, op.Deadline, op.Preferred, op.MaxPenalty)
	case "release":
		d, e := a.Release(op.Reservation, op.Now)
		return Decision{}, d, e
	case "host":
		d, e := a.ApplyHost(op.Host, op.Now)
		return Decision{}, d, e
	case "advance":
		d, e := a.Advance(op.Now)
		return Decision{}, d, e
	case "retire":
		return Decision{}, nil, a.RetireThrough(op.Through)
	default:
		return Decision{}, nil, ErrInvalid
	}
}

func (j *Journal) available() error {
	if j.f == nil {
		return ErrJournalUnavailable
	}
	if j.failed != nil {
		return fmt.Errorf("%w: %v", ErrJournalUnavailable, j.failed)
	}
	return nil
}

// execute queues a command before any mutation. Concurrent callers share a
// single sync; each receives its own result in journal order. A saturated
// queue returns ErrJournalBusy before accepting the command, so retry is safe.
func (j *Journal) execute(op journalCommand) (Decision, []Decision, error) {
	r := &journalRequest{op: op, done: make(chan journalResult, 1)}
	j.queueMu.Lock()
	if j.closing {
		j.queueMu.Unlock()
		return Decision{}, nil, ErrJournalUnavailable
	}
	if len(j.pending) >= journalQueueLimit {
		j.queueMu.Unlock()
		return Decision{}, nil, ErrJournalBusy
	}
	j.pending = append(j.pending, r)
	if j.drained == nil {
		j.drained = make(chan struct{})
		go j.drainJournal()
	}
	j.queueMu.Unlock()
	v := <-r.done
	return v.decision, v.events, v.err
}

func (j *Journal) drainJournal() {
	var batch [journalBatchSize]*journalRequest
	for {
		j.queueMu.Lock()
		n := min(len(j.pending), len(batch))
		if n == 0 {
			close(j.drained)
			j.drained = nil
			j.queueMu.Unlock()
			return
		}
		copy(batch[:n], j.pending[:n])
		clear(j.pending[:n])
		j.pending = j.pending[n:]
		if len(j.pending) == 0 {
			j.pending = nil
		}
		j.queueMu.Unlock()
		j.commitJournalBatch(batch[:n])
		clear(batch[:n])
	}
}

// The frames are individually checksummed and remain backward compatible with
// old logs. A crash can retain a prefix of an unacknowledged batch. No success
// is returned until the whole batch has been synced and its command applied.
func (j *Journal) commitJournalBatch(batch []*journalRequest) {
	j.mu.Lock()
	defer j.mu.Unlock()
	err := j.available()
	if err == nil {
		var frames []byte
		for _, r := range batch {
			frame, e := encodeJournal(r.op)
			if e != nil {
				err = e
				break
			}
			frames = append(frames, frame...)
		}
		if err == nil {
			err = syncJournal(j.f, frames)
		}
		if err != nil {
			// No further writes after uncertain persistence. Reopen to
			// reconcile any complete frames before accepting new commands.
			j.failed = err
			err = j.available()
		}
	}
	for _, r := range batch {
		if err != nil {
			r.done <- journalResult{err: err}
			continue
		}
		d, events, e := r.op.apply(j.a)
		r.done <- journalResult{d, events, e}
	}
}

func (j *Journal) Submit(job Job, now, deadline int64) (Decision, []Decision, error) {
	return j.execute(journalCommand{Kind: "submit", Job: job, Now: now, Deadline: deadline})
}

// SubmitPreferred journals the bounded advisory hints alongside the command,
// so replay produces the same reservation even if cache contents have changed.
// No repository names, cache keys or contents are accepted by this interface.
func (j *Journal) SubmitPreferred(job Job, now, deadline int64, preferred []int, maxPenalty int64) (Decision, []Decision, error) {
	// Host count is immutable over the lifetime of the journal.
	if j.a == nil {
		return Decision{}, nil, ErrJournalUnavailable
	}
	if err := validatePreference(len(j.a.engine.hosts), preferred, maxPenalty); err != nil {
		return Decision{}, nil, err
	}
	if len(preferred) == 0 {
		return j.Submit(job, now, deadline)
	}
	return j.execute(journalCommand{Kind: "submit_preferred", Job: job, Now: now, Deadline: deadline, Preferred: append([]int(nil), preferred...), MaxPenalty: maxPenalty})
}

func (j *Journal) Release(r Reservation, now int64) ([]Decision, error) {
	_, d, e := j.execute(journalCommand{Kind: "release", Reservation: r, Now: now})
	return d, e
}
func (j *Journal) ApplyHost(h Host, now int64) ([]Decision, error) {
	_, d, e := j.execute(journalCommand{Kind: "host", Host: h, Now: now})
	return d, e
}
func (j *Journal) Advance(now int64) ([]Decision, error) {
	_, d, e := j.execute(journalCommand{Kind: "advance", Now: now})
	return d, e
}
func (j *Journal) RetireThrough(id uint64) error {
	_, _, e := j.execute(journalCommand{Kind: "retire", Through: id})
	return e
}
func (j *Journal) Lookup(id uint64) (Decision, bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.available(); err != nil {
		return Decision{}, false, err
	}
	d, ok := j.a.Lookup(id)
	return d, ok, nil
}
func (j *Journal) NextDeadline() (int64, bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.available(); err != nil {
		return 0, false, err
	}
	d, ok := j.a.NextDeadline()
	return d, ok, nil
}
func (j *Journal) Check() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.available(); err != nil {
		return err
	}
	return j.a.Check()
}
func (j *Journal) Close() error {
	j.queueMu.Lock()
	j.closing = true
	drained := j.drained
	j.queueMu.Unlock()
	if drained != nil {
		<-drained
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f == nil {
		return nil
	}
	err := j.f.Close()
	j.f = nil
	return err
}
