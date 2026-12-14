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
// Never unlink or replace a live journal; the advisory lock is on its inode.
// Log compaction is not implemented; use this only with bounded log lifetimes.
type Journal struct {
	mu     sync.Mutex
	f      *os.File
	a      *Admission
	failed error
}

var ErrJournalUnavailable = errors.New("admission journal unavailable")

const maxJournalFrame = 256 << 20

type journalConfig struct {
	Format         int
	Shapes         []Shape
	Hosts          []Host
	Samples, Limit int
	Preserve       bool
}

type journalCommand struct {
	Kind          string
	Job           Job
	Reservation   Reservation
	Host          Host
	Now, Deadline int64
	Through       uint64
}

func lockJournal(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
}

// CreateJournal creates a new log; it never overwrites existing state.
func CreateJournal(path string, shapes []Shape, hosts []Host, samples, limit int, preserve bool) (*Journal, error) {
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
	if err = appendJournal(f, journalConfig{1, shapes, hosts, samples, limit, preserve}); err != nil {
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
	return &Journal{f: f, a: a}, nil
}

// OpenJournal recovers a log. Only an incomplete final frame is discarded.
// A complete frame with a bad checksum or malformed header fails closed.
func OpenJournal(path string) (*Journal, error) {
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
	var c journalConfig
	if err = readJournal(f, &c); err != nil {
		return nil, fmt.Errorf("journal config: %w", err)
	}
	if c.Format != 1 {
		return nil, ErrInvalid
	}
	a, err := NewAdmission(c.Shapes, c.Hosts, c.Samples, c.Limit, c.Preserve)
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
		if !op.valid() {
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
	return &Journal{f: f, a: a}, nil
}

func appendJournal(f *os.File, value any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if len(b) == 0 || len(b) > maxJournalFrame {
		return ErrInvalid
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
	if _, err = f.Write(frame); err != nil {
		return err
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
		return true
	}
	return false
}

func (op journalCommand) apply(a *Admission) (Decision, []Decision, error) {
	switch op.Kind {
	case "submit":
		return a.Submit(op.Job, op.Now, op.Deadline)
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

func (j *Journal) execute(op journalCommand) (Decision, []Decision, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.available(); err != nil {
		return Decision{}, nil, err
	}
	if err := appendJournal(j.f, op); err != nil {
		// After a partial write or uncertain sync, never append again in this
		// process. Reopen and reconcile the committed prefix before proceeding.
		j.failed = err
		return Decision{}, nil, j.available()
	}
	return op.apply(j.a)
}

func (j *Journal) Submit(job Job, now, deadline int64) (Decision, []Decision, error) {
	return j.execute(journalCommand{Kind: "submit", Job: job, Now: now, Deadline: deadline})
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
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.f == nil {
		return nil
	}
	err := j.f.Close()
	j.f = nil
	return err
}
