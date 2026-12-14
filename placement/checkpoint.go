package placement

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// A checkpoint is a consistent point-in-time image, not a write-ahead log.
// Operations after it must be replayed from the authoritative allocation ledger.
// Restoring an old checkpoint into a live stream without reconciliation is unsafe.
type checkpointHost struct {
	Host     Host
	Revision uint64
}
type checkpointRecord struct {
	Reservation Reservation
	Done        bool
}
type checkpoint struct {
	Format           int
	Shapes           []Shape
	Hosts            []checkpointHost
	Records          []checkpointRecord
	Token            uint64
	RetiredThrough   uint64
	RetiredCompleted int
	Stats            Stats
	Cursor           []int
}
type envelope struct {
	Payload json.RawMessage
	SHA256  [32]byte
}

func (e *Engine) Checkpoint(path string) error {
	e.checkpointMu.Lock()
	defer e.checkpointMu.Unlock()
	e.mu.Lock()
	c := e.snapshotLocked()
	e.mu.Unlock()
	return writeSnapshot(path, c)
}

func (e *Engine) snapshotLocked() checkpoint {
	c := checkpoint{Format: 2, RetiredThrough: e.retiredThrough, RetiredCompleted: e.retiredCompleted, Shapes: append([]Shape(nil), e.shapes...), Hosts: make([]checkpointHost, len(e.hosts)), Records: make([]checkpointRecord, 0, len(e.jobs)), Token: e.token, Stats: e.stats, Cursor: append([]int(nil), e.cursor...)}
	for i, h := range e.hosts {
		c.Hosts[i] = checkpointHost{h.Host, h.revision}
	}
	for _, r := range e.jobs {
		c.Records = append(c.Records, checkpointRecord{r.r, r.done})
	}
	return c
}

func writeSnapshot(path string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	b, err := json.Marshal(envelope{payload, sha256.Sum256(payload)})
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".runner-checkpoint-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	defer f.Close()
	if _, err = f.Write(b); err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
func decodeStrict(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.New("trailing checkpoint data")
	}
	return nil
}
func readSnapshot(path string, value any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var env envelope
	if err = decodeStrict(b, &env); err != nil {
		return err
	}
	if sha256.Sum256(env.Payload) != env.SHA256 {
		return errors.New("checkpoint checksum mismatch")
	}
	return decodeStrict(env.Payload, value)
}

func Restore(path string) (*Engine, error) {
	var c checkpoint
	if err := readSnapshot(path, &c); err != nil {
		return nil, err
	}
	return restoreEngine(c)
}

func restoreEngine(c checkpoint) (*Engine, error) {
	if (c.Format != 1 && c.Format != 2) || len(c.Cursor) != len(c.Shapes) || (c.Format == 1 && (c.RetiredThrough != 0 || c.RetiredCompleted != 0)) || c.RetiredCompleted < 0 || c.RetiredCompleted > c.Stats.Completed || (c.RetiredThrough == 0 && c.RetiredCompleted != 0) {
		return nil, ErrInvalid
	}
	hosts := make([]Host, len(c.Hosts))
	for i, h := range c.Hosts {
		hosts[i] = h.Host
		if h.Revision == 0 {
			return nil, ErrInvalid
		}
	}
	e, err := New(c.Shapes, hosts)
	if err != nil {
		return nil, err
	}
	tokens := make(map[uint64]struct{}, len(c.Records))
	for _, rec := range c.Records {
		r := rec.Reservation
		if r.JobID <= c.RetiredThrough || r.Token == 0 || r.Token > c.Token || r.Shape < 0 || r.Shape >= len(e.shapes) || r.HostID < 0 || r.HostID >= len(e.hosts) {
			return nil, ErrInvalid
		}
		if _, ok := e.jobs[r.JobID]; ok {
			return nil, ErrConflict
		}
		if _, ok := tokens[r.Token]; ok {
			return nil, ErrConflict
		}
		tokens[r.Token] = struct{}{}
		h := &e.hosts[r.HostID]
		s := e.shapes[r.Shape]
		if h.Class != s.Class {
			return nil, ErrConflict
		}
		if !rec.Done {
			if !h.Total.sub(h.used).fits(s.Need) {
				return nil, ErrConflict
			}
			h.used = h.used.add(s.Need)
			h.allocations++
		}
		e.jobs[r.JobID] = record{r, rec.Done}
	}
	for i, h := range c.Hosts {
		e.refresh(i)
		e.hosts[i].revision = h.Revision
	}
	for i, v := range c.Cursor {
		if v < 0 || v >= len(e.hosts) {
			return nil, ErrInvalid
		}
		e.cursor[i] = v
	}
	e.stats = c.Stats
	e.token = c.Token
	e.retiredThrough = c.RetiredThrough
	e.retiredCompleted = c.RetiredCompleted
	if e.stats.Hosts != len(e.hosts) || e.stats.Misses > e.stats.Attempts || e.stats.Active < 0 || e.stats.Completed < 0 || uint64(e.stats.Active)+uint64(e.stats.Completed) > e.stats.Attempts-e.stats.Misses {
		return nil, ErrInvalid
	}
	if err = e.Check(); err != nil {
		return nil, err
	}
	return e, nil
}
