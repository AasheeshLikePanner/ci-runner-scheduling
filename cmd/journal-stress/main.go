//go:build linux || darwin

// journal-stress measures disk-backed admission, not VM executions.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AasheeshLikePanner/ci-runner-scheduling/placement"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func main() {
	jobs := flag.Int("jobs", 100000, "unique jobs")
	hosts := flag.Int("hosts", 10000, "modeled hosts")
	workers := flag.Int("workers", 64, "concurrent clients")
	batch := flag.Int("batch", 10000, "fully finalized ID prefix per compaction")
	preferred := flag.Bool("preferred", false, "exercise durable bounded locality hints (not actual cache hits)")
	flag.Parse()
	if *jobs < 1 || *hosts < 1 || *workers < 1 || *workers > 1024 || *batch < 1 {
		panic("invalid flags")
	}
	dir, e := os.MkdirTemp("", "journal-stress-")
	must(e)
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "journal")
	hs := make([]placement.Host, *hosts)
	for i := range hs {
		hs[i] = placement.Host{ID: i, Total: placement.Resources{CPU: 32, RAM: 64}, Online: true, Version: 1}
	}
	shapes := []placement.Shape{{Need: placement.Resources{CPU: 2, RAM: 4}}, {Need: placement.Resources{CPU: 8, RAM: 16}}, {Need: placement.Resources{CPU: 32, RAM: 64}}}
	j, e := placement.CreateJournal(path, shapes, hs, 16, 0, false)
	must(e)
	defer func() { j.Close() }()
	latency := make([]int64, *jobs)
	var primary, overflow, stale atomic.Uint64
	var peak, compacted int64
	var maxPause time.Duration
	start := time.Now()
	for low := 0; low < *jobs; {
		hi := min(low+*batch, *jobs)
		var next atomic.Uint64
		next.Store(uint64(low))
		var wg sync.WaitGroup
		for w := 0; w < *workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					id := next.Add(1)
					if id > uint64(hi) {
						return
					}
					job := placement.Job{ID: id, Shape: int(id % uint64(len(shapes)))}
					t := time.Now()
					var d placement.Decision
					var events []placement.Decision
					var e error
					if *preferred {
						// Synthetic locality candidates exercise the same durable path
						// used by callers with real, authorized cache metadata.
						hint := [1]int{int(id % uint64(*hosts))}
						d, events, e = j.SubmitPreferred(job, 0, 0, hint[:], 256)
					} else {
						d, events, e = j.Submit(job, 0, 0)
					}
					must(e)
					latency[id-1] = time.Since(t).Nanoseconds()
					if len(events) != 0 {
						panic("unexpected events")
					}
					retry, _, e := j.Submit(job, 0, 0)
					must(e)
					if retry != d {
						panic("retry diverged")
					}
					if d.State == placement.Primary {
						_, e = j.Release(d.Reservation, 0)
						must(e)
						primary.Add(1)
					} else if d.State == placement.Overflow {
						overflow.Add(1)
					} else {
						panic("waiting")
					}
				}
			}()
		}
		wg.Wait()
		st, e := os.Stat(path)
		must(e)
		peak = max(peak, st.Size())
		t := time.Now()
		must(j.RetireThrough(uint64(hi)))
		must(j.Compact())
		maxPause = max(maxPause, time.Since(t))
		st, e = os.Stat(path)
		must(e)
		compacted = st.Size()
		_, _, e = j.Submit(placement.Job{ID: uint64(hi), Shape: 0}, 0, 0)
		if !errors.Is(e, placement.ErrRetired) {
			panic("retired ID accepted")
		}
		stale.Add(1)
		low = hi
	}
	elapsed := time.Since(start)
	must(j.Check())
	must(j.Close())
	t := time.Now()
	j, e = placement.OpenJournal(path)
	must(e)
	reopen := time.Since(t)
	must(j.Check())
	_, _, e = j.Submit(placement.Job{ID: uint64(*jobs), Shape: 0}, 0, 0)
	if !errors.Is(e, placement.ErrRetired) {
		panic("recovered fence missing")
	}
	if primary.Load()+overflow.Load() != uint64(*jobs) {
		panic("ledger mismatch")
	}
	sort.Slice(latency, func(i, k int) bool { return latency[i] < latency[k] })
	p := func(q float64) float64 { return float64(latency[int(float64(len(latency)-1)*q)]) / 1000 }
	must(json.NewEncoder(os.Stdout).Encode(map[string]any{"jobs": *jobs, "preferred": *preferred, "workers": *workers, "hosts": *hosts, "batch": *batch, "gomaxprocs": runtime.GOMAXPROCS(0), "primary": primary.Load(), "overflow": overflow.Load(), "logical_jobs_per_second": float64(*jobs) / elapsed.Seconds(), "wall_seconds": elapsed.Seconds(), "p50_submit_us": p(.5), "p95_submit_us": p(.95), "p99_submit_us": p(.99), "peak_journal_bytes_before_compaction": peak, "last_compacted_bytes": compacted, "max_retire_compact_ms": float64(maxPause.Microseconds()) / 1000, "reopen_ms": float64(reopen.Microseconds()) / 1000, "late_retries_rejected": stale.Load() + 1, "invariant_violations": 0}))
}
