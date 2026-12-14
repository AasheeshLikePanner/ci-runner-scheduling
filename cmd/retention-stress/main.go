// retention-stress compares retained heap and throughput with an explicit
// finalized-ID watermark. It exercises local admissions, not VM provisioning.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AasheeshLikePanner/ci-runner-scheduling/placement"
)

func main() {
	jobs := flag.Int("jobs", 1000000, "unique logical jobs")
	batch := flag.Int("batch", 50000, "finalized prefix per batch")
	workers := flag.Int("workers", 24, "concurrent clients per batch")
	hosts := flag.Int("hosts", 10000, "modeled hosts")
	retire := flag.Bool("retire", false, "retire the fully finalized prefix after each batch")
	flag.Parse()
	if *jobs < 1 || *batch < 1 || *workers < 1 || *hosts < 1 {
		panic("invalid flags")
	}
	h := make([]placement.Host, *hosts)
	for i := range h {
		h[i] = placement.Host{ID: i, Total: placement.Resources{CPU: 32, RAM: 64}, Online: true, Version: 1}
	}
	s := []placement.Shape{{Need: placement.Resources{CPU: 2, RAM: 4}}, {Need: placement.Resources{CPU: 8, RAM: 16}}, {Need: placement.Resources{CPU: 32, RAM: 64}}}
	a, err := placement.NewAdmission(s, h, 16, 0, false)
	if err != nil {
		panic(err)
	}
	runtime.GC()
	var initial, final runtime.MemStats
	runtime.ReadMemStats(&initial)
	var primary, overflow, late uint64
	var compactTotal, compactMax time.Duration
	peak := 0
	start := time.Now()
	for low := 0; low < *jobs; {
		hi := min(low+*batch, *jobs)
		var next, p, o atomic.Uint64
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
					j := placement.Job{ID: id, Shape: int(id % uint64(len(s)))}
					d, ds, err := a.Submit(j, 0, 0)
					if err != nil || len(ds) != 0 {
						panic("submit failed")
					}
					if retry, ds, err := a.Submit(j, 0, 0); err != nil || len(ds) != 0 || retry != d {
						panic("retry diverged")
					}
					if d.State == placement.Primary {
						if ds, err := a.Release(d.Reservation, 0); err != nil || len(ds) != 0 {
							panic("release failed")
						}
						p.Add(1)
					} else if d.State == placement.Overflow {
						o.Add(1)
					} else {
						panic("unexpected pending")
					}
				}
			}()
		}
		wg.Wait()
		primary += p.Load()
		overflow += o.Load()
		peak = max(peak, a.Retention().Retained)
		if *retire {
			t := time.Now()
			if err := a.RetireThrough(uint64(hi)); err != nil {
				panic(err)
			}
			d := time.Since(t)
			compactTotal += d
			compactMax = max(compactMax, d)
			if _, _, err := a.Submit(placement.Job{ID: uint64(hi), Shape: 0}, 0, 0); !errors.Is(err, placement.ErrRetired) {
				panic("retired ID accepted")
			}
			late++
		}
		low = hi
	}
	elapsed := time.Since(start)
	st, ad := a.Stats()
	ret := a.Retention()
	if err := a.Check(); err != nil {
		panic(err)
	}
	if st.Active != 0 || st.Completed != int(primary) || ad.Requests != uint64(*jobs) || primary+overflow != uint64(*jobs) {
		panic("ledger mismatch")
	}
	runtime.GC()
	runtime.ReadMemStats(&final)
	runtime.KeepAlive(a)
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"jobs": *jobs, "batch": *batch, "workers": *workers, "hosts": *hosts, "retirement": *retire, "primary": primary, "overflow": overflow,
		"peak_retained_decisions": peak, "final_retained_decisions": ret.Retained, "retired_decisions": ret.Retired, "retired_through": ret.Through,
		"late_retries_rejected": late, "invariant_violations": 0, "initial_live_heap_bytes": initial.HeapAlloc, "final_live_heap_bytes": final.HeapAlloc,
		"wall_seconds": elapsed.Seconds(), "logical_jobs_per_second": float64(*jobs) / elapsed.Seconds(),
		"total_retirement_ms": float64(compactTotal.Microseconds()) / 1000, "max_retirement_ms": float64(compactMax.Microseconds()) / 1000,
	}); err != nil {
		panic(err)
	}
}
