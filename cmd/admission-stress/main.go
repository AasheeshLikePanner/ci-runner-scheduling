// admission-stress executes concurrent logical admissions, not CI jobs.
package main

import (
	"encoding/json"
	"flag"
	"github.com/AasheeshLikePanner/ci-runner-scheduling/placement"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	n := flag.Int("hosts", 10000, "modeled hosts")
	jobs := flag.Int("jobs", 1000000, "unique submissions")
	workers := flag.Int("workers", 24, "concurrent clients")
	updates := flag.Int("updates", 100000, "host updates")
	flag.Parse()
	if *n < 1 || *jobs < 1 || *workers < 1 || *updates < 0 {
		panic("invalid flags")
	}
	hosts := make([]placement.Host, *n)
	for i := range hosts {
		hosts[i] = placement.Host{ID: i, Total: placement.Resources{CPU: 32, RAM: 64}, Online: true, Version: 1}
	}
	shapes := []placement.Shape{{Need: placement.Resources{CPU: 2, RAM: 4}}, {Need: placement.Resources{CPU: 8, RAM: 16}}, {Need: placement.Resources{CPU: 32, RAM: 64}}}
	a, err := placement.NewAdmission(shapes, hosts, 16, 0, false)
	if err != nil {
		panic(err)
	}
	var next, primary, overflow, violations, stale atomic.Uint64
	var wg sync.WaitGroup
	gate := make(chan struct{})
	lat := make([]int64, *jobs)
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-gate
		for i := 0; i < *updates; i++ {
			h := hosts[i%*n]
			h.Version = uint64(i / *n) + 2
			h.Online = (i / *n)%2 == 1
			if ds, err := a.ApplyHost(h, 0); err != nil || len(ds) != 0 {
				violations.Add(1)
			}
			h.Version--
			h.Online = !h.Online
			if ds, err := a.ApplyHost(h, 0); err != nil || len(ds) != 0 {
				violations.Add(1)
			} else {
				stale.Add(1)
			}
		}
	}()
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-gate
			for {
				id := next.Add(1)
				if id > uint64(*jobs) {
					return
				}
				j := placement.Job{ID: id, Shape: int(id % uint64(len(shapes)))}
				t := time.Now()
				d, ds, err := a.Submit(j, 0, 0)
				lat[id-1] = time.Since(t).Nanoseconds()
				if err != nil || len(ds) != 0 {
					violations.Add(1)
					continue
				}
				retry, ds, err := a.Submit(j, 0, 0)
				if err != nil || len(ds) != 0 || retry != d {
					violations.Add(1)
				}
				if d.State == placement.Primary {
					for i := 0; i < 2; i++ {
						ds, err := a.Release(d.Reservation, 0)
						if err != nil || len(ds) != 0 {
							violations.Add(1)
						}
					}
					primary.Add(1)
				} else if d.State == placement.Overflow {
					overflow.Add(1)
				} else {
					violations.Add(1)
				}
				if found, ok := a.Lookup(id); !ok || found != d {
					violations.Add(1)
				}
			}
		}()
	}
	start := time.Now()
	close(gate)
	wg.Wait()
	elapsed := time.Since(start)
	st, ad := a.Stats()
	if err := a.Check(); err != nil {
		panic(err)
	}
	if violations.Load() != 0 || primary.Load()+overflow.Load() != uint64(*jobs) || st.Active != 0 || st.Misses != 0 || ad.Requests != uint64(*jobs) || ad.StaleHostUpdates != uint64(*updates) {
		panic("invariant failure")
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{"jobs": *jobs, "hosts": *n, "workers": *workers, "host_updates": *updates, "stale_updates_tested": stale.Load(), "stale_updates_rejected": ad.StaleHostUpdates, "primary": primary.Load(), "overflow": overflow.Load(), "invariant_violations": violations.Load(), "authority_requests": ad.Requests, "negative_admission_checks": ad.NegativeChecks, "wall_seconds": elapsed.Seconds(), "logical_jobs_per_second": float64(*jobs) / elapsed.Seconds(), "submit_p50_ns": lat[(len(lat)-1)*50/100], "submit_p95_ns": lat[(len(lat)-1)*95/100], "submit_p99_ns": lat[(len(lat)-1)*99/100]}); err != nil {
		panic(err)
	}
}
