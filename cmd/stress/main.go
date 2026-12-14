// stress runs real concurrent calls against an in-memory placement authority.
// Hosts are modeled objects: this does not provision virtual machines.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AasheeshLikePanner/ci-runner-scheduling/placement"
)

func main() {
	n := flag.Int("hosts", 10000, "modeled hosts")
	jobs := flag.Int("jobs", 1000000, "unique logical job IDs")
	workers := flag.Int("workers", 24, "concurrent clients")
	churn := flag.Int("updates", 100000, "concurrent host updates")
	flag.Parse()
	if *n < 1 || *jobs < 1 || *workers < 1 || *churn < 0 {
		fmt.Fprintln(os.Stderr, "invalid arguments")
		os.Exit(2)
	}
	hosts := make([]placement.Host, *n)
	for i := range hosts {
		hosts[i] = placement.Host{ID: i, Total: placement.Resources{CPU: 32, RAM: 64}, Online: true, Version: 1}
	}
	shapes := []placement.Shape{{Need: placement.Resources{CPU: 2, RAM: 4}}, {Need: placement.Resources{CPU: 4, RAM: 8}}, {Need: placement.Resources{CPU: 8, RAM: 16}}, {Need: placement.Resources{CPU: 16, RAM: 32}}}
	e, err := placement.New(shapes, hosts)
	if err != nil {
		panic(err)
	}
	var next, done, miss, fail, stale atomic.Uint64
	latencies := make([]int64, *jobs)
	var wg sync.WaitGroup
	startGate := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-startGate
		versions := make([]uint64, *n)
		for i := range versions {
			versions[i] = 1
		}
		for i := 0; i < *churn; i++ {
			id := i % *n
			versions[id]++
			h := hosts[id]
			h.Version = versions[id]
			h.Online = (i / *n)%2 == 1
			if ok, err := e.ApplyHost(h); !ok || err != nil {
				fail.Add(1)
			}
			h.Version--
			h.Online = !h.Online
			if ok, err := e.ApplyHost(h); ok || err != nil {
				fail.Add(1)
			} else {
				stale.Add(1)
			}
		}
	}()
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startGate
			for {
				id := next.Add(1)
				if id > uint64(*jobs) {
					return
				}
				j := placement.Job{ID: id, Shape: int(id % uint64(len(shapes)))}
				t := time.Now()
				r, err := e.Reserve(j, 16, false)
				latencies[id-1] = time.Since(t).Nanoseconds()
				if errors.Is(err, placement.ErrNoCapacity) {
					miss.Add(1)
					continue
				}
				if err != nil {
					fail.Add(1)
					continue
				}
				rr, err := e.Reserve(j, 16, false)
				if err != nil || rr != r {
					fail.Add(1)
				}
				if ok, err := e.Release(r); !ok || err != nil {
					fail.Add(1)
				}
				if ok, err := e.Release(r); ok || err != nil {
					fail.Add(1)
				}
				done.Add(1)
			}
		}()
	}
	start := time.Now()
	close(startGate)
	wg.Wait()
	elapsed := time.Since(start)
	if err := e.Check(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if fail.Load() != 0 || done.Load()+miss.Load() != uint64(*jobs) || e.Stats().Active != 0 {
		fmt.Fprintln(os.Stderr, "invariant violation", fail.Load(), e.Stats())
		os.Exit(1)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	out := map[string]any{"hosts": *n, "jobs": *jobs, "workers": *workers, "completed": done.Load(), "no_capacity": miss.Load(), "host_updates": *churn, "stale_updates_rejected": stale.Load(), "invariant_violations": fail.Load(), "wall_seconds": elapsed.Seconds(), "logical_jobs_per_second": float64(*jobs) / elapsed.Seconds(), "reserve_p50_ns": latencies[(len(latencies)-1)*50/100], "reserve_p95_ns": latencies[(len(latencies)-1)*95/100], "reserve_p99_ns": latencies[(len(latencies)-1)*99/100]}
	if err = json.NewEncoder(os.Stdout).Encode(out); err != nil {
		panic(err)
	}
}
