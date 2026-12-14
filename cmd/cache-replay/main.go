// cache-replay measures the placement trade-off with synthetic warm-host
// hints, either fixed or learned from completions. It does not simulate
// cache transfer times or real builds.
package main

import (
	"container/heap"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"time"

	"github.com/AasheeshLikePanner/ci-runner-scheduling/placement"
)

type job struct {
	at, end     int64
	shape, repo int
}
type finish struct {
	at   int64
	r    placement.Reservation
	repo int
}
type completions []finish

func (q completions) Len() int { return len(q) }
func (q completions) Less(i, j int) bool {
	return q[i].at < q[j].at || (q[i].at == q[j].at && q[i].r.JobID < q[j].r.JobID)
}
func (q completions) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *completions) Push(v any)   { *q = append(*q, v.(finish)) }
func (q *completions) Pop() any     { a := *q; v := a[len(a)-1]; *q = a[:len(a)-1]; return v }

type result struct {
	Policy                                                         string
	Seed                                                           int64
	Load                                                           float64
	Skew, Dynamic                                                  bool
	Hosts, Jobs, WarmPrimary, ColdPrimary, Overflow, LargeOverflow int
	WallSeconds                                                    float64
	Validated                                                      bool
}

func main() {
	n := flag.Int("hosts", 10000, "modeled hosts")
	count := flag.Int("jobs", 1000000, "synthetic arrivals")
	seed := flag.Int64("seed", 42, "trace seed")
	load := flag.Float64("load", 8, "arrival rate multiplier")
	skew := flag.Bool("skew", true, "half arrivals concentrated on 1% repositories")
	dynamic := flag.Bool("dynamic", false, "learn bounded per-host cache hints from completed jobs, starting cold")
	flag.Parse()
	if *n < 8 || *n > 1000000 || *count < 1 || *count > 10000000 || !(*load > 0 && *load <= 100) {
		fmt.Fprintln(os.Stderr, "invalid size")
		os.Exit(2)
	}
	rng := rand.New(rand.NewSource(*seed))
	hosts := make([]placement.Host, *n)
	shapes := []placement.Shape{}
	var byClass [2][]int
	for i := range hosts {
		c := i % 2
		cpu := 32 + 32*(i%3/2)
		ram := 64 + 64*(i%4/2)
		hosts[i] = placement.Host{ID: i, Total: placement.Resources{CPU: cpu, RAM: ram}, Class: uint16(c), Online: true, Version: 1}
		byClass[c] = append(byClass[c], i)
	}
	for c := 0; c < 2; c++ {
		for _, r := range []placement.Resources{{CPU: 2, RAM: 4}, {CPU: 4, RAM: 8}, {CPU: 8, RAM: 16}, {CPU: 16, RAM: 32}, {CPU: 32, RAM: 64}, {CPU: 4, RAM: 48}} {
			shapes = append(shapes, placement.Shape{Need: r, Class: uint16(c)})
		}
	}
	const repos = 10000
	warm := make([][2][]int, repos)
	for i := range warm {
		for c := 0; c < 2; c++ {
			for j := 0; j < 4; j++ {
				warm[i][c] = append(warm[i][c], byClass[c][rng.Intn(len(byClass[c]))])
			}
		}
	}
	// Approx. mixed-load trace: 100 ms units, durations 5–60 s. Each 10k-host
	// fleet gets a burst at ~1.5x the ordinary arrival rate every 60s.
	trace := make([]job, *count)
	at := float64(0)
	for i := range trace {
		repo := rng.Intn(repos)
		if *skew && rng.Intn(2) == 0 {
			repo = rng.Intn(repos / 100)
		}
		shape := rng.Intn(6)
		if rng.Intn(4) == 0 {
			shape += 6
		}
		rate := float64(*n) * .001 * *load
		if int64(at)%600 < 100 {
			rate *= 1.5
		}
		at += rng.ExpFloat64() / rate
		start := int64(at)
		trace[i] = job{start, start + int64(50+rng.Intn(550)), shape, repo}
	}
	for _, p := range []struct {
		name  string
		slack int64
	}{{"binpack", -1}, {"warm-strict", 0}, {"warm-bounded", 256}, {"warm-loose", 1024}, {"warm-adaptive", -2}} {
		e, err := placement.New(shapes, hosts)
		if err != nil {
			panic(err)
		}
		var q completions
		out := result{Policy: p.name, Seed: *seed, Hosts: *n, Jobs: *count, Load: *load, Skew: *skew, Dynamic: *dynamic}
		start := time.Now()
		cache := make([][]int, *n)
		recent := make([][2][]int, repos)
		// Completion installs the synthetic artifact. Host and reverse hint
		// lists are bounded; stale reverse hints are filtered before use.
		touch := func(list []int, v, limit int) []int {
			for i, x := range list {
				if x == v {
					copy(list[i:], list[i+1:])
					list = list[:len(list)-1]
					break
				}
			}
			if len(list) == limit {
				copy(list, list[1:])
				list = list[:len(list)-1]
			}
			return append(list, v)
		}
		complete := func(f finish) {
			if ok, err := e.Release(f.r); !ok || err != nil {
				panic("release failed")
			}
			if *dynamic {
				h := f.r.HostID
				cache[h] = touch(cache[h], f.repo, 16)
				c := int(hosts[h].Class)
				recent[f.repo][c] = touch(recent[f.repo][c], h, 16)
			}
		}
		for i, j := range trace {
			for len(q) > 0 && q[0].at <= j.at {
				f := heap.Pop(&q).(finish)
				complete(f)
			}
			hint := warm[j.repo][int(shapes[j.shape].Class)]
			var candidates [16]int
			if *dynamic {
				hint = candidates[:0]
				for _, h := range recent[j.repo][int(shapes[j.shape].Class)] {
					for _, repo := range cache[h] {
						if repo == j.repo {
							hint = append(hint, h)
							break
						}
					}
				}
			}
			id := placement.Job{ID: uint64(i + 1), Shape: j.shape}
			var r placement.Reservation
			if p.slack == -2 {
				largest := int(shapes[j.shape].Class)*6 + 4
				free, err2 := e.Feasible(largest)
				if err2 != nil {
					panic(err2)
				}
				total := len(byClass[int(shapes[j.shape].Class)])
				switch {
				case free*5 < total:
					r, err = e.Reserve(id, 8, true)
				case free*2 < total:
					r, err = e.ReservePreferred(id, 8, true, hint, 0)
				default:
					r, err = e.ReservePreferred(id, 8, true, hint, 1024)
				}
			} else if p.slack < 0 {
				r, err = e.Reserve(id, 8, true)
			} else {
				r, err = e.ReservePreferred(id, 8, true, hint, p.slack)
			}
			if errors.Is(err, placement.ErrNoCapacity) {
				out.Overflow++
				if shapes[j.shape].Need.CPU >= 16 {
					out.LargeOverflow++
				}
				continue
			}
			if err != nil {
				panic(err)
			}
			isWarm := false
			for _, h := range hint {
				if h == r.HostID {
					isWarm = true
					break
				}
			}
			if *dynamic {
				isWarm = false
				for _, repo := range cache[r.HostID] {
					if repo == j.repo {
						isWarm = true
						break
					}
				}
			}
			if isWarm {
				out.WarmPrimary++
			} else {
				out.ColdPrimary++
			}
			heap.Push(&q, finish{j.end, r, j.repo})
		}
		for len(q) > 0 {
			f := heap.Pop(&q).(finish)
			complete(f)
		}
		if err := e.Check(); err != nil {
			panic(err)
		}
		out.Validated = true
		out.WallSeconds = time.Since(start).Seconds()
		if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
			panic(err)
		}
	}
}
