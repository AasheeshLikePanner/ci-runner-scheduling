package main

import (
	"container/heap"
	"fmt"
	"github.com/AasheeshLikePanner/ci-runner-scheduling/placement"
	"time"
)

// Authority policy uses the same fleet, arrival trace, sample count and boot
// assumptions as other policies. All requests visit the authoritative service;
// charge an extra configurable response delay to BOTH routes, conservatively.
func runAuthority(hosts []placement.Host, shapes []placement.Shape, arrivals []arrival, cap int64, scenario, policy string, seed, primaryBoot, backupBoot, delay, wait int64, samples, queueLimit int) (result, error) {
	start := time.Now()
	a, err := placement.NewAdmission(shapes, hosts, samples, queueLimit, false)
	if err != nil {
		return result{}, err
	}
	out := result{Policy: policy, Scenario: scenario, Seed: seed, Hosts: len(hosts), Jobs: len(arrivals), ResponseDelayMS: delay, WaitMS: wait}
	q := events{}
	heap.Init(&q)
	starts := make([]int64, len(arrivals))
	finishes := make([]int64, len(arrivals))
	done := make([]bool, len(arrivals))
	var sum, cpuMS float64
	var end int64
	apply := func(d placement.Decision) error {
		if d.State == placement.Waiting {
			return nil
		}
		i := int(d.Job.ID) - 1
		if i < 0 || i >= len(arrivals) || done[i] {
			return fmt.Errorf("duplicate or invalid decision: %v", d)
		}
		done[i] = true
		j := arrivals[i]
		s := shapes[j.shape]
		boot := backupBoot + delay
		if d.State == placement.Primary {
			out.Primary++
			boot = primaryBoot + delay
			heap.Push(&q, completion{d.At + boot + j.runtime, d.Reservation})
			cpuMS += float64(s.Need.CPU) * float64(boot+j.runtime)
		} else if d.State == placement.Overflow {
			out.Overflow++
			out.BackupCPUSeconds += float64(s.Need.CPU) * float64(j.runtime+backupBoot) / 1000
		} else {
			return fmt.Errorf("unknown decision")
		}
		starts[i] = d.At - j.at + boot
		finishes[i] = starts[i] + j.runtime
		sum += float64(starts[i])
		end = max(end, j.at+finishes[i])
		return nil
	}
	applyAll := func(ds []placement.Decision) error {
		for _, d := range ds {
			if err := apply(d); err != nil {
				return err
			}
		}
		return nil
	}
	drain := func(until int64) error {
		for {
			deadline, has := a.NextDeadline()
			if has && deadline <= until && (len(q) == 0 || deadline <= q[0].at) {
				ds, err := a.Advance(deadline)
				if err != nil {
					return err
				}
				if err = applyAll(ds); err != nil {
					return err
				}
				continue
			}
			if len(q) > 0 && q[0].at <= until {
				c := heap.Pop(&q).(completion)
				ds, err := a.Release(c.r, c.at)
				if err != nil {
					return err
				}
				if err = applyAll(ds); err != nil {
					return err
				}
				continue
			}
			return nil
		}
	}
	for i, j := range arrivals {
		if err := drain(j.at); err != nil {
			return out, err
		}
		d, ds, err := a.Submit(placement.Job{ID: uint64(i + 1), Shape: j.shape}, j.at, j.at+wait)
		if err != nil {
			return out, err
		}
		if err = applyAll(ds); err != nil {
			return out, err
		}
		if err = apply(d); err != nil {
			return out, err
		}
		if (i+1)%100000 == 0 {
			if err = a.Check(); err != nil {
				return out, err
			}
		}
	}
	if err = drain(1 << 62); err != nil {
		return out, err
	}
	if err = a.Check(); err != nil {
		return out, err
	}
	st, ad := a.Stats()
	if st.Active != 0 || st.Completed != out.Primary || out.Primary+out.Overflow != out.Jobs {
		return out, fmt.Errorf("conservation failure")
	}
	out.PrimaryAttempts = st.Attempts
	out.FailedAttempts = st.Misses
	out.AuthorityRequests = ad.Requests
	out.AuthorityChecks = ad.Checks
	out.AuthorityNegativeChecks = ad.NegativeChecks
	out.Deferred = ad.Deferred
	out.Expired = ad.Expired
	out.PeakPending = ad.PeakPending
	out.QueueFull = ad.QueueFull
	out.MeanStartMS = sum / float64(len(arrivals))
	out.P50StartMS = quantile(starts, .5)
	out.P95StartMS = quantile(starts, .95)
	out.P99StartMS = quantile(starts, .99)
	out.P99CompletionMS = quantile(finishes, .99)
	out.PrimaryUtilization = cpuMS / (float64(cap) * float64(end))
	out.TraceDurationMS = end
	out.Validated = true
	out.WallSeconds = time.Since(start).Seconds()
	return out, nil
}
