// replay compares routing policies under one deterministic, synthetic CI trace.
// Simulated time is independent of the wall-clock time used to run the model.
package main

import (
	"container/heap"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/AasheeshLikePanner/ci-runner-scheduling/placement"
)

type arrival struct {
	at, runtime int64
	shape       int
}
type completion struct {
	at int64
	r  placement.Reservation
}
type events []completion

func (q events) Len() int { return len(q) }
func (q events) Less(i, j int) bool {
	return q[i].at < q[j].at || q[i].at == q[j].at && q[i].r.JobID < q[j].r.JobID
}
func (q events) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *events) Push(x any)   { *q = append(*q, x.(completion)) }
func (q *events) Pop() any     { a := *q; x := a[len(a)-1]; *q = a[:len(a)-1]; return x }

type availabilityUpdate struct {
	at int64
	v  placement.Availability
}
type availabilityQueue []availabilityUpdate

func (q availabilityQueue) Len() int           { return len(q) }
func (q availabilityQueue) Less(i, j int) bool { return q[i].at < q[j].at }
func (q availabilityQueue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *availabilityQueue) Push(x any)        { *q = append(*q, x.(availabilityUpdate)) }
func (q *availabilityQueue) Pop() any          { a := *q; x := a[len(a)-1]; *q = a[:len(a)-1]; return x }

type update struct {
	at   int64
	view placement.CapacityView
}
type updates []update

func (q updates) Len() int           { return len(q) }
func (q updates) Less(i, j int) bool { return q[i].at < q[j].at }
func (q updates) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *updates) Push(x any)        { *q = append(*q, x.(update)) }
func (q *updates) Pop() any          { a := *q; x := a[len(a)-1]; *q = a[:len(a)-1]; return x }

type result struct {
	AuthorityNegativeChecks uint64  `json:"authority_negative_checks,omitempty"`
	AuthorityRequests       uint64  `json:"authority_requests,omitempty"`
	AuthorityChecks         uint64  `json:"authority_checks,omitempty"`
	Deferred                uint64  `json:"deferred,omitempty"`
	Expired                 uint64  `json:"expired,omitempty"`
	QueueFull               uint64  `json:"queue_full,omitempty"`
	PeakPending             uint64  `json:"peak_pending,omitempty"`
	WaitMS                  int64   `json:"wait_ms,omitempty"`
	EventDelayMS            int64   `json:"event_delay_ms"`
	AvailabilityEvents      int     `json:"availability_events"`
	ResponseSnapshots       int     `json:"response_snapshots"`
	ResponseRecords         int     `json:"response_records"`
	ResponseDelayMS         int64   `json:"response_delay_ms"`
	DroppedEvents           int     `json:"dropped_events"`
	StaleEvents             int     `json:"stale_events"`
	MeanStartMS             float64 `json:"mean_start_ms"`
	ProbeIntervalMS         int64   `json:"probe_interval_ms"`
	Policy                  string  `json:"policy"`
	Scenario                string  `json:"scenario"`
	Seed                    int64   `json:"seed"`
	Hosts                   int     `json:"hosts"`
	Jobs                    int     `json:"jobs"`
	Primary                 int     `json:"primary"`
	Overflow                int     `json:"overflow"`
	AvoidableOverflow       int     `json:"overflow_while_feasible"`
	PrimaryAttempts         uint64  `json:"primary_attempts"`
	FailedAttempts          uint64  `json:"failed_primary_attempts"`
	P50StartMS              int64   `json:"p50_start_ms"`
	P95StartMS              int64   `json:"p95_start_ms"`
	P99StartMS              int64   `json:"p99_start_ms"`
	P99CompletionMS         int64   `json:"p99_completion_ms"`
	BackupCPUSeconds        float64 `json:"backup_cpu_seconds"`
	PrimaryUtilization      float64 `json:"primary_cpu_utilization"`
	WallSeconds             float64 `json:"wall_seconds"`
	TraceDurationMS         int64   `json:"trace_duration_ms"`
	Validated               bool    `json:"validated"`
}

func fleet(n int) ([]placement.Host, []placement.Shape, int64) {
	h := make([]placement.Host, n)
	sizes := []placement.Resources{{CPU: 32, RAM: 64}, {CPU: 64, RAM: 128}, {CPU: 48, RAM: 192}, {CPU: 32, RAM: 128}}
	var cap int64
	for i := range h {
		h[i] = placement.Host{ID: i, Total: sizes[i%len(sizes)], Class: uint16(i % 5 / 4), Online: true, Version: 1}
		cap += int64(h[i].Total.CPU)
	}
	s := []placement.Shape{}
	for c := 0; c < 2; c++ {
		for _, r := range []placement.Resources{{CPU: 2, RAM: 4}, {CPU: 4, RAM: 8}, {CPU: 8, RAM: 16}, {CPU: 16, RAM: 32}, {CPU: 32, RAM: 64}, {CPU: 4, RAM: 32}, {CPU: 8, RAM: 48}, {CPU: 16, RAM: 96}} {
			s = append(s, placement.Shape{Need: r, Class: uint16(c)})
		}
	}
	return h, s, cap
}

// Arrivals use a seeded Poisson process, varied runner shapes, and log-normal
// runtimes truncated to [5s, 30min]. All policies receive exactly this trace.
func trace(n int, cap int64, shapes []placement.Shape, seed int64, scenario string) []arrival {
	rng := rand.New(rand.NewSource(seed))
	a := make([]arrival, n)
	weights := []int{20, 24, 23, 13, 5, 7, 5, 3}
	var at float64
	meanCPU := 0.
	for i, w := range weights {
		meanCPU += float64(w*shapes[i].Need.CPU) / 100
	}
	meanRuntime := 120 * math.Exp(.5*.8*.8)
	for i := range a {
		load := .80
		switch scenario {
		case "steady":
			load = .85
		case "quiet":
			load = .40
		case "saturated":
			load = 1.40
		case "burst":
			if int64(at/1000)%600 < 120 {
				load = 2.2
			} else {
				load = .60
			}
		case "microburst":
			if int64(at/1000)%45 < 10 {
				load = 2.4
			} else {
				load = .55
			}
		default:
			panic("unknown scenario")
		}
		rate := float64(cap) * load / (meanCPU * meanRuntime)
		at += rng.ExpFloat64() * 1000 / rate
		v := rng.Intn(100)
		idx := 0
		for v >= weights[idx] {
			v -= weights[idx]
			idx++
		}
		if rng.Intn(5) == 0 {
			idx += 8
		}
		runtime := int64(120000 * math.Exp(.8*rng.NormFloat64()))
		runtime = max(5000, min(1800000, runtime))
		a[i] = arrival{int64(at), runtime, idx}
	}
	return a
}
func quantile(a []int64, p float64) int64 {
	sort.Slice(a, func(i, j int) bool { return a[i] < a[j] })
	return a[max(0, int(math.Ceil(float64(len(a))*p))-1)]
}
func run(hosts []placement.Host, shapes []placement.Shape, arrivals []arrival, cap int64, scenario, policy string, seed int64, cooldown, primaryBoot, backupBoot, missPenalty, eventDelay, probeInterval int64, dropEvery, samples int, responseDelays ...int64) (result, error) {
	start := time.Now()
	e, err := placement.New(shapes, hosts)
	if err != nil {
		return result{}, err
	}
	out := result{Policy: policy, Scenario: scenario, Seed: seed, Hosts: len(hosts), Jobs: len(arrivals)}
	if (policy == "transition" || policy == "pressure") && len(responseDelays) > 0 {
		out.ResponseDelayMS = responseDelays[0]
	}
	q := events{}
	heap.Init(&q)
	blocked := make([]int64, len(shapes))
	backoff := make([]int64, len(shapes))
	lastMiss := make([]int64, len(shapes))
	missGen := make([]uint64, len(shapes))
	nextProbe := make([]int64, len(shapes))
	var observer *placement.Observer
	var gate *placement.Gate
	var router *placement.TransitionRouter
	stream := updates{}
	heap.Init(&stream)
	eventSeq := 0
	var aq availabilityQueue
	var scratch []placement.Availability
	lastPublished := e.Availability(nil)
	if policy == "pressure" {
		_, lastPublished, err = e.PressureDelta(0, nil)
		if err != nil {
			return out, err
		}
	}
	known := append([]placement.Availability(nil), lastPublished...)
	applyAvailability := func(v placement.Availability) {
		if router != nil {
			stale, err := router.Observe(1, []placement.Availability{v})
			if err != nil {
				panic(err)
			}
			out.StaleEvents += stale
			return
		}
		if v.Revision > known[v.Shape].Revision {
			known[v.Shape] = v
		} else if v.Revision < known[v.Shape].Revision {
			out.StaleEvents++
		}
	}
	emitAvailability := func(at int64, direct bool) {
		if policy != "availability" && policy != "transition" && policy != "pressure" {
			return
		}
		if policy == "pressure" {
			_, scratch, _ = e.PressureDelta(0, scratch)
		} else {
			scratch = e.Availability(scratch)
		}
		if direct {
			out.ResponseSnapshots++
		}
		for k, v := range scratch {
			if direct && policy != "transition" && policy != "pressure" {
				applyAvailability(v)
			}
			if v.Revision == lastPublished[k].Revision {
				continue
			}
			lastPublished[k] = v
			eventSeq++
			out.AvailabilityEvents++
			if dropEvery > 0 && eventSeq%dropEvery == 0 {
				out.DroppedEvents++
				continue
			}
			delay := int64(0)
			if eventDelay > 0 {
				delay = int64((uint64(eventSeq) * 11400714819323198485) % uint64(eventDelay+1))
			}
			heap.Push(&aq, availabilityUpdate{at + delay, v})
		}
	}
	out.EventDelayMS = eventDelay
	out.ProbeIntervalMS = probeInterval
	if policy == "circuit" || policy == "observed" || policy == "observed-gated" || (policy == "feedback" || policy == "feedback-fast" || policy == "feedback-recovery") {
		initial := make([]placement.CapacityView, len(hosts))
		for i := range initial {
			initial[i], _ = e.View(i)
		}
		observer, err = placement.NewObserver(shapes, initial)
		if err != nil {
			return out, err
		}
	}
	emit := func(id int, at int64) {
		if observer == nil {
			return
		}
		eventSeq++
		if dropEvery > 0 && eventSeq%dropEvery == 0 {
			out.DroppedEvents++
			return
		}
		v, _ := e.View(id)
		delay := int64(0)
		if eventDelay > 0 {
			delay = int64((uint64(eventSeq) * 11400714819323198485) % uint64(eventDelay+1))
		}
		heap.Push(&stream, update{at + delay, v})
		if eventDelay > 0 && eventSeq%97 == 0 {
			heap.Push(&stream, update{at + 2*eventDelay, v})
		}
	}
	if policy == "pressure" {
		router, err = placement.NewPressureRouter(1, lastPublished, time.Duration(probeInterval)*time.Millisecond)
		if err != nil {
			return out, err
		}
	} else if policy == "transition" {
		router, err = placement.NewTransitionRouter(1, lastPublished, time.Duration(probeInterval)*time.Millisecond)
		if err != nil {
			return out, err
		}
	} else if policy == "circuit" || policy == "availability" {
		gate, err = placement.NewGate(len(shapes), placement.GateConfig{Initial: 250 * time.Millisecond, Max: 30 * time.Second, Quiet: time.Duration(probeInterval) * time.Millisecond, ProbeTimeout: 5 * time.Second})
		if err != nil {
			return out, err
		}
	}
	type response struct {
		at         int64
		ticket     placement.RouteTicket
		base, head uint64
		values     []placement.Availability
		outcome    placement.Outcome
	}
	var pending []response
	var deltaScratch []placement.Availability
	completeResponse := func(v response) error {
		_, stale, err := router.CompleteDelta(v.ticket, time.Duration(v.at)*time.Millisecond, v.base, v.head, v.values, v.outcome)
		out.StaleEvents += stale
		return err
	}
	respond := func(at int64, rt placement.RouteTicket, outcome placement.Outcome) error {
		emitAvailability(at, true)
		base := router.Cursor()
		delta := e.AvailabilityDelta
		if policy == "pressure" {
			delta = e.PressureDelta
		}
		head, values, err := delta(base, deltaScratch)
		if err != nil {
			return err
		}
		deltaScratch = values
		out.ResponseRecords += len(values)
		v := response{at + out.ResponseDelayMS, rt, base, head, values, outcome}
		if out.ResponseDelayMS == 0 {
			return completeResponse(v)
		}
		v.values = append([]placement.Availability(nil), values...)
		pending = append(pending, v)
		return nil
	}
	drainResponses := func(at int64) error {
		for len(pending) > 0 && pending[0].at <= at {
			v := pending[0]
			pending[0] = response{}
			pending = pending[1:]
			if err := completeResponse(v); err != nil {
				return err
			}
		}
		if len(pending) == 0 {
			pending = nil
		}
		return nil
	}
	var startSum float64
	starts := make([]int64, len(arrivals))
	finishes := make([]int64, len(arrivals))
	var cpuMS float64
	var end int64
	for i, j := range arrivals {
		for len(q) > 0 && q[0].at <= j.at {
			v := heap.Pop(&q).(completion)
			if ok, err := e.Release(v.r); !ok || err != nil {
				return out, fmt.Errorf("release: %v", err)
			}
			emit(v.r.HostID, v.at)
			emitAvailability(v.at, false)
		}
		for len(stream) > 0 && stream[0].at <= j.at {
			u := heap.Pop(&stream).(update)
			applied, err := observer.Apply(u.view)
			if err != nil {
				return out, err
			}
			if !applied {
				out.StaleEvents++
			}
		}
		for len(aq) > 0 && aq[0].at <= j.at {
			applyAvailability(heap.Pop(&aq).(availabilityUpdate).v)
		}
		if err := drainResponses(j.at); err != nil {
			return out, err
		}
		s := shapes[j.shape]
		feasible, _ := e.Feasible(j.shape)
		attempt := true
		var ticket placement.Ticket
		var rt placement.RouteTicket
		switch policy {
		case "fixed-ttl", "adaptive-backoff", "adaptive-fast", "adaptive-tuned", "adaptive-budget":
			attempt = j.at >= blocked[j.shape]
		case "always-probe":
		case "observed":
			hint, _ := observer.Feasible(j.shape)
			attempt = hint > 0 || j.at >= nextProbe[j.shape]
			if attempt {
				nextProbe[j.shape] = j.at + probeInterval
			}
		case "transition", "pressure":
			rt, attempt = router.Begin(j.shape, time.Duration(j.at)*time.Millisecond)
		case "availability":
			hint := 0
			if known[j.shape].Available {
				hint = 1
			}
			ticket, attempt = gate.Begin(j.shape, time.Duration(j.at)*time.Millisecond, hint, known[j.shape].Revision)
		case "circuit":
			hint, gen, _ := observer.Hint(j.shape)
			ticket, attempt = gate.Begin(j.shape, time.Duration(j.at)*time.Millisecond, hint, gen)
		case "feedback-recovery":
			hint, gen, _ := observer.Hint(j.shape)
			attempt = j.at >= blocked[j.shape]
			if !attempt && hint > 0 && gen != missGen[j.shape] && j.at-lastMiss[j.shape] >= 100 {
				attempt = true
			}
		case "feedback-fast":
			hint, gen, _ := observer.Hint(j.shape)
			attempt = j.at >= blocked[j.shape] && (hint > 0 || j.at >= nextProbe[j.shape])
			if !attempt && backoff[j.shape] > 0 && hint > 0 && gen != missGen[j.shape] && j.at-lastMiss[j.shape] >= 10 {
				attempt = true
			}
			if attempt {
				nextProbe[j.shape] = j.at + probeInterval
			}
		case "feedback":
			hint, gen, _ := observer.Hint(j.shape)
			attempt = j.at >= blocked[j.shape] && (hint > 0 || j.at >= nextProbe[j.shape])
			if !attempt && backoff[j.shape] > 0 && hint > 0 && gen != missGen[j.shape] && j.at-lastMiss[j.shape] >= 100 {
				attempt = true
			}
			if attempt {
				nextProbe[j.shape] = j.at + probeInterval
			}
		case "observed-gated":
			hint, gen, _ := observer.Hint(j.shape)
			// Negative caching is short and shape-specific. Reopen early only on an
			// eligibility transition after a minimum quiet period, otherwise probe on expiry.
			attempt = j.at >= blocked[j.shape] && (hint > 0 || j.at >= nextProbe[j.shape])
			if !attempt && backoff[j.shape] > 0 && hint > 0 && gen != missGen[j.shape] && j.at-lastMiss[j.shape] >= 25 {
				attempt = true
			}
			if attempt {
				nextProbe[j.shape] = j.at + probeInterval
			}
		case "indexed", "indexed-preserve":
			attempt = feasible > 0
		default:
			return out, errors.New("unknown policy")
		}
		boot := backupBoot
		placed := false
		if attempt {
			r, err := e.Reserve(placement.Job{ID: uint64(i + 1), Shape: j.shape}, samples, policy == "indexed-preserve")
			if err == nil {
				if router != nil {
					if err := respond(j.at, rt, placement.Placed); err != nil {
						return out, err
					}
				}
				if gate != nil {
					gen := known[j.shape].Revision
					if policy == "availability" || policy == "transition" {
						emitAvailability(j.at, true)
						gen = known[j.shape].Revision
					} else {
						_, gen, _ = observer.Hint(j.shape)
					}
					gate.Complete(ticket, time.Duration(j.at)*time.Millisecond, gen, placement.Placed)
				}
				placed = true
				backoff[j.shape] = 0
				blocked[j.shape] = 0
				if policy == "feedback" || policy == "feedback-fast" || policy == "feedback-recovery" || policy == "circuit" {
					view, _ := e.View(r.HostID)
					if _, err := observer.Apply(view); err != nil {
						return out, err
					}
				}
				emit(r.HostID, j.at)
				out.Primary++
				boot = primaryBoot
				heap.Push(&q, completion{j.at + boot + j.runtime, r})
				cpuMS += float64(s.Need.CPU) * float64(boot+j.runtime)
			} else if errors.Is(err, placement.ErrNoCapacity) {
				if router != nil {
					if err := respond(j.at, rt, placement.NoCapacity); err != nil {
						return out, err
					}
				}
				if gate != nil {
					gen := known[j.shape].Revision
					if policy == "availability" || policy == "transition" {
						emitAvailability(j.at, true)
						gen = known[j.shape].Revision
					} else {
						_, gen, _ = observer.Hint(j.shape)
					}
					gate.Complete(ticket, time.Duration(j.at)*time.Millisecond, gen, placement.NoCapacity)
				}
				boot += missPenalty
				if policy == "adaptive-backoff" || policy == "adaptive-fast" || policy == "adaptive-tuned" || policy == "adaptive-budget" || policy == "observed-gated" || (policy == "feedback" || policy == "feedback-fast" || policy == "feedback-recovery") {
					limit := cooldown
					if policy == "adaptive-fast" || policy == "observed-gated" || (policy == "feedback" || policy == "feedback-fast" || policy == "feedback-recovery") {
						limit = min(cooldown, 1000)
					}
					floor := int64(250)
					if policy == "feedback-fast" || policy == "feedback-recovery" {
						floor = 10
						limit = min(limit, 100)
					}
					if policy == "adaptive-tuned" {
						limit = probeInterval
						floor = min(25, limit)
					}
					if policy == "adaptive-budget" {
						floor = min(probeInterval, cooldown)
					}
					backoff[j.shape] = min(max(floor, backoff[j.shape]*2), limit)
					if policy == "observed-gated" || (policy == "feedback" || policy == "feedback-fast" || policy == "feedback-recovery") {
						_, missGen[j.shape], _ = observer.Hint(j.shape)
						lastMiss[j.shape] = j.at
					}
					blocked[j.shape] = j.at + backoff[j.shape]
				}
				if policy == "fixed-ttl" {
					for k, t := range shapes {
						if t.Class == s.Class && t.Need.CPU >= s.Need.CPU {
							blocked[k] = max(blocked[k], j.at+cooldown)
						}
					}
				}
			} else {
				return out, err
			}
		}
		if !placed {
			out.Overflow++
			if feasible > 0 {
				out.AvoidableOverflow++
			}
			out.BackupCPUSeconds += float64(s.Need.CPU) * float64(j.runtime+backupBoot) / 1000
		}
		startSum += float64(boot)
		starts[i] = boot
		finishes[i] = boot + j.runtime
		end = max(end, j.at+finishes[i])
		if (i+1)%100000 == 0 {
			if err := e.Check(); err != nil {
				return out, err
			}
		}
	}
	if err := drainResponses(math.MaxInt64); err != nil {
		return out, err
	}
	for len(q) > 0 {
		v := heap.Pop(&q).(completion)
		if ok, err := e.Release(v.r); !ok || err != nil {
			return out, fmt.Errorf("final release: %v", err)
		}
	}
	if err := e.Check(); err != nil {
		return out, err
	}
	st := e.Stats()
	if st.Active != 0 || st.Completed != out.Primary || out.Primary+out.Overflow != out.Jobs {
		return out, errors.New("conservation failure")
	}
	out.PrimaryAttempts = st.Attempts
	out.FailedAttempts = st.Misses
	out.MeanStartMS = startSum / float64(len(arrivals))
	out.P50StartMS = quantile(starts, .50)
	out.P95StartMS = quantile(starts, .95)
	out.P99StartMS = quantile(starts, .99)
	out.P99CompletionMS = quantile(finishes, .99)
	out.PrimaryUtilization = cpuMS / (float64(cap) * float64(end))
	out.TraceDurationMS = end
	out.Validated = true
	out.WallSeconds = time.Since(start).Seconds()
	return out, nil
}
func main() {
	n := flag.Int("hosts", 10000, "simulated hosts")
	jobs := flag.Int("jobs", 1000000, "arrivals per scenario")
	seed := flag.Int64("seed", 42, "trace seed")
	scenario := flag.String("scenario", "burst", "quiet|steady|saturated|burst|microburst")
	cooldown := flag.Int64("cooldown-ms", 30000, "fixed negative-cache lifetime")
	primaryBoot := flag.Int64("primary-boot-ms", 1000, "assumed primary startup")
	backupBoot := flag.Int64("backup-boot-ms", 8000, "assumed backup startup")
	missPenalty := flag.Int64("miss-ms", 500, "assumed failed placement roundtrip")
	eventDelay := flag.Int64("event-delay-ms", 250, "maximum capacity event delay, deterministic jitter")
	responseDelay := flag.Int64("response-delay-ms", 0, "transition response feedback delay (within modeled boot/miss time)")
	probeInterval := flag.Int64("probe-ms", 1000, "maximum interval between probes for a negatively observed shape")
	dropEvery := flag.Int("drop-every", 0, "drop every Nth observation, zero disables")
	policies := flag.String("policies", "fixed-ttl,adaptive-backoff,adaptive-fast,always-probe,indexed,indexed-preserve,observed,observed-gated,feedback,feedback-fast,feedback-recovery,circuit,availability,transition,pressure", "comma-separated routing policies")
	samples := flag.Int("samples", 16, "eligible hosts scored per placement")
	wait := flag.Int64("wait-ms", 250, "maximum authority-side wait")
	queueLimit := flag.Int("queue-limit", 10000, "maximum pending jobs at authority")
	flag.Parse()
	if *wait < 0 || *queueLimit < 0 || *n < 1 || *jobs < 1 || *cooldown < 0 || *primaryBoot < 0 || *backupBoot < 0 || *missPenalty < 0 || *samples < 1 || *eventDelay < 0 || *probeInterval < 1 || *dropEvery < 0 || *responseDelay < 0 || *responseDelay > min(*primaryBoot, *missPenalty) {
		fmt.Fprintln(os.Stderr, "invalid flags")
		os.Exit(2)
	}
	switch *scenario {
	case "quiet", "steady", "saturated", "burst", "microburst":
	default:
		fmt.Fprintln(os.Stderr, "invalid scenario")
		os.Exit(2)
	}
	h, s, cap := fleet(*n)
	a := trace(*jobs, cap, s, *seed, *scenario)
	enc := json.NewEncoder(os.Stdout)
	for _, p := range strings.Split(*policies, ",") {
		var r result
		var err error
		if p == "authority" || p == "authority-wait" {
			w := int64(0)
			if p == "authority-wait" {
				w = *wait
			}
			r, err = runAuthority(h, s, a, cap, *scenario, p, *seed, *primaryBoot, *backupBoot, *responseDelay, w, *samples, *queueLimit)
		} else {
			r, err = run(h, s, a, cap, *scenario, p, *seed, *cooldown, *primaryBoot, *backupBoot, *missPenalty, *eventDelay, *probeInterval, *dropEvery, *samples, *responseDelay)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err = enc.Encode(r); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
}
