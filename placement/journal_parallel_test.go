//go:build linux || darwin

package placement

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func parallelJournal(t testing.TB, path string) *Journal {
	t.Helper()
	j, err := CreateJournal(path, []Shape{{Need: Resources{2, 2}}}, []Host{{ID: 0, Total: Resources{128, 128}, Online: true, Version: 1}}, 1, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func BenchmarkJournalParallel(b *testing.B) {
	for _, workers := range []int{1, 8, 24, 64} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			j := parallelJournal(b, filepath.Join(b.TempDir(), "journal"))
			defer j.Close()
			var next atomic.Uint64
			var wg sync.WaitGroup
			b.ResetTimer()
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						id := next.Add(1)
						if id > uint64(b.N) {
							return
						}
						d, _, err := j.Submit(Job{id, 0}, 0, 0)
						if err != nil || d.State != Primary {
							b.Errorf("submit %d: %v %v", id, d, err)
							return
						}
						if _, err = j.Release(d.Reservation, 0); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
			b.StopTimer()
			if err := j.Check(); err != nil {
				b.Fatal(err)
			}
		})
	}
}

func TestJournalParallelReplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal")
	j := parallelJournal(t, path)
	const n = 1024
	var wg sync.WaitGroup
	for w := 0; w < 32; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < n; i += 32 {
				id := uint64(i + 1)
				d, _, e := j.Submit(Job{id, 0}, 0, 0)
				if e != nil || d.State != Primary {
					t.Errorf("submit: %v %v", d, e)
					return
				}
				d2, _, e := j.Submit(Job{id, 0}, 0, 0)
				if e != nil || d2 != d {
					t.Errorf("retry: %v %v", d2, e)
					return
				}
				if _, e = j.Release(d.Reservation, 0); e != nil {
					t.Error(e)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if e := j.Check(); e != nil {
		t.Fatal(e)
	}
	if e := j.Close(); e != nil {
		t.Fatal(e)
	}
	j, e := OpenJournal(path)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	for i := 1; i <= n; i++ {
		d, ok, e := j.Lookup(uint64(i))
		if e != nil || !ok || d.State != Primary {
			t.Fatal(i, d, ok, e)
		}
	}
	if e = j.RetireThrough(n); e != nil {
		t.Fatal(e)
	}
	if e = j.Check(); e != nil {
		t.Fatal(e)
	}
}

// Kill a writer with many concurrent requests still in flight. Every observed
// acknowledgement must survive recovery, regardless of batch boundaries.
func TestJournalConcurrentKill(t *testing.T) {
	if path := os.Getenv("ADMISSION_JOURNAL_PARALLEL_CHILD"); path != "" {
		j := parallelJournal(t, path)
		var wg sync.WaitGroup
		var ids atomic.Uint64
		for w := 0; w < 64; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 1000; i++ {
					id := ids.Add(1)
					d, _, e := j.Submit(Job{id, 0}, 0, 0)
					if e != nil || d.State != Primary {
						t.Errorf("submit %v %v", d, e)
						return
					}
					fmt.Printf("ACK %d %d\n", id, d.Reservation.Token)
					if _, e = j.Release(d.Reservation, 0); e != nil {
						t.Error(e)
						return
					}
				}
			}()
		}
		wg.Wait()
		return
	}
	path := filepath.Join(t.TempDir(), "journal")
	cmd := exec.Command(os.Args[0], "-test.run=^TestJournalConcurrentKill$")
	cmd.Env = append(os.Environ(), "ADMISSION_JOURNAL_PARALLEL_CHILD="+path)
	stdout, e := cmd.StdoutPipe()
	if e != nil {
		t.Fatal(e)
	}
	cmd.Stderr = os.Stderr
	if e = cmd.Start(); e != nil {
		t.Fatal(e)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	seen := map[uint64]uint64{}
	sc := bufio.NewScanner(stdout)
	for sc.Scan() {
		f := strings.Fields(sc.Text())
		if len(f) != 3 || f[0] != "ACK" {
			t.Log(sc.Text())
			continue
		}
		id, e := strconv.ParseUint(f[1], 10, 64)
		if e != nil {
			t.Fatal(e)
		}
		token, e := strconv.ParseUint(f[2], 10, 64)
		if e != nil {
			t.Fatal(e)
		}
		seen[id] = token
		if len(seen) >= 128 {
			break
		}
	}
	if len(seen) < 128 {
		t.Fatal("missing acknowledged work", len(seen))
	}
	if e = cmd.Process.Kill(); e != nil {
		t.Fatal(e)
	}
	if e = cmd.Wait(); e == nil {
		t.Fatal("child did not die by signal")
	}
	j, e := OpenJournal(path)
	if e != nil {
		t.Fatal(e)
	}
	defer j.Close()
	for id, token := range seen {
		d, ok, e := j.Lookup(id)
		if e != nil || !ok || d.State != Primary || d.Reservation.Token != token {
			t.Fatal(id, token, d, ok, e)
		}
	}
	if e = j.Check(); e != nil {
		t.Fatal(e)
	}
}
