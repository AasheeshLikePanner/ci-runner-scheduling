package placement

import (
	"fmt"
	"testing"
)

func classFixture(t testing.TB, classes int) *Engine {
	t.Helper()
	shapes := make([]Shape, 0, 64)
	for c := 0; c < classes; c++ {
		for k := 0; k < 64/classes; k++ {
			shapes = append(shapes, Shape{Need: Resources{CPU: k + 1, RAM: k + 1}, Class: uint16(c)})
		}
	}
	hosts := make([]Host, 4096)
	for i := range hosts {
		hosts[i] = Host{ID: i, Total: Resources{CPU: 64, RAM: 64}, Class: uint16(i % classes), Online: true, Version: 1}
	}
	e, err := New(shapes, hosts)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestClassEligibilityIsolation(t *testing.T) {
	e := classFixture(t, 16)
	for i := 1; i <= 4096; i++ {
		s := i % 64
		r, err := e.Reserve(Job{ID: uint64(i), Shape: s}, 16, true)
		if err != nil {
			t.Fatal(err)
		}
		if e.hosts[r.HostID].Class != e.shapes[s].Class {
			t.Fatal("cross-class allocation")
		}
		if _, err = e.Release(r); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.Check(); err != nil {
		t.Fatal(err)
	}
}

func BenchmarkClassPlacement(b *testing.B) {
	for _, classes := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("classes=%d", classes), func(b *testing.B) {
			e := classFixture(b, classes)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				r, err := e.Reserve(Job{ID: uint64(i + 1), Shape: i % 64}, 16, true)
				if err != nil {
					b.Fatal(err)
				}
				if _, err = e.Release(r); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
