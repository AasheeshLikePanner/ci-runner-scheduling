package placement

import (
	"fmt"
	"testing"
)

func sparseFixture(t testing.TB, n int, linear bool) *Engine {
	t.Helper()
	h := make([]Host, n)
	for i := range h {
		h[i] = Host{ID: i, Total: Resources{32, 64}, Class: 0, Online: i%16381 == 0, Version: 1}
	}
	e, err := New([]Shape{{Resources{8, 16}, 0}}, h)
	if err != nil {
		t.Fatal(err)
	}
	e.linearScan = linear
	return e
}
func TestSparseIteratorEquivalent(t *testing.T) {
	a, b := sparseFixture(t, 100003, false), sparseFixture(t, 100003, true)
	for i := 1; i <= 1000; i++ {
		j := Job{uint64(i), 0}
		x, err := a.Reserve(j, 16, false)
		if err != nil {
			t.Fatal(err)
		}
		y, err := b.Reserve(j, 16, false)
		if err != nil || x != y {
			t.Fatal(x, y, err)
		}
		a.Release(x)
		b.Release(y)
		if i%10 == 0 {
			h := Host{ID: i * 73 % 100003, Total: Resources{32, 64}, Class: 0, Online: true, Version: 2}
			a.ApplyHost(h)
			b.ApplyHost(h)
		}
	}
	if err := a.Check(); err != nil {
		t.Fatal(err)
	}
}
func BenchmarkSparsePlacement(b *testing.B) {
	for _, n := range []int{10000, 100000, 1000000} {
		for _, linear := range []bool{true, false} {
			b.Run(fmt.Sprintf("hosts=%d/linear=%t", n, linear), func(b *testing.B) {
				e := sparseFixture(b, n, linear)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					r, err := e.Reserve(Job{uint64(i + 1), 0}, 16, false)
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
}

func BenchmarkPlacementDensity(b *testing.B) {
	for _, stride := range []int{1, 10, 100, 1000} {
		for _, linear := range []bool{true, false} {
			b.Run(fmt.Sprintf("eligible_every=%d/linear=%t", stride, linear), func(b *testing.B) {
				h := make([]Host, 100000)
				for i := range h {
					h[i] = Host{ID: i, Total: Resources{32, 64}, Online: i%stride == 0, Version: 1}
				}
				e, err := New([]Shape{{Resources{8, 16}, 0}}, h)
				if err != nil {
					b.Fatal(err)
				}
				e.linearScan = linear
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					r, err := e.Reserve(Job{uint64(i + 1), 0}, 16, false)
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
}
