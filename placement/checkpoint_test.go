package placement

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCheckpointRestore(t *testing.T) {
	e := fixture(t, 65)
	r1, err := e.Reserve(Job{1, 1}, 16, false)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := e.Reserve(Job{2, 0}, 16, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = e.Release(r1); err != nil {
		t.Fatal(err)
	}
	v, _ := e.View(r2.HostID)
	p := filepath.Join(t.TempDir(), "state.json")
	if err = e.Checkpoint(p); err != nil {
		t.Fatal(err)
	}
	re, err := Restore(p)
	if err != nil {
		t.Fatal(err)
	}
	v2, _ := re.View(r2.HostID)
	if v != v2 {
		t.Fatal("revision changed")
	}
	if r, err := re.Reserve(Job{2, 0}, 16, false); err != nil || r != r2 {
		t.Fatal(r, err)
	}
	if _, err := re.Reserve(Job{1, 1}, 16, false); !errors.Is(err, ErrFinished) {
		t.Fatal(err)
	}
	if _, err := re.Release(r2); err != nil {
		t.Fatal(err)
	}
	r3, err := re.Reserve(Job{3, 0}, 16, false)
	if err != nil || r3.Token <= r2.Token {
		t.Fatal(r3, err)
	}
	if err = re.Check(); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 1
	if err = os.WriteFile(p, b, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = Restore(p); err == nil {
		t.Fatal("accepted corrupted checkpoint")
	}
}
