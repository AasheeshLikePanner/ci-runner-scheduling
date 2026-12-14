package main

import (
	"github.com/AasheeshLikePanner/ci-runner-scheduling/placement"
	"testing"
)

func TestReopenBeforeTTL(t *testing.T) {
	h := []placement.Host{{ID: 0, Total: placement.Resources{CPU: 4, RAM: 8}, Class: 0, Online: true, Version: 1}}
	s := []placement.Shape{{Need: placement.Resources{CPU: 4, RAM: 8}, Class: 0}}
	a := []arrival{{0, 100, 0}, {1, 100, 0}, {101, 100, 0}}
	fixed, err := run(h, s, a, 4, "scripted", "fixed-ttl", 1, 30000, 0, 0, 0, 0, 1000, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := run(h, s, a, 4, "scripted", "indexed", 1, 30000, 0, 0, 0, 0, 1000, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	gate, err := run(h, s, a, 4, "scripted", "observed-gated", 1, 30000, 0, 0, 0, 0, 1000, 0, 1)
	if err != nil {
		t.Fatal(err)
	}
	if fixed.Overflow != 2 || fixed.AvoidableOverflow != 1 || idx.Overflow != 1 || gate.Overflow != 1 {
		t.Fatalf("fixed=%+v indexed=%+v gated=%+v", fixed, idx, gate)
	}
}

func TestOracleAndAlwaysProbeHaveSamePlacements(t *testing.T) {
	h, s, cap := fleet(75)
	a := trace(10000, cap, s, 71, "microburst")
	x, err := run(h, s, a, cap, "microburst", "indexed", 71, 30000, 1000, 8000, 500, 250, 1000, 101, 16)
	if err != nil {
		t.Fatal(err)
	}
	y, err := run(h, s, a, cap, "microburst", "always-probe", 71, 30000, 1000, 8000, 500, 250, 1000, 101, 16)
	if err != nil {
		t.Fatal(err)
	}
	if x.Primary != y.Primary || x.BackupCPUSeconds != y.BackupCPUSeconds || x.FailedAttempts != 0 {
		t.Fatalf("oracle changed placement: %+v %+v", x, y)
	}
}

func TestAuthorityNoWaitMatchesExactIndex(t *testing.T) {
	h, s, cap := fleet(100)
	a := trace(10000, cap, s, 71, "burst")
	x, err := runAuthority(h, s, a, cap, "burst", "authority", 71, 1000, 8000, 0, 0, 16, 0)
	if err != nil {
		t.Fatal(err)
	}
	y, err := run(h, s, a, cap, "burst", "indexed", 71, 30000, 1000, 8000, 500, 250, 1000, 101, 16)
	if err != nil {
		t.Fatal(err)
	}
	if x.Primary != y.Primary || x.BackupCPUSeconds != y.BackupCPUSeconds || x.P99StartMS != y.P99StartMS || x.FailedAttempts != 0 {
		t.Fatalf("authority=%+v index=%+v", x, y)
	}
}
