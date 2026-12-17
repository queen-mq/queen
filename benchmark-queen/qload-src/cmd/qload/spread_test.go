package main

import (
	"testing"

	"mqload/internal/core"
)

// One rr pass with -push-spread 10 writes every partition of every topic exactly once.
func TestSpreadBlocksCoverEveryPartitionOnce(t *testing.T) {
	cfg := &core.Config{Topics: 7, Partitions: 200, Loaders: 1, SpreadBlocks: 10, Dist: "rr"}
	pk, err := core.NewPicker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	w := pk.Worker(1)
	p := &producers{run: &core.Run{Cfg: cfg}, qf: &queenFlags{pushSpread: 10}}
	seen := map[[2]uint64]int{}
	units := 7 * 200 / 10
	for i := 0; i < units; i++ {
		top, ent := w.Pick(0)
		u := &core.Unit{Topic: top, Entity: ent, N: 100}
		for j := 0; j < u.N; j++ {
			seen[[2]uint64{uint64(top), p.partOf(u, j)}]++
		}
	}
	if len(seen) != 7*200 {
		t.Fatalf("one pass wrote %d distinct partitions, want %d", len(seen), 7*200)
	}
	for k, n := range seen {
		if n != 10 {
			t.Fatalf("partition %v got %d messages, want 10", k, n)
		}
	}
}
