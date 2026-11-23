package main

import (
	"testing"
	"uuid"
)

// shardOf is the only thing keeping the generator's workload legal: every command
// for one account must reach the same publish worker, or a close can leave before
// the place it names and the service correctly rejects it.

func TestShardOfIsStable(t *testing.T) {
	ids := make([]uuid.UUID, 200)
	for i := range ids {
		ids[i] = uuid.NewV7()
	}

	for _, id := range ids {
		first := shardOf(id)
		for range 10 {
			if shardOf(id) != first {
				t.Fatalf("shardOf(%v) changed between calls: %d then %d", id, first, shardOf(id))
			}
		}
	}
}

func TestShardOfSpreadsAccounts(t *testing.T) {
	const shards = 8

	// Real account ids are UUIDv7, so the low bits carry the random tail rather
	// than a counter. A hash that put every account in one shard would make the
	// generator's rate the throughput of a single worker.
	seen := make(map[uint64]int, shards)
	for range 2000 {
		seen[shardOf(uuid.NewV7())%shards]++
	}

	if len(seen) != shards {
		t.Fatalf("only %d of %d shards used: %v", len(seen), shards, seen)
	}
	for shard, n := range seen {
		if n < 100 {
			t.Fatalf("shard %d got %d of 2000 accounts, expected a roughly even spread: %v", shard, n, seen)
		}
	}
}
