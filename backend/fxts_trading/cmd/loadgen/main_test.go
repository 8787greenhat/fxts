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

// symbolNames is capped on purpose. A batch that carries one symbol twice gets its
// second entry discarded as not newer, so a run configured for more symbols than exist
// would report the cache dropping quotes when it is the generator repeating them.

func TestSymbolNamesAreDistinct(t *testing.T) {
	seen := make(map[string]bool, len(currencyPairs))
	for _, s := range symbolNames(len(currencyPairs)) {
		if seen[s] {
			t.Fatalf("symbol %s appears twice in one run's symbol list", s)
		}
		seen[s] = true
	}
}

func TestSymbolNamesCapped(t *testing.T) {
	for _, want := range []int{1, 3, len(currencyPairs), len(currencyPairs) + 12, 500} {
		got := symbolNames(want)
		if len(got) > len(currencyPairs) {
			t.Fatalf("symbolNames(%d) returned %d symbols, the cap is %d", want, len(got), len(currencyPairs))
		}
		if len(got) != min(want, len(currencyPairs)) {
			t.Fatalf("symbolNames(%d) returned %d symbols, want %d", want, len(got), min(want, len(currencyPairs)))
		}
		if len(got) == 0 {
			t.Fatalf("symbolNames(%d) returned nothing, so a run would have no price to trade", want)
		}
	}
}

// The startup gate refuses a topic nobody created (docs/adr/fxts_trading/0017), so the
// list a run is gated on has to be the list it touches. A price feed that is gated on the
// command topics would refuse a stack it can feed perfectly well, naming topics the run
// never opens.

func TestGatedTopicsFollowsTheMode(t *testing.T) {
	c := envConfig{
		orders:   "fx.orders",
		accounts: "fx.accounts",
		quotes:   "fx.quotes",
		trades:   "fx.trades",
	}

	feed := gatedTopics(c, false)
	if len(feed) != 1 || feed[0] != "fx.quotes" {
		t.Fatalf("a price feed is gated on %v, want only fx.quotes", feed)
	}

	run := gatedTopics(c, true)
	if len(run) != 4 {
		t.Fatalf("a measured run is gated on %v, want the four topics it publishes to and reads", run)
	}
	for _, want := range []string{"fx.orders", "fx.accounts", "fx.quotes", "fx.trades"} {
		found := false
		for _, got := range run {
			if got == want {
				found = true
			}
		}
		if !found {
			t.Fatalf("a measured run is not gated on %s: %v", want, run)
		}
	}
}
