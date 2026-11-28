// Package quote holds the process-wide price snapshot a service prices from.
//
// Reads are lock-free: the map behind an atomic.Pointer is replaced wholesale by
// the single quote consumer, which runs a few times per second. That is a
// deliberate copy-on-write trade — a handful of symbols copied ~3 times/sec is
// nothing, and it removes the one lock that every command path would otherwise
// take thousands of times per second.
//
// The cache answers one question — what is the newest price we hold for a symbol —
// and deliberately not the other one. How old is too old depends on what the price
// is for, so a caller that wants freshness compares the timestamp it got against
// its own deadline. Held and OldestAge are here because feed health is the same
// question whoever is reading it, and Entries is here because a stream that opens
// answers with every symbol at once rather than with the one it was asked about.
package quote

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// Cache is safe for concurrent readers and one writer.
type Cache struct {
	ptr atomic.Pointer[map[string]wire.Quote]
	mu  sync.Mutex // serializes the copy-on-write path
}

func NewCache() *Cache {
	c := &Cache{}
	empty := make(map[string]wire.Quote)
	c.ptr.Store(&empty)
	return c
}

// Apply merges a quote batch, last-wins by timestamp. Entries that are not newer
// than what we already hold are discarded, as are entries stamped too far in the
// future: a producer with a broken clock must not be able to pin a price.
//
// Returns how many symbols were updated and how many were discarded.
func (c *Cache) Apply(b wire.QuoteBatch, maxSkew time.Duration, now time.Time) (applied, discarded int) {
	if len(b.Quotes) == 0 {
		return 0, 0
	}
	future := time.Unix(0, b.Timestamp).Sub(now)
	if future > maxSkew {
		return 0, len(b.Quotes)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	current := *c.ptr.Load()
	next := make(map[string]wire.Quote, len(current)+len(b.Quotes))
	for symbol, q := range current {
		next[symbol] = q
	}
	for _, q := range b.Quotes {
		if existing, ok := next[q.Symbol]; ok && q.Timestamp <= existing.Timestamp {
			discarded++
			continue
		}
		next[q.Symbol] = q
		applied++
	}
	c.ptr.Store(&next)
	return applied, discarded
}

// Get returns the newest quote for a symbol. Freshness is the caller's question,
// not the cache's: an old quote is still the newest one we have, and two consumers
// of one feed can reasonably disagree about how old is too old.
func (c *Cache) Get(symbol string) (wire.Quote, bool) {
	q, ok := (*c.ptr.Load())[symbol]
	return q, ok
}

// Held reports how many symbols have a quote, fresh or not. A symbol whose feed
// has stopped updating is counted here and refused by a freshness check, and the
// gap between those two numbers is what says a feed has gone quiet.
func (c *Cache) Held() int { return len(*c.ptr.Load()) }

// Entries returns what the cache holds, one per symbol, in no particular order.
//
// It exists because a service that answers a snapshot needs every symbol at once,
// rather than one lookup per symbol a caller happens to ask about: fxts_gateway's
// quote stream sends a connection the prices it holds the moment it opens, and
// which symbols those are is the cache's fact, not the connection's.
//
// Freshness is still the caller's question — a stale symbol comes back too, with
// the timestamp that says how stale it is. The slice is a copy of the map's
// contents, so a caller may sort or filter it without touching what the next
// merge replaces.
func (c *Cache) Entries() []wire.Quote {
	current := *c.ptr.Load()
	out := make([]wire.Quote, 0, len(current))
	for _, q := range current {
		out = append(out, q)
	}
	return out
}

// OldestAge is the age of the stalest quote held, zero when nothing is held. It
// climbs before any caller runs out of usable price, so it is the number to alert
// on rather than the number of refusals.
func (c *Cache) OldestAge(now time.Time) time.Duration {
	var oldest int64
	for _, q := range *c.ptr.Load() {
		if oldest == 0 || q.Timestamp < oldest {
			oldest = q.Timestamp
		}
	}
	if oldest == 0 {
		return 0
	}
	return now.Sub(time.Unix(0, oldest))
}
