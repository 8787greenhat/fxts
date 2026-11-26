// Package quote holds the price snapshot every account is priced from.
//
// Reads are lock-free: the map behind an atomic.Pointer is replaced wholesale by
// the single goroutine that applies quote batches. That is a deliberate
// copy-on-write trade — a handful of symbols copied a few times per second is
// nothing, and it removes the one lock the evaluation loop would otherwise take
// once per position per batch.
//
// The rules are fxts_trading's, copied rather than reimplemented: last-wins by
// timestamp, entries stamped too far in the future dropped, and no bound on the
// symbol set. A risk engine that disagrees with trading about what a valid price
// is would price something trading refuses.
package quote

import (
	"sync"
	"sync/atomic"
	"time"

	"fxts_risk/internal/model"
)

// MaxSkew is how far ahead of now a quote batch may be stamped and still be
// kept. A producer with a broken clock must not be able to pin a price: an
// unreplacable quote is a price that never moves, and every account holding
// that symbol would be decided against it forever. It mirrors trading's
// CMD_MAX_SKEW default, which is the same rule applied to commands.
const MaxSkew = 5 * time.Second

// Cache is safe for concurrent readers and one writer.
type Cache struct {
	ptr atomic.Pointer[map[string]model.Quote]
	mu  sync.Mutex // serializes the copy-on-write path
}

func NewCache() *Cache {
	c := &Cache{}
	empty := make(map[string]model.Quote)
	c.ptr.Store(&empty)
	return c
}

// Apply merges a quote batch, last-wins by timestamp. Entries that are not newer
// than what we already hold are discarded, as is a whole batch stamped too far
// in the future.
//
// It returns how many symbols were updated, how many were discarded, and whether
// the batch was rejected as a whole for its clock.
func (c *Cache) Apply(b model.QuoteBatch, now time.Time) (applied, discarded int, future bool) {
	if len(b.Quotes) == 0 {
		return 0, 0, false
	}
	if time.Unix(0, b.Timestamp).Sub(now) > MaxSkew {
		return 0, len(b.Quotes), true
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	current := *c.ptr.Load()
	next := make(map[string]model.Quote, len(current)+len(b.Quotes))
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
	return applied, discarded, false
}

// Get returns the newest quote for a symbol, and whether it is fresh enough to
// decide with. Freshness is asked here rather than by the caller because the
// same question is asked for every position on every tick, and "old but newest"
// is a state only this package can tell apart from "absent".
//
// A quote past maxAge is reported absent on purpose: pricing a position against
// a price the market stopped reporting is how a risk engine liquidates against a
// market that no longer exists.
func (c *Cache) Get(symbol string, maxAge time.Duration, now time.Time) (model.Quote, bool) {
	q, ok := (*c.ptr.Load())[symbol]
	if !ok {
		return model.Quote{}, false
	}
	if now.Sub(time.Unix(0, q.Timestamp)) > maxAge {
		return model.Quote{}, false
	}
	return q, ok
}

// Held reports how many symbols have a quote, fresh or not. A symbol that has
// stopped updating is counted here and missed by Get, which is the difference
// the fxts_risk_quote_symbols gauge and the Unpriced gauge exist to show.
func (c *Cache) Held() int { return len(*c.ptr.Load()) }

// OldestAge is the age of the stalest held quote, zero when nothing is held. It
// is the number that says "the feed has gone quiet" before any account is
// actually Unpriced.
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
