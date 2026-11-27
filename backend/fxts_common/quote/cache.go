// Package quote holds the process-wide price snapshot that every account and
// every worker reads.
//
// Reads are lock-free: the map behind an atomic.Pointer is replaced wholesale by
// the single quote consumer, which runs a few times per second. That is a
// deliberate copy-on-write trade — a handful of symbols copied ~3 times/sec is
// nothing, and it removes the one lock that every command path would otherwise
// take thousands of times per second.
package quote

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/kurotail/fxts_common/wire"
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
// not the cache's: an old quote is still the newest one we have.
func (c *Cache) Get(symbol string) (wire.Quote, bool) {
	q, ok := (*c.ptr.Load())[symbol]
	return q, ok
}

// Len reports how many symbols are priced.
func (c *Cache) Len() int { return len(*c.ptr.Load()) }
