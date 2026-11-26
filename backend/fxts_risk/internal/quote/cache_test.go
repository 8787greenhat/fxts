package quote

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"fxts_risk/internal/model"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

var base = time.Unix(1_700_000_000, 0)

func batch(ts time.Time, symbol, ask, bid string) model.QuoteBatch {
	return model.QuoteBatch{
		Timestamp: ts.UnixNano(),
		Quotes: []model.Quote{{
			Symbol:    symbol,
			Ask:       decimal.RequireFromString(ask),
			Bid:       decimal.RequireFromString(bid),
			Timestamp: ts.UnixNano(),
		}},
	}
}

func multi(ts time.Time, entries ...string) model.QuoteBatch {
	b := model.QuoteBatch{Timestamp: ts.UnixNano()}
	for i := 0; i+2 < len(entries); i += 3 {
		b.Quotes = append(b.Quotes, model.Quote{
			Symbol:    entries[i],
			Ask:       decimal.RequireFromString(entries[i+1]),
			Bid:       decimal.RequireFromString(entries[i+2]),
			Timestamp: ts.UnixNano(),
		})
	}
	return b
}

// Two batches for one symbol: the newer timestamp wins whichever order they
// arrived in, because fx.quotes is broadcast and partitions do not agree on a
// sequence. An older batch that arrives late must not reopen a closed price.
func TestApplyKeepsTheNewestTimestamp(t *testing.T) {
	c := NewCache()

	applied, discarded, future := c.Apply(batch(base.Add(200*time.Millisecond), "EURUSD", "1.0500", "1.0499"), base)
	require.Equal(t, 1, applied)
	require.Zero(t, discarded)
	require.False(t, future)

	applied, discarded, _ = c.Apply(batch(base, "EURUSD", "9.0000", "9.0000"), base)
	require.Zero(t, applied, "a late batch carrying an older stamp is not a price update")
	require.Equal(t, 1, discarded)

	q, ok := c.Get("EURUSD", time.Second, base)
	require.True(t, ok)
	require.Equal(t, "1.0500", q.Ask.StringFixed(4), "the newer stamp won, not the later arrival")

	applied, _, _ = c.Apply(batch(base.Add(400*time.Millisecond), "EURUSD", "1.0550", "1.0549"), base)
	require.Equal(t, 1, applied)
	q, _ = c.Get("EURUSD", time.Second, base)
	require.Equal(t, "1.0550", q.Ask.StringFixed(4))
}

// An equal timestamp is not newer. It is the same instant, so the value is
// identical either way, and what the discard protects is the applied count: the
// pass summary says how many prices moved, and a redelivered batch moving nothing
// would look like a market that is ticking.
func TestApplyDiscardsAnEqualTimestamp(t *testing.T) {
	c := NewCache()
	b := batch(base, "EURUSD", "1.0550", "1.0549")

	applied, _, _ := c.Apply(b, base)
	require.Equal(t, 1, applied)

	applied, discarded, _ := c.Apply(b, base.Add(time.Millisecond))
	require.Zero(t, applied)
	require.Equal(t, 1, discarded)
	require.Equal(t, 1, c.Held())
}

// A producer with a broken clock must not be able to pin a price. An unreplacable
// quote is a price that never moves, and every account holding that symbol would
// be decided against it for as long as the process runs.
func TestABatchTooFarAheadIsRejectedWhole(t *testing.T) {
	c := NewCache()

	applied, discarded, future := c.Apply(batch(base.Add(MaxSkew+time.Second), "EURUSD", "1.0550", "1.0549"), base)
	require.Zero(t, applied)
	require.Equal(t, 1, discarded)
	require.True(t, future, "the log line that names a clock problem comes from this flag")
	require.Zero(t, c.Held(), "nothing entered the cache")

	// The rejection must not poison the cache: a batch refused for its clock that
	// left nothing behind cannot hold the next batch out, or one producer's bad
	// clock would stop the price feed for every symbol.
	_, _, _ = c.Apply(batch(base.Add(time.Millisecond), "EURUSD", "1.0550", "1.0549"), base)
	require.Equal(t, 1, c.Held(), "the batch after the rejected one got in")
}

// Inside the skew window a batch is kept even though it is stamped slightly ahead
// of us: a producer whose clock runs a few hundred milliseconds fast is common, and
// refusing it would leave the book Unpriced for a rounding error.
func TestABatchWithinTheSkewWindowIsKept(t *testing.T) {
	c := NewCache()
	applied, _, future := c.Apply(batch(base.Add(MaxSkew-time.Millisecond), "EURUSD", "1.0550", "1.0549"), base)
	require.Equal(t, 1, applied)
	require.False(t, future)
}

// A quote past its age is reported absent rather than old: pricing a position
// against a price the market stopped reporting is how a risk engine liquidates
// against a market that no longer exists.
func TestGetRefusesAQuotePastItsAge(t *testing.T) {
	c := NewCache()
	_, _, _ = c.Apply(batch(base, "EURUSD", "1.0550", "1.0549"), base)

	q, ok := c.Get("EURUSD", time.Second, base.Add(900*time.Millisecond))
	require.True(t, ok)
	require.Equal(t, "1.0550", q.Ask.StringFixed(4))

	_, ok = c.Get("EURUSD", time.Second, base.Add(2*time.Second))
	require.False(t, ok, "the newest price is not a price once it has aged out")
	require.Equal(t, 1, c.Held(), "the symbol is still held, which is why Unpriced and absent are different gauges")
	require.Equal(t, 2*time.Second, c.OldestAge(base.Add(2*time.Second)))
}

func TestAnAbsentSymbolIsAbsent(t *testing.T) {
	c := NewCache()
	_, ok := c.Get("EURUSD", time.Second, base)
	require.False(t, ok)
	require.Zero(t, c.Held())
	require.Zero(t, c.OldestAge(base), "an empty cache has no oldest quote, so no age to alarm on")
}

// OldestAge is the earliest warning the feed has gone quiet: it names the stalest
// symbol rather than counting accounts, so it moves before any account is Unpriced.
func TestOldestAgeNamesTheStalestSymbol(t *testing.T) {
	c := NewCache()
	_, _, _ = c.Apply(multi(base, "EURUSD", "1.0550", "1.0549", "GBPUSD", "1.3000", "1.2999"), base)
	_, _, _ = c.Apply(batch(base.Add(500*time.Millisecond), "EURUSD", "1.0560", "1.0559"), base)

	require.Equal(t, time.Second, c.OldestAge(base.Add(time.Second)),
		"the gauge names the stalest symbol: GBPUSD has gone quiet while EURUSD is still ticking")

	eurusd, ok := c.Get("EURUSD", time.Second, base.Add(time.Second))
	require.True(t, ok, "the symbol still ticking is still a price")
	require.Equal(t, "1.0560", eurusd.Ask.StringFixed(4))

	// Exactly at the limit is still a price: the comparison is strictly greater
	// than, which is trading's rule and the difference between Unpriced and one
	// more tick of deciding.
	gbpusd, ok := c.Get("GBPUSD", time.Second, base.Add(time.Second))
	require.True(t, ok)
	require.Equal(t, "1.3000", gbpusd.Ask.StringFixed(4))

	_, ok = c.Get("GBPUSD", time.Second, base.Add(time.Second+time.Millisecond))
	require.False(t, ok, "one tick past the limit is undecided, not flat")
}

// Readers are lock-free by design: the evaluation loop asks this question once per
// position per pass, and a lock there is the one thing the copy-on-write map exists
// to avoid. Run it under -race, which is the only way this assertion means anything.
func TestReadersDoNotBlockTheWriter(t *testing.T) {
	c := NewCache()
	_, _, _ = c.Apply(batch(base, "EURUSD", "1.0550", "1.0549"), base)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					// A reader that ignores staleness deliberately: this is the
					// map-consistency question, not the freshness question.
					if _, ok := c.Get("EURUSD", time.Hour, base); !ok {
						panic("a held symbol vanished mid-flight")
					}
					c.Held()
				}
			}
		}()
	}

	for i := 1; i <= 200; i++ {
		applied, _, _ := c.Apply(batch(base.Add(time.Duration(i)*time.Millisecond), "EURUSD", fmt.Sprintf("1.05%02d", i%100), "1.0500"), base)
		require.Equal(t, 1, applied)
	}
	close(stop)
	wg.Wait()

	q, ok := c.Get("EURUSD", time.Hour, base)
	require.True(t, ok)
	require.Equal(t, "1.0500", q.Ask.StringFixed(4), "the last write is what a concurrent reader sees")
	require.Equal(t, 1, c.Held())
}
