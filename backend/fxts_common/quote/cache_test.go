package quote

import (
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// batch builds a quote message the way ParseQuoteBatch hands one to the cache: every
// price carries the message's own timestamp, so which of two batches wins is decided
// by time, not by the order they happened to arrive in. The text fields carry the
// spelling the producer sent, which is what a stream forwards rather than the price.
func batch(at time.Time, quotes ...entry) wire.QuoteBatch {
	b := wire.QuoteBatch{Timestamp: at.UnixNano()}
	for _, q := range quotes {
		ask := wire.NewAmount(decimal.RequireFromString(q.ask))
		bid := wire.NewAmount(decimal.RequireFromString(q.bid))
		b.Quotes = append(b.Quotes, wire.Quote{
			Symbol:    q.symbol,
			Ask:       ask,
			Bid:       bid,
			AskText:   q.ask,
			BidText:   q.bid,
			Timestamp: at.UnixNano(),
		})
	}
	return b
}

type entry struct {
	symbol, ask, bid string
}

func euusd(ask, bid string) entry { return entry{"EURUSD", ask, bid} }

func usdjpy(ask, bid string) entry { return entry{"USDJPY", ask, bid} }

// samePrice compares the value rather than its printed form: a decimal keeps the
// scale it was parsed with, so "1.08500" and "1.085" print differently and are
// still the same price.
func samePrice(t *testing.T, got wire.Amount, want string) {
	t.Helper()
	require.True(t, got.Equal(decimal.RequireFromString(want)), "want %s, got %s", want, got)
}

func TestApplyKeepsTheNewestQuotePerSymbol(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)

	applied, discarded := c.Apply(batch(now, euusd("1.08512", "1.08500")), time.Second, now)
	require.Equal(t, 1, applied)
	require.Equal(t, 0, discarded)

	q, ok := c.Get("EURUSD")
	require.True(t, ok)
	samePrice(t, q.Ask, "1.08512")
	samePrice(t, q.Bid, "1.08500")
	require.Equal(t, now.UnixNano(), q.Timestamp)

	_, ok = c.Get("GBPUSD")
	require.False(t, ok, "an unpriced symbol is a NO_QUOTE, not a zero price")

	// A later message replaces it.
	applied, _ = c.Apply(batch(now.Add(time.Millisecond), euusd("1.08530", "1.08518")), time.Second, now)
	require.Equal(t, 1, applied)

	q, _ = c.Get("EURUSD")
	samePrice(t, q.Ask, "1.08530")
	require.Equal(t, now.Add(time.Millisecond).UnixNano(), q.Timestamp)
}

func TestApplyIsOrderedByTimestampNotArrival(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)

	_, _ = c.Apply(batch(now.Add(2*time.Millisecond), euusd("1.08600", "1.08588")), time.Second, now)

	// A late-arriving message about an older market is what a broker replays after
	// a rebalance. Keeping it would move a price backwards.
	applied, discarded := c.Apply(batch(now, euusd("1.08500", "1.08488")), time.Second, now)
	require.Equal(t, 0, applied)
	require.Equal(t, 1, discarded)

	q, _ := c.Get("EURUSD")
	samePrice(t, q.Ask, "1.08600")

	// The same timestamp is the same market, so a second copy of it adds nothing.
	applied, discarded = c.Apply(batch(now.Add(2*time.Millisecond), euusd("1.08550", "1.08540")), time.Second, now)
	require.Equal(t, 0, applied, "an equal timestamp is not newer, so it cannot overwrite a price")
	require.Equal(t, 1, discarded)
}

func TestApplyMergesWithoutLosingOtherSymbols(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)

	_, _ = c.Apply(batch(now, euusd("1.08512", "1.08500"), entry{"GBPUSD", "0.78010", "0.77998"}), time.Second, now)
	require.Equal(t, 2, c.Held())

	applied, _ := c.Apply(batch(now.Add(time.Millisecond), entry{"GBPUSD", "0.78020", "0.78008"}), time.Second, now)
	require.Equal(t, 1, applied)
	require.Equal(t, 2, c.Held())

	q, _ := c.Get("EURUSD")
	samePrice(t, q.Ask, "1.08512")
}

func TestApplyRefusesAMessageFromTheFuture(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)

	applied, discarded := c.Apply(batch(now.Add(2*time.Second), euusd("1.08512", "1.08500")), time.Second, now)
	require.Equal(t, 0, applied)
	require.Equal(t, 1, discarded)
	require.Equal(t, 0, c.Held(),
		"a producer with a broken clock must not be able to pin a price that never goes stale")

	// A little ahead is normal between machines and is still a price we should hold.
	applied, _ = c.Apply(batch(now.Add(500*time.Millisecond), euusd("1.08512", "1.08500")), time.Second, now)
	require.Equal(t, 1, applied)
}

func TestApplyOfAnEmptyMessageChangesNothing(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)
	_, _ = c.Apply(batch(now, euusd("1.08512", "1.08500")), time.Second, now)

	applied, discarded := c.Apply(wire.QuoteBatch{Timestamp: now.UnixNano()}, time.Second, now)
	require.Equal(t, 0, applied)
	require.Equal(t, 0, discarded)
	require.Equal(t, 1, c.Held())
}

// Held counts a symbol whose feed has gone quiet; that is the whole point of
// having it beside a freshness check — the gap between the two numbers is what
// says the feed stopped rather than the price moved away.
func TestHeldCountsSymbolsWhoseFeedStopped(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)

	applied, _ := c.Apply(batch(now, euusd("1.08512", "1.08500"), usdjpy("153.400", "153.380")), time.Second, now)
	require.Equal(t, 2, applied)

	// The feed moves for one symbol only; the other keeps its old price.
	applied, discarded := c.Apply(batch(now.Add(time.Minute), euusd("1.08515", "1.08503")), time.Second, now.Add(time.Minute))
	require.Equal(t, 1, applied)
	require.Equal(t, 0, discarded)

	require.Equal(t, 2, c.Held(), "a price nobody has refreshed is still a price held")

	// What a caller with a ten-second deadline sees: EURUSD is inside it, USDJPY
	// is not. That comparison is the caller's, from the timestamp Get hands back.
	maxAge := 10 * time.Second
	age := func(symbol string, at time.Time) time.Duration {
		q, ok := c.Get(symbol)
		require.True(t, ok, symbol)
		return at.Sub(time.Unix(0, q.Timestamp))
	}
	require.LessOrEqual(t, age("EURUSD", now.Add(time.Minute)), maxAge)
	require.Greater(t, age("USDJPY", now.Add(time.Minute)), maxAge,
		"the symbol whose feed stopped is the one a caller cannot price with")
}

// Entries is what a snapshot answers from: every symbol held, each with the
// timestamp that says how old it is. The symbol whose feed stopped is here as well
// — filtering by age is the caller's rule, and this is the list it filters.
func TestEntriesReturnsEverySymbolHeld(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)
	require.Empty(t, c.Entries(), "a cache that has seen nothing has nothing to answer with")

	_, _ = c.Apply(batch(now, euusd("1.08512", "1.08500"), usdjpy("153.400", "153.380")), time.Second, now)
	// USDJPY moves again; EURUSD goes quiet, so its entry keeps the older stamp.
	_, _ = c.Apply(batch(now.Add(time.Minute), usdjpy("153.410", "153.390")), time.Second, now.Add(time.Minute))

	entries := c.Entries()
	require.Len(t, entries, 2, "one entry per symbol held, not one per batch")

	ages := map[string]time.Duration{}
	texts := map[string]string{}
	for _, q := range entries {
		ages[q.Symbol] = now.Add(time.Minute).Sub(time.Unix(0, q.Timestamp))
		texts[q.Symbol] = q.AskText
	}
	require.Equal(t, time.Minute, ages["EURUSD"], "the quiet symbol is returned, and says how old it is")
	require.Zero(t, ages["USDJPY"])
	require.Equal(t, "1.08512", texts["EURUSD"], "the snapshot forwards what the producer wrote, not a rounding of it")

	// The slice is the caller's to reorder: a stream that sorts symbols for a frame
	// must not be arranging the map the next merge reads.
	entries[0], entries[1] = entries[1], entries[0]
	require.Len(t, c.Entries(), 2)
}

// OldestAge is the earliest warning a feed has gone quiet: it climbs while every
// price is still usable, so an alert on it fires before anything is refused.
func TestOldestAgeReportsTheStalestQuoteHeld(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)

	require.Zero(t, c.OldestAge(now), "nothing held has no age")

	_, _ = c.Apply(batch(now, euusd("1.08512", "1.08500")), time.Second, now)
	_, _ = c.Apply(batch(now.Add(30*time.Second), usdjpy("153.400", "153.380")), time.Second, now.Add(30*time.Second))

	require.Equal(t, 60*time.Second, c.OldestAge(now.Add(time.Minute)),
		"the EURUSD quote is a minute old, and that is the oldest thing held")

	// A newer batch for the quiet symbol moves the number down: the gauge says
	// something about the feed, not about how long the process has been running.
	_, _ = c.Apply(batch(now.Add(time.Minute), euusd("1.08515", "1.08503")), time.Second, now.Add(time.Minute))
	require.Equal(t, 30*time.Second, c.OldestAge(now.Add(time.Minute)))
}

func TestAnOldQuoteIsStillTheNewestOneWeHave(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)
	_, _ = c.Apply(batch(now, euusd("1.08512", "1.08500")), time.Second, now)

	// Freshness is the caller's question. This is the quote that makes QUOTE_STALE
	// possible rather than NO_QUOTE.
	q, ok := c.Get("EURUSD")
	require.True(t, ok)
	require.Greater(t, time.Since(time.Unix(0, q.Timestamp)), time.Second,
		"the cache expires nothing: the engine decides what is too old to trade")
}

// A reader thousands of times a second against a writer a few times a second is
// the whole design of this type, so it is the thing worth testing under -race.
func TestReadersNeverSeeAPartialSnapshot(t *testing.T) {
	c := NewCache()
	now := time.Unix(1_700_000_000, 0)
	_, _ = c.Apply(batch(now, euusd("1.08512", "1.08500")), time.Second, now)

	// Every price this test publishes, printed the way a reader would see it.
	valid := []string{"1.08512", "1.08530", "1.08550"}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				q, ok := c.Get("EURUSD")
				if ok {
					// assert, not require: a failed assertion in a goroutine cannot
					// stop the test, and a torn snapshot is exactly what this checks.
					assert.Contains(t, valid, q.Ask.StringFixed(5))
				}
				_ = c.Held()
			}
		}()
	}

	for i := 0; i < 200; i++ {
		at := now.Add(time.Duration(i) * time.Millisecond)
		c.Apply(batch(at, euusd("1.08530", "1.08518"), entry{"GBPUSD", "0.78", "0.77"}), time.Second, now)
		c.Apply(batch(at, euusd("1.08550", "1.08538")), time.Second, now)
		c.Apply(batch(at, euusd("1.08512", "1.08500")), time.Second, now)
	}

	close(stop)
	wg.Wait()
}

func BenchmarkGet(b *testing.B) {
	c := NewCache()
	now := time.Now()
	_, _ = c.Apply(batch(now, euusd("1.08512", "1.08500")), time.Second, now)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.Get("EURUSD")
	}
}
