package risk

import (
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/state"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// half is the stop-out level under test, written as a decimal so the boundary is
// exact rather than a float that rounds near it.
var half = decimal.RequireFromString("0.5")

func TestEvaluateLevelBoundary(t *testing.T) {
	// One account, one position, chosen so the Level lands exactly on the
	// threshold: balance 1000, a BUY of 10000 at 1.1 with margin 1100, and an ask
	// 0.045 below the entry — an unrealized loss of 450, leaving Equity of 550 over
	// Used Margin of 1100.
	base := func() *state.Account {
		return &state.Account{
			ID: uuid.NewV7(), Known: true,
			Balance: decimal.RequireFromString("1000"),
			Positions: map[uuid.UUID]state.Position{
				uuid.MustParse("019e0000-0000-7000-8000-000000000001"): {
					OrderID: uuid.MustParse("019e0000-0000-7000-8000-000000000001"),
					Symbol:  "EURUSD", Side: wire.SideBuy, Amount: 10000,
					Quote:  decimal.RequireFromString("1.1000000000"),
					Margin: decimal.RequireFromString("1100.0000000000"),
				},
			},
		}
	}

	tests := []struct {
		name   string
		ask    string
		breach bool
		level  string
	}{
		{
			name:   "exactly at the threshold breaches",
			ask:    "1.0550000000",
			breach: true,
			level:  "0.5000000000",
		},
		{
			name:   "one tick below the threshold breaches",
			ask:    "1.0549999999", // Equity 549.999999 over margin 1100
			breach: true,
			level:  "0.4999999991",
		},
		{
			name:   "one tick above the threshold does not",
			ask:    "1.0550000001", // Equity 550.000001 over margin 1100
			breach: false,
			level:  "0.5000000009",
		},
		{
			name:   "a level of zero breaches",
			ask:    "1.0100000000", // Equity 100, so Level 0.0909090909
			breach: true,
			level:  "0.0909090909",
		},
		{
			name:   "a negative Equity breaches",
			ask:    "0.9000000000", // Equity -1000, so the account owes more than it holds
			breach: true,
			level:  "-0.9090909091",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cache := quote.NewCache()
			now := time.Unix(1_700_000_000, 0)
			cache.Apply(wire.QuoteBatch{
				Timestamp: now.UnixNano(),
				Quotes: []wire.Quote{{
					Symbol:    "EURUSD",
					Ask:       wire.NewAmount(decimal.RequireFromString(tc.ask)),
					Bid:       wire.NewAmount(decimal.RequireFromString(tc.ask).Sub(decimal.RequireFromString("0.0001"))),
					Timestamp: now.UnixNano(),
				}},
			}, quoteMaxSkew, now)

			v := Evaluate(base(), cache, time.Second, half, now)
			require.Empty(t, v.Cause, "expected a decision, got %s", v.Cause)
			require.Equal(t, tc.breach, v.Breach)
			require.Equal(t, tc.level, v.Level.StringFixed(10))
		})
	}
}

// A quote older than QuoteMaxAge is not a price. Pricing against it would decide a
// liquidation against a market that stopped reporting, so the account is Unpriced.
func TestEvaluateRejectsStaleQuote(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := quote.NewCache()
	cache.Apply(wire.QuoteBatch{
		Timestamp: now.Add(-2 * time.Second).UnixNano(),
		Quotes: []wire.Quote{{
			Symbol:    "EURUSD",
			Ask:       wire.NewAmount(decimal.RequireFromString("1.055")),
			Bid:       wire.NewAmount(decimal.RequireFromString("1.0549")),
			Timestamp: now.Add(-2 * time.Second).UnixNano(),
		}},
	}, quoteMaxSkew, now)

	a := account(state.Position{
		OrderID: uuid.NewV7(), Symbol: "EURUSD", Side: wire.SideBuy,
		Amount: 10000, Quote: decimal.RequireFromString("1.1"),
		Margin: decimal.RequireFromString("1100"),
	})

	v := Evaluate(a, cache, time.Second, half, now)
	require.Equal(t, CauseUnpriced, v.Cause)
	require.Equal(t, []string{"EURUSD"}, v.Missing)
	require.False(t, v.Breach, "an Undecided account must never be closed")
	require.True(t, v.Level.IsZero())
}

// One missing symbol makes the whole account Undecided, including positions that do
// have prices: treating the unpriced one as flat would understate Equity and close
// positions that should have stayed open.
func TestEvaluateOneMissingSymbolDecidesNothing(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := quote.NewCache()
	cache.Apply(wire.QuoteBatch{
		Timestamp: now.UnixNano(),
		Quotes: []wire.Quote{{
			Symbol: "EURUSD", Ask: wire.NewAmount(decimal.RequireFromString("1.2")),
			Bid: wire.NewAmount(decimal.RequireFromString("1.199")), Timestamp: now.UnixNano(),
		}},
	}, quoteMaxSkew, now)

	a := &state.Account{
		ID: uuid.NewV7(), Known: true, Balance: decimal.RequireFromString("1000"),
		Positions: map[uuid.UUID]state.Position{
			uuid.MustParse("019e0000-0000-7000-8000-000000000001"): {
				OrderID: uuid.MustParse("019e0000-0000-7000-8000-000000000001"),
				Symbol:  "EURUSD", Side: wire.SideBuy, Amount: 1000,
				Quote: decimal.RequireFromString("1.1"), Margin: decimal.RequireFromString("110"),
			},
			uuid.MustParse("019e0000-0000-7000-8000-000000000002"): {
				OrderID: uuid.MustParse("019e0000-0000-7000-8000-000000000002"),
				Symbol:  "GBPUSD", Side: wire.SideBuy, Amount: 1000,
				Quote: decimal.RequireFromString("1.3"), Margin: decimal.RequireFromString("130"),
			},
		},
	}

	v := Evaluate(a, cache, time.Second, half, now)
	require.Equal(t, CauseUnpriced, v.Cause)
	require.Equal(t, []string{"GBPUSD"}, v.Missing)
	require.False(t, v.Breach)
}

// An account whose Balance has never been told to this process is Unknown, not
// broke. Deciding against an assumed zero would close a freshly provisioned
// account on its first price.
func TestEvaluateUnknownAccountIsNotBreached(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := quote.NewCache()
	cache.Apply(wire.QuoteBatch{Timestamp: now.UnixNano(), Quotes: []wire.Quote{{
		Symbol: "EURUSD", Ask: wire.NewAmount(decimal.RequireFromString("0.001")),
		Bid: wire.NewAmount(decimal.RequireFromString("0.0009")), Timestamp: now.UnixNano(),
	}}}, quoteMaxSkew, now)

	a := account(state.Position{
		OrderID: uuid.NewV7(), Symbol: "EURUSD", Side: wire.SideBuy, Amount: 10000,
		Quote: decimal.RequireFromString("1.1"), Margin: decimal.RequireFromString("1100"),
	})
	a.Known = false

	v := Evaluate(a, cache, time.Second, half, now)
	require.Equal(t, CauseUnknown, v.Cause)
	require.False(t, v.Breach)
}

func TestEvaluateNoPositionsHasNoLevel(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	a := &state.Account{ID: uuid.NewV7(), Known: true, Balance: decimal.RequireFromString("1000")}

	v := Evaluate(a, quote.NewCache(), time.Second, half, now)
	require.Equal(t, CauseNoPositions, v.Cause)
	require.False(t, v.Breach)
	require.True(t, v.Used.IsZero(), "Used Margin of zero means there is nothing to divide by")
}

// Margin is locked in quota, not spent from balance, so it is neither part of
// Equity nor part of a PnL. Adding it would turn every open position into a
// built-in loss and stop the book out on the first tick.
func TestEquityExcludesMargin(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := quote.NewCache()
	flat := decimal.RequireFromString("1.1000000000")
	cache.Apply(wire.QuoteBatch{Timestamp: now.UnixNano(), Quotes: []wire.Quote{{
		Symbol: "EURUSD", Ask: wire.NewAmount(flat), Bid: wire.NewAmount(flat), Timestamp: now.UnixNano(),
	}}}, quoteMaxSkew, now)

	a := account(state.Position{
		OrderID: uuid.NewV7(), Symbol: "EURUSD", Side: wire.SideBuy, Amount: 10000,
		Quote: flat, Margin: decimal.RequireFromString("1100"),
	})

	v := Evaluate(a, cache, time.Second, half, now)
	require.Equal(t, "1000.0000000000", v.Equity.StringFixed(10))
	require.Equal(t, "1100.0000000000", v.Used.StringFixed(10))
	require.Equal(t, "0.9090909091", v.Level.StringFixed(10))
	require.False(t, v.Breach)
}

// A long buys back at the ask and a short sells into the bid, which is trading's
// rule. Swapping them would make this engine's Level disagree with the credit
// trading posts.
func TestClosePriceUsesTheCorrectSideOfTheBook(t *testing.T) {
	q := wire.Quote{
		Symbol: "EURUSD",
		Ask:    wire.NewAmount(decimal.RequireFromString("1.1010")),
		Bid:    wire.NewAmount(decimal.RequireFromString("1.1000")),
	}
	require.Equal(t, "1.1010", ClosePrice(wire.SideBuy, q).StringFixed(4))
	require.Equal(t, "1.1000", ClosePrice(wire.SideSell, q).StringFixed(4))
}

func TestUnrealizedPnL(t *testing.T) {
	q := wire.Quote{
		Symbol: "EURUSD",
		Ask:    wire.NewAmount(decimal.RequireFromString("1.1010")),
		Bid:    wire.NewAmount(decimal.RequireFromString("1.1000")),
	}

	tests := []struct {
		name   string
		side   string
		amount int64
		entry  string
		want   string
	}{
		{
			name: "a long gains the move from entry to the ask",
			side: wire.SideBuy, amount: 10000, entry: "1.1000",
			want: "10.0000000000",
		},
		{
			name: "a long loses when the ask falls below entry",
			side: wire.SideBuy, amount: 10000, entry: "1.1050",
			want: "-40.0000000000",
		},
		{
			name: "a short is flat when the bid equals entry",
			side: wire.SideSell, amount: 10000, entry: "1.1000",
			want: "0.0000000000",
		},
		{
			name: "a short loses when the bid rises above entry",
			side: wire.SideSell, amount: 10000, entry: "1.0900",
			want: "-100.0000000000",
		},
		{
			name: "a short gains when the bid falls below entry",
			side: wire.SideSell, amount: 5000, entry: "1.1010",
			want: "5.0000000000",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := UnrealizedPnL(state.Position{
				Symbol: "EURUSD", Side: tc.side, Amount: tc.amount,
				Quote: decimal.RequireFromString(tc.entry),
			}, q)
			require.Equal(t, tc.want, got.StringFixed(10))
		})
	}
}

// A level that cannot divide exactly — 1 over 3 — must still be comparable rather
// than an error: DivRound at ten places is what makes it one.
func TestEvaluateDividesWithRounding(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	cache := quote.NewCache()
	flat := decimal.RequireFromString("1.0000000000")
	cache.Apply(wire.QuoteBatch{Timestamp: now.UnixNano(), Quotes: []wire.Quote{{
		Symbol: "EURUSD", Ask: wire.NewAmount(flat), Bid: wire.NewAmount(flat), Timestamp: now.UnixNano(),
	}}}, quoteMaxSkew, now)

	a := &state.Account{
		ID: uuid.NewV7(), Known: true, Balance: decimal.RequireFromString("1"),
		Positions: map[uuid.UUID]state.Position{
			uuid.MustParse("019e0000-0000-7000-8000-000000000003"): {
				OrderID: uuid.MustParse("019e0000-0000-7000-8000-000000000003"),
				Symbol:  "EURUSD", Side: wire.SideBuy, Amount: 1,
				Quote: flat, Margin: decimal.RequireFromString("3"),
			},
		},
	}

	v := Evaluate(a, cache, time.Second, half, now)
	require.Equal(t, "0.3333333333", v.Level.StringFixed(10))
	require.True(t, v.Breach)
}

func account(p state.Position) *state.Account {
	return &state.Account{
		ID: uuid.NewV7(), Known: true,
		Balance:   decimal.RequireFromString("1000"),
		Positions: map[uuid.UUID]state.Position{p.OrderID: p},
	}
}
