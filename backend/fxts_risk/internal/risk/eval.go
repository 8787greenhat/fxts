// Package risk decides which accounts are below the stop-out level and asks for
// their positions to be closed.
//
// The arithmetic is exact decimal throughout and copied from fxts_trading's close
// formulas, so that a position this engine prices at a loss is a position trading
// credits at the same loss. Margin Level is Equity over Used Margin, and the
// comparison that ends a position's life is `level <= STOPOUT_LEVEL` — inclusive,
// because a level exactly at the threshold is the level at which the engine acts.
//
// See GLOSSARY.md for the vocabulary and docs/fxts_risk/ARCHITECTURE.md for how a pass is
// triggered.
package risk

import (
	"sort"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/state"
)

// Cause is why an account was not decided. Two causes, one state: Undecided.
type Cause string

const (
	// CauseUnpriced: the account holds a symbol this process has no fresh price
	// for. Not exempt and not safe — undecided until a price arrives.
	CauseUnpriced Cause = "UNPRICED"
	// CauseUnknown: the account's Balance has never been told to this process.
	// Assuming zero would close a freshly provisioned account on its first tick.
	CauseUnknown Cause = "UNKNOWN"
	// CauseNoPositions: the account holds nothing, so there is nothing to divide
	// by and no Level to compare. Decided, trivially, and never closed.
	CauseNoPositions Cause = "NO_POSITIONS"
)

// Verdict is one account's answer to "should anything of yours be closed?".
type Verdict struct {
	Account *state.Account
	Level   wire.Money
	Equity  wire.Money
	Used    wire.Money
	// Breach is Level <= StopoutLevel, and meaningful only when Cause is empty:
	// an Undecided account has no Level at all.
	Breach bool
	// Cause names why no Level was computed, empty when one was.
	Cause Cause
	// Missing are the symbols held with no fresh price, so a WARN can name what is
	// absent rather than merely say something is.
	Missing []string
}

// ClosePrice is the price a position settles at: a long buys back at the ask, a
// short sells into the bid. This mirrors fxts_trading's rule
// (internal/repo/batch.go's closePrice) rather than re-deriving it — pricing a close at the
// other side of the book would make this engine's Level disagree with the credit
// trading actually posts.
func ClosePrice(side string, q wire.Quote) wire.Money {
	if side == wire.SideSell {
		return q.Bid.Money
	}
	return q.Ask.Money
}

// UnrealizedPnL is what a position would gain or lose if it closed now: the move
// from the price the order opened at to the price it would close at, times the
// amount, inverted for a short.
//
// The margin is deliberately absent. It sits in quota, not in balance, so it is
// neither part of Equity nor part of a PnL — that is the difference between Equity
// and Quota, and getting it wrong would double-count the locked margin.
func UnrealizedPnL(p state.Position, q wire.Quote) wire.Money {
	move := ClosePrice(p.Side, q).Sub(p.Quote)
	if p.Side == wire.SideSell {
		move = move.Neg()
	}
	return move.Mul(wire.FromInt(p.Amount))
}

// Evaluate decides one account against the prices this process holds.
//
// Division is DivRound at ten decimal places, the precision the money columns
// store: an exact quotient of two decimals can be non-terminating, and a Level
// that cannot divide would otherwise be a Level nobody can compare.
func Evaluate(a *state.Account, cache *quote.Cache, maxAge time.Duration, stopout wire.Money, now time.Time) Verdict {
	v := Verdict{Account: a}

	if !a.Known {
		v.Cause = CauseUnknown
		return v
	}

	used := a.UsedMargin()
	v.Used = used
	if !used.IsPositive() {
		v.Cause = CauseNoPositions
		return v
	}

	// Positions are summed in id order so the same book gives the same Equity to
	// the last digit, whichever order the map happens to iterate in. Decimal
	// addition is exact, so this is about readability rather than accuracy — but a
	// logged Equity that a reader cannot reproduce is worse than no log at all.
	equity := a.Balance
	missing := make([]string, 0, len(a.Positions))
	for _, p := range sortedPositions(a) {
		q, ok := cache.Get(p.Symbol)
		if !ok || tooOld(q, maxAge, now) {
			missing = append(missing, p.Symbol)
			continue
		}
		equity = equity.Add(UnrealizedPnL(p, q))
	}
	if len(missing) > 0 {
		// One missing symbol makes the whole account undecided. Pricing the
		// positions we can see and treating the one we cannot as flat would
		// understate Equity, and understating Equity closes positions that
		// should have stayed open.
		v.Cause = CauseUnpriced
		v.Missing = missing
		return v
	}

	v.Equity = equity
	v.Level = equity.DivRound(used, 10)
	v.Breach = !v.Level.GreaterThan(stopout)
	return v
}

// tooOld says a price this process is holding is too old to price a position with.
//
// The cache deliberately does not answer this: it returns the newest quote it has,
// and how old is too old depends on what the price is for. Here the answer is
// absolute — an out-of-date price makes the account Undecided, the same as having no
// price at all, because deciding a liquidation against a price nobody can vouch for
// closes a position on a number that may already be wrong. A maxAge of zero turns
// the rule off, which is what a test that wants every held quote usable asks for.
func tooOld(q wire.Quote, maxAge time.Duration, now time.Time) bool {
	if maxAge <= 0 {
		return false
	}
	return now.Sub(time.Unix(0, q.Timestamp)) > maxAge
}

// sortedPositions returns an account's positions in order_id order.
func sortedPositions(a *state.Account) []state.Position {
	out := make([]state.Position, 0, len(a.Positions))
	for _, p := range a.Positions {
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].OrderID.Compare(out[j].OrderID) < 0 })
	return out
}
