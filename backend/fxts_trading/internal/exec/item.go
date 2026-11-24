// Package exec turns decoded commands into database work: it prepares items,
// batches them per partition worker, applies them transactionally, drains a
// rolled-back batch one item at a time, and publishes the resulting status
// events.
//
// The whole point of this package is that a batch is an optimization, not a
// semantic. One transaction resolves a run of commands, and it answers each command
// it refuses on its own; a transaction that cannot resolve itself at all is rolled
// back and every command in it is replayed individually, in the order it arrived, so
// per-account event ordering survives the failure.
package exec

import (
	"time"
	"uuid"

	"fxts_trading/internal/model"
	"fxts_trading/internal/money"
)

// Kind selects which database operation an item needs.
type Kind int

const (
	KindPlace Kind = iota
	KindClose
	KindCreate
	KindUpdate
	KindDelete
)

// Item is a validated command with everything the database call needs already
// computed: the price it was priced at, the margin it locks, the quote it closes
// against. Nothing downstream reads the quote cache again, so an item's outcome
// is determined entirely by the item plus the row state.
type Item struct {
	Command model.Command
	Kind    Kind
	Account uuid.UUID

	// Published is when the broker says the command was produced. It is the start
	// of the latency the SLO is written against, which includes queue time — an
	// in-process timer cannot show you that.
	Published time.Time

	// PLACE_ORDER
	OrderID uuid.UUID
	Symbol  string
	Side    string
	Amount  int64
	Price   money.Money // recorded order_quote
	Margin  money.Money

	// CLOSE_ORDER / FORCE_CLOSE
	CloseID uuid.UUID
	// CloseQuote and BalanceChange are filled in by the apply, not by prepare:
	// they depend on the order row the transaction reads, which is the only
	// trustworthy source of the side, the amount and the price the order opened at.
	//
	// BalanceChange is the realized PnL only. Opening a position locks margin out
	// of quota and never touches balance, so closing must not credit the margin
	// back to balance either: it releases quota. See docs/MESSAGES.md.
	CloseQuote    money.Money
	BalanceChange money.Money

	// CREATE_ACCOUNT
	UserID  uuid.UUID
	Balance money.Money

	// UPDATE_BALANCE
	Delta money.Money
}

// KindForCommand maps a command type to its database operation. CLOSE_ORDER and
// FORCE_CLOSE share one path: they differ in who may send them, not in arithmetic.
func KindForCommand(ct model.CommandType) Kind {
	switch ct {
	case model.PlaceOrder:
		return KindPlace
	case model.CloseOrder, model.ForceClose:
		return KindClose
	case model.CreateAccount:
		return KindCreate
	case model.UpdateBalance:
		return KindUpdate
	case model.DeleteAccount:
		return KindDelete
	}
	return KindPlace
}

// Outcome is the resolved result of one item: durable, refused, or failed.
type Outcome struct {
	Item   Item
	Status model.Status
	Code   model.Code
	Err    error
	Data   any
}

// OK marks a committed command.
func OK(item Item, data any) Outcome {
	return Outcome{Item: item, Status: model.StatusOK, Data: data}
}

// Rejected marks a business refusal: replaying it cannot succeed.
func Rejected(item Item, r model.Reject) Outcome {
	return Outcome{Item: item, Status: model.StatusRejected, Code: r.Code, Err: r}
}

// Failed marks an infrastructure failure after retries: replaying it may work.
func Failed(item Item, err error) Outcome {
	return Outcome{Item: item, Status: model.StatusFailed, Code: model.CodeInternal, Err: err}
}
