package model

import (
	"errors"
	"time"
	"uuid"

	"fxts_trading/internal/money"
)

// What follows is the vocabulary a command becomes once it is ready for the
// database, and the answer the database gives back.
//
// It lives here rather than in internal/exec because both sides of the seam need
// it: the engine prepares items and reads outcomes, the repository decides them.
// Owning it in model keeps that seam acyclic — exec never imports repo, and repo
// never imports exec (docs/ARCHITECTURE.md).

// Kind selects which database operation an item needs.
type Kind int

const (
	KindPlace Kind = iota
	KindClose
	KindCreate
	KindUpdate
	KindDelete
)

// KindForCommand maps a command type to its database operation. CLOSE_ORDER and
// FORCE_CLOSE share one path: they differ in who may send them, not in arithmetic.
func KindForCommand(ct CommandType) Kind {
	switch ct {
	case PlaceOrder:
		return KindPlace
	case CloseOrder, ForceClose:
		return KindClose
	case CreateAccount:
		return KindCreate
	case UpdateBalance:
		return KindUpdate
	case DeleteAccount:
		return KindDelete
	}
	return KindPlace
}

// Item is a validated command with everything the database call needs already
// computed: the price it was priced at, the margin it locks, the quote it closes
// against. Nothing downstream reads the quote cache again, so an item's outcome
// is determined entirely by the item plus the row state.
type Item struct {
	Command Command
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

// Outcome is the resolved result of one item: durable, refused, or failed.
type Outcome struct {
	Item   Item
	Status Status
	Code   Code
	Err    error
	Data   any
}

// OK marks a committed command.
func OK(item Item, data any) Outcome {
	return Outcome{Item: item, Status: StatusOK, Data: data}
}

// Rejected marks a business refusal: replaying it cannot succeed.
func Rejected(item Item, r Reject) Outcome {
	return Outcome{Item: item, Status: StatusRejected, Code: r.Code, Err: r}
}

// Failed marks an infrastructure failure after retries: replaying it may work.
func Failed(item Item, err error) Outcome {
	return Outcome{Item: item, Status: StatusFailed, Code: CodeInternal, Err: err}
}

// QuoteAt looks up a price at a given instant. It returns a Reject when
// there is no quote (NO_QUOTE) or the newest one is too old (QUOTE_STALE), so the
// caller can answer with the right error code rather than a generic failure.
//
// The instant is passed in because a close must be priced at the moment its
// transaction runs, not at the moment the message arrived: pricing from a
// snapshot held across a queue would credit a price that had already moved.
type QuoteAt func(symbol string, now time.Time) (Quote, error)

// ErrRollback says a batch transaction was rolled back because a guard refused
// something in it. It is not an infrastructure error: the batch is replayed one
// item at a time so each command gets its own precise reason, and no retry is
// attempted.
var ErrRollback = errors.New("model: batch rolled back")
