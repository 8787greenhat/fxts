package repo

import (
	"uuid"

	"fxts_trading/internal/model"
	"fxts_trading/internal/money"
)

// orderRow is what a close needs from an order: the row is the only trustworthy
// source of the side, the amount and the price the order opened at.
type orderRow struct {
	AccountID uuid.UUID
	Symbol    string
	Side      string
	Amount    int64
	Margin    money.Money
	Quote     money.Money
	Status    string
}

// verdict is one item's answer inside a batch, decided before the batch writes.
type verdict int

const (
	// vWrite is accepted: the item is written and its account is touched.
	vWrite verdict = iota
	// vEcho answers OK from a row that already exists, or from the first copy of the
	// same command in this flush. It writes nothing and moves no money.
	vEcho
	// vRefuse answers REJECTED with the guard that refused it.
	vRefuse
	// vWaiting is a place whose account's total demand is not yet known.
	vWaiting
	// vFollow is a second copy of one command inside this flush. It reports whatever
	// the copy that writes the row reported, which is settled by the time it is read.
	vFollow
)

// placeVerdict is a place's answer plus the data its OK carries.
type placeVerdict struct {
	state  verdict
	writer int
	item   model.Item
	data   model.PlaceOrderData
	reject model.Reject
}

// closeVerdict is a close's answer. It carries its own copy of the item because a
// close's symbol, side, amount and margin come from the order row, not the payload.
type closeVerdict struct {
	state  verdict
	writer int
	item   model.Item
	data   model.CloseData
	reject model.Reject
}

// accountState is the part of an account row a batch needs to decide an answer.
type accountState struct {
	status string
	quota  money.Money
}

// closeRow is the history of a position that has already been closed. Its close_id
// is what tells a redelivered CLOSE_ORDER from a second close of the same order.
type closeRow struct {
	CloseID uuid.UUID
	Symbol  string
	Amount  int64
	Quote   money.Money
	Change  money.Money
}

// moneyPair is the post-state a guarded UPDATE returned: what a row holds after this
// transaction wrote it, which is what an OK event reports.
type moneyPair struct {
	Balance money.Money
	Quota   money.Money
}
