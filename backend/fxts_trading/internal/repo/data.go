package repo

import (
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_trading/internal/model"
)

// The data block of an OK event is assembled here, in one place per command family,
// so the numbers a command reports are the same numbers whether it was resolved by
// the batch path or the one-at-a-time path — the two paths are allowed to differ in
// how they decide, never in what they answer with.
//
// Money crosses to the wire through wire.NewAmount, which rounds to the contract's
// scale: a value read from numeric(38,10) is already at that scale, and a value this
// service computed is rounded once, here, at the edge (fxts_common/docs/adr/0005).

// placeData is what an accepted PLACE_ORDER reports: the order as it was written,
// priced at the quote it was matched against and margined at that price.
func placeData(orderID uuid.UUID, symbol, side string, amount int64, price, margin wire.Money) wire.PlaceOrderData {
	return wire.PlaceOrderData{
		OrderID:    orderID.String(),
		Symbol:     symbol,
		Side:       side,
		Amount:     amount,
		OrderQuote: wire.NewAmount(price),
		Margin:     wire.NewAmount(margin),
	}
}

// closeData is what an accepted close reports.
//
// post is nil for a replay: the close row a redelivered command reads says what was
// credited, not what the account holds now, so its post-state is absent rather than
// guessed at. wire renders the absent pair as the fields missing, which is the truth
// the reader can tell apart from a balance that happens to be zero.
func closeData(closeID, orderID uuid.UUID, symbol string, quote, change, margin wire.Money, post *moneyPair) wire.CloseData {
	d := wire.CloseData{
		CloseID:        closeID.String(),
		OrderID:        orderID.String(),
		Symbol:         symbol,
		CloseQuote:     wire.NewAmount(quote),
		BalanceChange:  wire.NewAmount(change),
		MarginReturned: wire.NewAmount(margin),
	}
	if post != nil {
		d.BalanceAfter = optional(post.Balance)
		d.QuotaAfter = optional(post.Quota)
	}
	return d
}

// accountData is what an account command reports once its row is durable.
//
// duplicate marks a redelivered CREATE_ACCOUNT: the caller is told its command was
// already applied rather than being handed a balance it cannot tell apart from one
// this command created.
func accountData(account uuid.UUID, post moneyPair, it model.Item, duplicate bool) wire.AccountData {
	return wire.AccountData{
		AccountID:    account.String(),
		BalanceAfter: wire.NewAmount(post.Balance),
		QuotaAfter:   wire.NewAmount(post.Quota),
		Delta:        delta(it),
		Duplicate:    duplicate,
	}
}

// delta is the money an UPDATE_BALANCE moved, carried only for that command type:
// an account event for another command has no delta to report, and the field is
// omitted rather than rendered as zero.
func delta(it model.Item) *wire.Amount {
	if it.Kind != model.KindUpdate {
		return nil
	}
	return optional(it.Delta)
}

// optional publishes a money value in a field a reader may see missing.
func optional(m wire.Money) *wire.Amount {
	a := wire.NewAmount(m)
	return &a
}
