package model

import (
	"time"
	"uuid"
)

// Order status values as the HTTP API renders them. fxts_trading stores 'OPEN'
// and 'CLOSED'. A command the gateway published but trading has not applied yet
// has no row anywhere, so it is "pending" in the POST response and invisible to
// GET /orders until it becomes open. See docs/TODO.md for the consumer that would
// make a rejected order visible.
const (
	OrderPending = "pending"
	OrderOpen    = "open"
	OrderClosed  = "closed"
)

// OrderSide and OrderAction are the request vocabulary. Trading's wire names are
// BUY/SELL and PLACE_ORDER/CLOSE_ORDER; the API keeps the shorter words a client
// would write, and the service translates at the seam.
const (
	SideBuy     = "buy"
	SideSell    = "sell"
	ActionPlace = "place"
	ActionClose = "close"
)

// Money values cross the API as strings, never numbers: fxts_trading's money is
// exact decimal with 10 fixed decimals, and a JSON float cannot hold that.
const (
	MaxOrderAmount = 1_000_000_000
)

// The page size's bounds, part of the API contract like the amount ceiling. The
// default is generous enough that a client rarely sees a second page, and the
// ceiling is what keeps one request from asking for every order a user has ever had.
// The handler refuses a ?limit= outside them; the service clamps to them so a page
// that somehow did not come through the edge cannot turn into an unbounded read.
const (
	DefaultOrderLimit = 50
	MaxOrderLimit     = 200
)

// PlaceOrderRequest is the body of POST /orders with action "place".
type PlaceOrderRequest struct {
	AccountID uuid.UUID `json:"account_id"`
	Symbol    string    `json:"symbol"`
	Side      string    `json:"side"`
	Amount    int64     `json:"amount"`
}

// CloseOrderRequest is the body of POST /orders with action "close". One
// endpoint answers both actions so a client cannot invent a route the gateway
// would rather not have.
type CloseOrderRequest struct {
	AccountID uuid.UUID `json:"account_id"`
	OrderID   uuid.UUID `json:"order_id"`
}

// OrderCommandRequest is POST /orders as decoded: action picks which of the two
// shapes the rest of the body must match.
type OrderCommandRequest struct {
	Action    string    `json:"action"`
	AccountID uuid.UUID `json:"account_id"`
	OrderID   uuid.UUID `json:"order_id"`
	Symbol    string    `json:"symbol"`
	Side      string    `json:"side"`
	Amount    int64     `json:"amount"`
}

// OrderResult is the body of POST /orders. Status is always "pending": the
// gateway published a command and read nothing back, so it cannot know whether
// trading accepted it. command_id is deliberately absent — it is the wire's
// idempotency key, not something a client needs. See docs/API.md.
type OrderResult struct {
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
}

// OrderClose is the close that ended an order, nil while it is still open.
// BalanceChange is the realized PnL fxts_trading credited: the only thing the
// close moved in the account's balance.
type OrderClose struct {
	CloseID       string    `json:"close_id"`
	Source        string    `json:"source"`
	ClosePrice    string    `json:"close_price"`
	BalanceChange string    `json:"balance_change"`
	CreatedAt     time.Time `json:"created_at"`
}

// OrderResponse is one entry of GET /orders. OpenPrice and Margin are the quote
// and the collateral recorded when the order opened.
type OrderResponse struct {
	OrderID   string      `json:"order_id"`
	AccountID string      `json:"account_id"`
	Symbol    string      `json:"symbol"`
	Side      string      `json:"side"`
	Amount    int64       `json:"amount"`
	Status    string      `json:"status"`
	OpenPrice string      `json:"open_price"`
	Margin    string      `json:"margin"`
	CreatedAt time.Time   `json:"created_at"`
	Close     *OrderClose `json:"close"`
}

// OrderPage is the body of GET /orders. NextCursor is opaque: pass it back as
// ?cursor= to get the next, older page. It is absent on the last page.
type OrderPage struct {
	Items      []OrderResponse `json:"items"`
	NextCursor *string         `json:"next_cursor"`
}
