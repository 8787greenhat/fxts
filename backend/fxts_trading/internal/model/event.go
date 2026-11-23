package model

import (
	"encoding/json"
	"fmt"
	"time"
	"uuid"

	"fxts_trading/internal/money"
)

// Status is the outcome of a command, as published to fx.trades.
type Status string

const (
	// OK means the command is durable in Postgres.
	StatusOK Status = "OK"
	// Rejected means the market or the caller was wrong: bad payload, no quote,
	// insufficient quota, order already closed. Replaying it cannot succeed.
	StatusRejected Status = "REJECTED"
	// Failed means our own infrastructure refused it after retries. Replaying
	// it may well succeed.
	StatusFailed Status = "FAILED"
)

// Code is the machine-readable reason attached to a non-OK event.
type Code string

const (
	CodeValidation        Code = "VALIDATION"
	CodeUnknownCommand    Code = "UNKNOWN_COMMAND"
	CodeStaleCommand      Code = "STALE_COMMAND"
	CodeFutureTimestamp   Code = "FUTURE_TIMESTAMP"
	CodeNoQuote           Code = "NO_QUOTE"
	CodeQuoteStale        Code = "QUOTE_STALE"
	CodeInsufficientQuota Code = "INSUFFICIENT_QUOTA"
	CodeAccountNotFound   Code = "ACCOUNT_NOT_FOUND"
	CodeAccountDeleted    Code = "ACCOUNT_DELETED"
	CodeAccountHasOrders  Code = "ACCOUNT_HAS_OPEN_ORDERS"
	CodeOrderNotOpen      Code = "ORDER_NOT_OPEN"
	CodeOrderConflict     Code = "ORDER_CONFLICT"
	CodeInternal          Code = "INTERNAL"
)

// Reject is a business rejection: a well-formed command the market or the
// database refused. It is acked, never retried, and never dead-lettered.
type Reject struct {
	Code    Code
	Message string
}

func (r Reject) Error() string { return string(r.Code) + ": " + r.Message }

// Rejectf builds a business rejection.
func Rejectf(code Code, format string, args ...any) Reject {
	return Reject{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Event is one fx.trades message. command_id is echoed so a producer can
// correlate a status with what it sent, and account_id is the partition key so
// a consumer sees one account's events in order.
//
// Money fields are strings, never JSON floats: a float would re-round the
// exact decimal we just wrote to Postgres.
//
// account_id is absent when the payload could not be read at all. There is no
// account to name then, and the zero UUID would read as an account that exists.
type Event struct {
	SchemaVersion int       `json:"schema_version"`
	CommandID     uuid.UUID `json:"command_id"`
	CommandType   string    `json:"command_type"`
	Source        string    `json:"source"`
	AccountID     string    `json:"account_id,omitempty"`
	Timestamp     int64     `json:"timestamp"`
	Status        Status    `json:"status"`
	ErrorCode     string    `json:"error_code,omitempty"`
	Error         string    `json:"error,omitempty"`
	Data          any       `json:"data,omitempty"`
}

// SchemaVersion is the shape version of Event. Bump it only when a field is
// removed or changes meaning; adding a field is backward compatible.
const SchemaVersion = 1

// NewEvent builds an OK event for a command.
func NewEvent(c Command, accountID uuid.UUID, at time.Time, data any) Event {
	return Event{
		SchemaVersion: SchemaVersion,
		CommandID:     c.CommandID,
		CommandType:   string(c.CommandType),
		Source:        c.Source,
		AccountID:     accountIDString(accountID),
		Timestamp:     at.UnixNano(),
		Status:        StatusOK,
		Data:          data,
	}
}

// RejectedEvent reports a business rejection. accountID may be empty when the
// payload could not be read at all, which is why it is a string, not a uuid.
func RejectedEvent(c Command, accountID uuid.UUID, at time.Time, r Reject) Event {
	e := NewEvent(c, accountID, at, nil)
	e.Status = StatusRejected
	e.ErrorCode = string(r.Code)
	e.Error = r.Message
	return e
}

// FailedEvent reports an infrastructure failure after retries.
func FailedEvent(c Command, accountID uuid.UUID, at time.Time, err error) Event {
	e := NewEvent(c, accountID, at, nil)
	e.Status = StatusFailed
	e.ErrorCode = string(CodeInternal)
	e.Error = err.Error()
	return e
}

// accountIDString renders an account id for the wire. The zero UUID is what a
// command with an unreadable payload carries, and it is not an account: an
// absent account_id says "we could not name one", where a string of zeroes reads
// as an id a consumer could look up.
func accountIDString(id uuid.UUID) string {
	if id == (uuid.UUID{}) {
		return ""
	}
	return id.String()
}

// Marshal renders an event as JSON.
func (e Event) Marshal() []byte {
	b, err := json.Marshal(e)
	if err != nil {
		// Event fields are strings, numbers and a curated data map, so this
		// cannot fail in practice; a panic is better than dropping a status.
		panic("model: event marshal: " + err.Error())
	}
	return b
}

// PlaceOrderData is the data block of an OK PLACE_ORDER event. balance_after
// and quota_after are deliberately absent: several orders in one batch can
// touch the same account, and only the last row's post-state would be
// reportable from the database without a second read.
type PlaceOrderData struct {
	OrderID    string `json:"order_id"`
	Symbol     string `json:"symbol"`
	Side       string `json:"side"`
	Amount     int64  `json:"amount"`
	OrderQuote string `json:"order_quote"`
	Margin     string `json:"margin"`
}

// NewPlaceOrderData renders the event data for an accepted order.
func NewPlaceOrderData(orderID uuid.UUID, symbol, side string, amount int64, price, margin money.Money) PlaceOrderData {
	return PlaceOrderData{
		OrderID:    orderID.String(),
		Symbol:     symbol,
		Side:       side,
		Amount:     amount,
		OrderQuote: money.Text(price),
		Margin:     money.Text(margin),
	}
}

// CloseData is the data block of an OK CLOSE_ORDER or FORCE_CLOSE event. One
// close per account per batch is the norm, so the post-state the database
// returned is exactly right here.
//
// balance_after and quota_after are absent on a replay: the replay path reads the
// close row, not the account row, and it has no business reporting a post-state it
// did not read. An empty string would read as a money value of zero.
type CloseData struct {
	CloseID        string `json:"close_id"`
	OrderID        string `json:"order_id"`
	Symbol         string `json:"symbol"`
	CloseQuote     string `json:"close_quote"`
	BalanceChange  string `json:"balance_change"`
	MarginReturned string `json:"margin_returned"`
	BalanceAfter   string `json:"balance_after,omitempty"`
	QuotaAfter     string `json:"quota_after,omitempty"`
}

// AccountData is the data block for CREATE_ACCOUNT, UPDATE_BALANCE and
// DELETE_ACCOUNT, whose post-state is always the one row we just wrote.
type AccountData struct {
	AccountID    string `json:"account_id"`
	BalanceAfter string `json:"balance_after"`
	QuotaAfter   string `json:"quota_after"`
	Delta        string `json:"delta,omitempty"`
	Duplicate    bool   `json:"duplicate,omitempty"`
}
