package model

import (
	"encoding/json"
	"fmt"
	"uuid"
)

// Status is the outcome of a command, as published to fx.trades.
type Status string

const (
	// StatusOK means the command is durable in Postgres, so the view this
	// service holds is wrong until this event says how.
	StatusOK Status = "OK"
	// StatusRejected means the market or the caller was wrong. Replaying it
	// cannot succeed.
	StatusRejected Status = "REJECTED"
	// StatusFailed means trading's own infrastructure refused it after retries.
	// Replaying it may well succeed.
	StatusFailed Status = "FAILED"
)

// Code is the machine-readable reason attached to a non-OK event. The list is
// trading's vocabulary, copied whole: a code this service has never seen would
// otherwise be classified as permanent and drop a position that could still be
// closed.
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

// Retriable reports whether a refusal leaves the position closeable. A stale or
// missing price is a momentary market condition, and so is a timestamp our clock
// or trading's got wrong — both would silently stop every stop-out if treated as
// final. Everything else says something about the order or the account that
// replaying cannot change.
//
// CodeUnknownCommand and CodeInsufficientQuota cannot answer a FORCE_CLOSE:
// a close takes no price from the caller and locks no quota. They are permanent
// for the same reason the rest are — if trading answers one, our view is wrong
// about something, and retrying the same close will not fix it.
func (c Code) Retriable() bool {
	switch c {
	case CodeQuoteStale, CodeNoQuote, CodeInternal, CodeStaleCommand, CodeFutureTimestamp:
		return true
	default:
		return false
	}
}

// ClockFault reports a refusal caused by a clock disagreement between this
// process and trading. Both are worth shouting about: a process running more
// than CMD_MAX_SKEW ahead has its every close refused, and nothing in the
// metrics looks broken.
func (c Code) ClockFault() bool {
	return c == CodeFutureTimestamp || c == CodeStaleCommand
}

// Reject is a business rejection: a well-formed command the market or the
// database refused.
type Reject struct {
	Code    Code
	Message string
}

func (r Reject) Error() string { return string(r.Code) + ": " + r.Message }

// Rejectf builds a business rejection.
func Rejectf(code Code, format string, args ...any) Reject {
	return Reject{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Command types this service reads from fx.trades. FORCE_CLOSE is the one it
// publishes, so it is also the one whose refusals it acts on.
const (
	CommandPlaceOrder    = "PLACE_ORDER"
	CommandCloseOrder    = "CLOSE_ORDER"
	CommandForceClose    = "FORCE_CLOSE"
	CommandCreateAccount = "CREATE_ACCOUNT"
	CommandUpdateBalance = "UPDATE_BALANCE"
	CommandDeleteAccount = "DELETE_ACCOUNT"
)

// CommandTypes is every command_type trading publishes an event for. Anything
// else is a version skew or a typo, and its data is not something we can apply.
var CommandTypes = map[string]bool{
	CommandPlaceOrder:    true,
	CommandCloseOrder:    true,
	CommandForceClose:    true,
	CommandCreateAccount: true,
	CommandUpdateBalance: true,
	CommandDeleteAccount: true,
}

// Event is one fx.trades message, as read.
//
// Money fields decode through decimal, which accepts a quoted decimal string or
// a bare JSON number. A float would re-round the exact decimal trading just
// wrote to Postgres, so no money field here is ever a float.
//
// account_id is absent when trading could not read the payload at all. There is
// no account to name then, and the zero UUID would read as an account that
// exists — so AccountID is a string rather than a uuid and an empty one is
// dropped by the caller rather than treated as an id.
type Event struct {
	SchemaVersion int             `json:"schema_version"`
	CommandID     uuid.UUID       `json:"command_id"`
	CommandType   string          `json:"command_type"`
	Source        string          `json:"source"`
	AccountID     string          `json:"account_id,omitempty"`
	Timestamp     int64           `json:"timestamp"`
	Status        Status          `json:"status"`
	ErrorCode     string          `json:"error_code,omitempty"`
	Error         string          `json:"error,omitempty"`
	Data          json.RawMessage `json:"data,omitempty"`
}

// ParseEvent decodes one fx.trades message.
//
// command_id is required: it is the deduplication key, and an event we cannot
// key is an event we cannot apply twice-without-effect. Everything else is
// permissive in the way trading's own parser is, so a message either service
// would accept is one both services accept.
func ParseEvent(data []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(data, &e); err != nil {
		return Event{}, Rejectf(CodeValidation, "event is not valid JSON: %v", err)
	}
	if e.CommandID == uuid.Nil() {
		return Event{}, Rejectf(CodeValidation, "command_id is required")
	}
	if !CommandTypes[e.CommandType] {
		return Event{}, Rejectf(CodeUnknownCommand, "unknown command_type %q", e.CommandType)
	}
	if e.Status != StatusOK && e.Status != StatusRejected && e.Status != StatusFailed {
		return Event{}, Rejectf(CodeValidation, "status must be OK, REJECTED or FAILED, got %q", e.Status)
	}
	return e, nil
}

// Code returns the event's error code, empty when the event is OK.
func (e Event) Code() Code { return Code(e.ErrorCode) }

// PlaceOrderData is the data block of an OK PLACE_ORDER event. balance_after and
// quota_after are absent by design: several orders in one batch can touch the
// same account, and only the last row's post-state would be reportable without a
// second read. So a place moves no balance here — it only adds a position.
type PlaceOrderData struct {
	OrderID    string `json:"order_id"`
	Symbol     string `json:"symbol"`
	Side       string `json:"side"`
	Amount     int64  `json:"amount"`
	OrderQuote Money  `json:"order_quote"`
	Margin     Money  `json:"margin"`
}

// CloseData is the data block of an OK CLOSE_ORDER or FORCE_CLOSE event.
//
// balance_after and quota_after are absent on a replay: the replay path reads the
// close row, not the account row. An empty string would read as a money value of
// zero, so they are pointers — absent means absent.
//
// balance_change is always present, and it is what this service applies: an
// absolute post-state would let a replay double-credit an account.
type CloseData struct {
	CloseID        string `json:"close_id"`
	OrderID        string `json:"order_id"`
	Symbol         string `json:"symbol"`
	CloseQuote     Money  `json:"close_quote"`
	BalanceChange  Money  `json:"balance_change"`
	MarginReturned Money  `json:"margin_returned"`
	BalanceAfter   *Money `json:"balance_after,omitempty"`
	QuotaAfter     *Money `json:"quota_after,omitempty"`
}

// AccountData is the data block for CREATE_ACCOUNT, UPDATE_BALANCE and
// DELETE_ACCOUNT, whose post-state is always the one row trading just wrote.
// That absolute value is what this service stores, so a replay is harmless.
type AccountData struct {
	AccountID    string `json:"account_id"`
	BalanceAfter Money  `json:"balance_after"`
	QuotaAfter   Money  `json:"quota_after"`
	Delta        *Money `json:"delta,omitempty"`
	Duplicate    bool   `json:"duplicate,omitempty"`
}

// PlaceData decodes a PLACE_ORDER event's data.
func (e Event) PlaceData() (PlaceOrderData, error) {
	var d PlaceOrderData
	if err := json.Unmarshal(e.Data, &d); err != nil {
		return d, Rejectf(CodeValidation, "PLACE_ORDER data is not valid JSON: %v", err)
	}
	if d.OrderID == "" || d.Symbol == "" {
		return d, Rejectf(CodeValidation, "PLACE_ORDER data needs order_id and symbol")
	}
	if d.Amount <= 0 || d.Amount > MaxAmount {
		return d, Rejectf(CodeValidation, "PLACE_ORDER data amount %d is out of range", d.Amount)
	}
	if !d.OrderQuote.IsPositive() || !d.Margin.IsPositive() {
		return d, Rejectf(CodeValidation, "PLACE_ORDER data prices must be positive")
	}
	return d, nil
}

// CloseData decodes a close event's data.
func (e Event) CloseData() (CloseData, error) {
	var d CloseData
	if err := json.Unmarshal(e.Data, &d); err != nil {
		return d, Rejectf(CodeValidation, "close data is not valid JSON: %v", err)
	}
	if d.OrderID == "" {
		return d, Rejectf(CodeValidation, "close data needs order_id")
	}
	return d, nil
}

// AccountData decodes an account event's data.
func (e Event) AccountData() (AccountData, error) {
	var d AccountData
	if err := json.Unmarshal(e.Data, &d); err != nil {
		return d, Rejectf(CodeValidation, "account data is not valid JSON: %v", err)
	}
	if d.AccountID == "" {
		return d, Rejectf(CodeValidation, "account data needs account_id")
	}
	return d, nil
}
