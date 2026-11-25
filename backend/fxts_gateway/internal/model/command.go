package model

import (
	"encoding/json"
	"uuid"
)

// Command types the gateway publishes. They are fxts_trading's vocabulary: the
// gateway is a producer, so it borrows the names rather than inventing its own.
const (
	CmdPlaceOrder    = "PLACE_ORDER"
	CmdCloseOrder    = "CLOSE_ORDER"
	CmdCreateAccount = "CREATE_ACCOUNT"
)

// Sources name who issued a command, which is what fxts_trading records alongside
// it. The gateway derives them from the caller's role on its own database, so the
// answer follows a demotion or a suspension immediately instead of living in a
// token the caller already holds. See docs/adr/0004.
const (
	SourceGatewayUser  = "GATEWAY_USER"
	SourceGatewayAdmin = "GATEWAY_ADMIN"
	SourceAccountCtl   = "ACCOUNTCTL"
)

// Envelope is the wire wrapper fxts_trading parses. Timestamp is nanoseconds since
// the Unix epoch, as an integer: the trading service rejects a command older than
// CMD_MAX_AGE, so it has to be the real clock, not a formatted string.
type Envelope struct {
	CommandID   string          `json:"command_id"`
	CommandType string          `json:"command_type"`
	Source      string          `json:"source"`
	Timestamp   int64           `json:"timestamp"`
	Payload     json.RawMessage `json:"payload"`
}

// Bytes renders the envelope exactly as it goes on the topic. One marshal keeps the
// bytes a consumer parses identical to the bytes logged by id.
func (e Envelope) Bytes() ([]byte, error) { return json.Marshal(e) }

// PlaceOrderPayload is the PLACE_ORDER payload. order_id is minted here, and
// account_id is the bound account the caller owns: both are the keys fxts_trading
// uses to make a redelivered command idempotent.
type PlaceOrderPayload struct {
	UserID    uuid.UUID `json:"user_id"`
	AccountID uuid.UUID `json:"account_id"`
	OrderID   uuid.UUID `json:"order_id"`
	Symbol    string    `json:"symbol"`
	Side      string    `json:"side"`
	Amount    int64     `json:"amount"`
}

// CloseOrderPayload is the CLOSE_ORDER payload. close_id is the idempotency key for
// the close itself; order_id is the order being closed.
type CloseOrderPayload struct {
	UserID    uuid.UUID `json:"user_id"`
	AccountID uuid.UUID `json:"account_id"`
	CloseID   uuid.UUID `json:"close_id"`
	OrderID   uuid.UUID `json:"order_id"`
}

// CreateAccountPayload is the CREATE_ACCOUNT payload, published by cmd/accountctl
// rather than by the HTTP API. balance seeds quota as well, the way a brand new
// account has nothing locked.
type CreateAccountPayload struct {
	UserID    uuid.UUID `json:"user_id"`
	AccountID uuid.UUID `json:"account_id"`
	Balance   string    `json:"balance"`
}
