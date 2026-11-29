package model

import (
	"time"
	"uuid"
)

// Account status values as the HTTP API renders them: lowercase. fxts_trading
// stores 'ACTIVE' and 'DELETED', and the gateway's own vocabulary is lowercase
// like every other field it answers with. See docs/fxts_gateway/API.md.
const (
	AccountActive  = "active"
	AccountDeleted = "deleted"
)

// AccountBinding is a persisted account_bindings row: which user owns an account,
// and what they call it. It never carries money state — that lives in
// fxts_trading's database, keyed by the same account_id.
type AccountBinding struct {
	AccountID uuid.UUID
	UserID    uuid.UUID
	Alias     string
	CreatedAt time.Time
	UpdatedAt time.Time
}

// AccountResponse is one entry of GET /accounts: the binding this service owns
// (account_id, alias) joined with the money state read from fxts_trading.
//
// Balance, Quota, UsedMargin and OpenOrders describe the trading account. They
// are nil, and Provisioned is false, when this service binds an account id that
// fxts_trading has no row for yet — a CREATE_ACCOUNT that has not been consumed.
// An alias and a created_at are always known, because both live here: created_at
// is when this service attached the account to its user, which is also the only
// timestamp that exists for an unprovisioned account.
//
// A provisioned account with nothing open reports UsedMargin as the contract's zero
// and OpenOrders as 0 rather than an empty string: zero margin is a true statement,
// and an empty string is not money (`docs/adr/fxts_gateway/0017`).
type AccountResponse struct {
	AccountID   string    `json:"account_id"`
	Alias       string    `json:"alias"`
	Status      string    `json:"status"`
	Balance     *string   `json:"balance"`
	Quota       *string   `json:"quota"`
	OpenOrders  *int64    `json:"open_orders"`
	UsedMargin  *string   `json:"used_margin"`
	Provisioned bool      `json:"provisioned"`
	CreatedAt   time.Time `json:"created_at"`
}

// AccountList is the body of GET /accounts. There is no cursor here: a user
// holds a handful of accounts, so the list is always the whole list.
type AccountList struct {
	Items []AccountResponse `json:"items"`
}

// RenameAccountRequest is the body of PUT /accounts. Alias is the only thing
// this endpoint can change; status and balance belong to fxts_trading, and
// account_id is chosen once, by cmd/accountctl.
type RenameAccountRequest struct {
	AccountID uuid.UUID `json:"account_id"`
	Alias     string    `json:"alias"`
}
