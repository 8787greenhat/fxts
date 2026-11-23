package model

import (
	"encoding/json"
	"regexp"
	"strconv"
	"uuid"

	"fxts_trading/internal/money"
)

// Sides are the two order sides. The database CHECK mirrors this list.
const (
	SideBuy  = "BUY"
	SideSell = "SELL"
)

// symbolPattern accepts the symbol names this family produces: EURUSD, GBPUSD,
// KRMUSD and friends. It exists to keep a producer's typo out of the quote
// cache, where it would otherwise sit forever as a tradable-looking symbol.
var symbolPattern = regexp.MustCompile(`^[A-Z]{6,9}$`)

// Leverage is the margin divisor: margin = price × amount / Leverage.
// A per-symbol leverage would need a symbols table; see docs/DATABASE.md.
const Leverage = 10

// PlaceOrderPayload is the PLACE_ORDER payload. account_id and order_id are
// caller-supplied: the primary keys are what make a redelivered command
// idempotent, so the service must not mint them.
type PlaceOrderPayload struct {
	UserID    uuid.UUID
	AccountID uuid.UUID
	OrderID   uuid.UUID
	Symbol    string
	Side      string
	Amount    int64
}

type wirePlaceOrder struct {
	UserID    string          `json:"user_id"`
	AccountID string          `json:"account_id"`
	OrderID   string          `json:"order_id"`
	Symbol    string          `json:"symbol"`
	Side      string          `json:"side"`
	Amount    json.RawMessage `json:"amount"`
}

func ParsePlaceOrder(raw json.RawMessage) (PlaceOrderPayload, error) {
	var w wirePlaceOrder
	if err := json.Unmarshal(raw, &w); err != nil {
		return PlaceOrderPayload{}, Rejectf(CodeValidation, "PLACE_ORDER payload is not valid JSON: %v", err)
	}
	userID, err := parseUUID(w.UserID, "user_id")
	if err != nil {
		return PlaceOrderPayload{}, err
	}
	accountID, err := parseUUID(w.AccountID, "account_id")
	if err != nil {
		return PlaceOrderPayload{}, err
	}
	orderID, err := parseUUID(w.OrderID, "order_id")
	if err != nil {
		return PlaceOrderPayload{}, err
	}
	if !symbolPattern.MatchString(w.Symbol) {
		return PlaceOrderPayload{}, Rejectf(CodeValidation, "symbol %q is not 6-9 uppercase letters", w.Symbol)
	}
	if w.Side != SideBuy && w.Side != SideSell {
		return PlaceOrderPayload{}, Rejectf(CodeValidation, "side must be %s or %s", SideBuy, SideSell)
	}
	amount, err := parseInt(w.Amount, "amount")
	if err != nil {
		return PlaceOrderPayload{}, err
	}
	return PlaceOrderPayload{
		UserID:    userID,
		AccountID: accountID,
		OrderID:   orderID,
		Symbol:    w.Symbol,
		Side:      w.Side,
		Amount:    amount,
	}, nil
}

// Margin returns the locked margin for an order, priced from the given quote:
// BUY pays the ask, SELL pays the bid.
func (p PlaceOrderPayload) Margin(price money.Money) money.Money {
	return price.Mul(money.FromInt(p.Amount)).Div(money.FromInt(Leverage))
}

// OpenPrice is the price an order is recorded at: the ask for BUY, the bid for
// SELL. That is the price the sender actually transacted against.
func (p PlaceOrderPayload) OpenPrice(q Quote) money.Money {
	if p.Side == SideBuy {
		return q.Ask
	}
	return q.Bid
}

// CloseOrderPayload is shared by CLOSE_ORDER and FORCE_CLOSE. The two differ
// only in who is allowed to send them, so they share one code path.
type CloseOrderPayload struct {
	UserID    uuid.UUID
	AccountID uuid.UUID
	CloseID   uuid.UUID
	OrderID   uuid.UUID
}

type wireCloseOrder struct {
	UserID    string `json:"user_id"`
	AccountID string `json:"account_id"`
	CloseID   string `json:"close_id"`
	OrderID   string `json:"order_id"`
}

func ParseCloseOrder(raw json.RawMessage) (CloseOrderPayload, error) {
	var w wireCloseOrder
	if err := json.Unmarshal(raw, &w); err != nil {
		return CloseOrderPayload{}, Rejectf(CodeValidation, "close payload is not valid JSON: %v", err)
	}
	userID, err := parseUUID(w.UserID, "user_id")
	if err != nil {
		return CloseOrderPayload{}, err
	}
	accountID, err := parseUUID(w.AccountID, "account_id")
	if err != nil {
		return CloseOrderPayload{}, err
	}
	closeID, err := parseUUID(w.CloseID, "close_id")
	if err != nil {
		return CloseOrderPayload{}, err
	}
	orderID, err := parseUUID(w.OrderID, "order_id")
	if err != nil {
		return CloseOrderPayload{}, err
	}
	return CloseOrderPayload{UserID: userID, AccountID: accountID, CloseID: closeID, OrderID: orderID}, nil
}

// CreateAccountPayload is the CREATE_ACCOUNT payload. balance seeds quota as
// well: quota is free margin, and a brand new account has nothing locked.
type CreateAccountPayload struct {
	UserID    uuid.UUID
	AccountID uuid.UUID
	Balance   money.Money
}

type wireCreateAccount struct {
	UserID    string          `json:"user_id"`
	AccountID string          `json:"account_id"`
	Balance   json.RawMessage `json:"balance"`
}

func ParseCreateAccount(raw json.RawMessage) (CreateAccountPayload, error) {
	var w wireCreateAccount
	if err := json.Unmarshal(raw, &w); err != nil {
		return CreateAccountPayload{}, Rejectf(CodeValidation, "CREATE_ACCOUNT payload is not valid JSON: %v", err)
	}
	userID, err := parseUUID(w.UserID, "user_id")
	if err != nil {
		return CreateAccountPayload{}, err
	}
	accountID, err := parseUUID(w.AccountID, "account_id")
	if err != nil {
		return CreateAccountPayload{}, err
	}
	balance, err := parseMoney(w.Balance, "balance")
	if err != nil {
		return CreateAccountPayload{}, err
	}
	if balance.IsNegative() {
		return CreateAccountPayload{}, Rejectf(CodeValidation, "balance must not be negative")
	}
	return CreateAccountPayload{UserID: userID, AccountID: accountID, Balance: balance}, nil
}

// UpdateBalancePayload allows a negative delta: a withdrawal is a legitimate
// deposit-shaped command, and it may take balance and quota negative.
type UpdateBalancePayload struct {
	UserID    uuid.UUID
	AccountID uuid.UUID
	Delta     money.Money
}

type wireUpdateBalance struct {
	UserID    string          `json:"user_id"`
	AccountID string          `json:"account_id"`
	Delta     json.RawMessage `json:"delta"`
}

func ParseUpdateBalance(raw json.RawMessage) (UpdateBalancePayload, error) {
	var w wireUpdateBalance
	if err := json.Unmarshal(raw, &w); err != nil {
		return UpdateBalancePayload{}, Rejectf(CodeValidation, "UPDATE_BALANCE payload is not valid JSON: %v", err)
	}
	userID, err := parseUUID(w.UserID, "user_id")
	if err != nil {
		return UpdateBalancePayload{}, err
	}
	accountID, err := parseUUID(w.AccountID, "account_id")
	if err != nil {
		return UpdateBalancePayload{}, err
	}
	delta, err := parseMoney(w.Delta, "delta")
	if err != nil {
		return UpdateBalancePayload{}, err
	}
	return UpdateBalancePayload{UserID: userID, AccountID: accountID, Delta: delta}, nil
}

// DeleteAccountPayload carries no reason: an account is deleted by its owner
// or by an operator, and the guard is whether open orders exist.
type DeleteAccountPayload struct {
	UserID    uuid.UUID
	AccountID uuid.UUID
}

type wireDeleteAccount struct {
	UserID    string `json:"user_id"`
	AccountID string `json:"account_id"`
}

func ParseDeleteAccount(raw json.RawMessage) (DeleteAccountPayload, error) {
	var w wireDeleteAccount
	if err := json.Unmarshal(raw, &w); err != nil {
		return DeleteAccountPayload{}, Rejectf(CodeValidation, "DELETE_ACCOUNT payload is not valid JSON: %v", err)
	}
	userID, err := parseUUID(w.UserID, "user_id")
	if err != nil {
		return DeleteAccountPayload{}, err
	}
	accountID, err := parseUUID(w.AccountID, "account_id")
	if err != nil {
		return DeleteAccountPayload{}, err
	}
	return DeleteAccountPayload{UserID: userID, AccountID: accountID}, nil
}

func parseUUID(s, field string) (uuid.UUID, error) {
	v, err := uuid.Parse(s)
	if err != nil {
		return uuid.UUID{}, Rejectf(CodeValidation, "%s is not a uuid", field)
	}
	return v, nil
}

func parseMoney(raw json.RawMessage, field string) (money.Money, error) {
	v, err := money.ParseJSON(raw)
	if err != nil {
		return money.Zero, Rejectf(CodeValidation, "%s is not a decimal number", field)
	}
	return v, nil
}

// parseInt accepts a JSON number or quoted string for amount, and enforces the
// positive, bounded shape the CHECK constraint mirrors.
func parseInt(raw json.RawMessage, field string) (int64, error) {
	if len(raw) == 0 {
		return 0, Rejectf(CodeValidation, "%s is required", field)
	}
	s := string(raw)
	if s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, Rejectf(CodeValidation, "%s must be an integer", field)
	}
	if n <= 0 {
		return 0, Rejectf(CodeValidation, "%s must be greater than zero", field)
	}
	if n > money.MaxAmount {
		return 0, Rejectf(CodeValidation, "%s must be at most %d", field, money.MaxAmount)
	}
	return n, nil
}
