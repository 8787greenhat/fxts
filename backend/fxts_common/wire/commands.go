package wire

import (
	"encoding/json"
	"regexp"
	"strconv"
	"uuid"
)

// Sides are the two order sides. The database CHECK mirrors this list.
const (
	SideBuy  = "BUY"
	SideSell = "SELL"
)

// symbolPattern accepts the symbol names this family produces: EURUSD, GBPUSD,
// KRMUSD and friends. It keeps a producer's typo out of the quote cache, where it
// would otherwise sit forever as a tradable-looking symbol, and out of an order
// that would be priced against nothing.
var symbolPattern = regexp.MustCompile(`^[A-Z]{6,9}$`)

// ValidSymbol reports whether a name is one this family would trade. A service
// that answers a stream query uses it rather than inventing a looser rule.
func ValidSymbol(s string) bool { return symbolPattern.MatchString(s) }

// PlaceOrderPayload is the PLACE_ORDER payload. account_id and order_id are
// caller-supplied: they are the primary keys that make a redelivered command
// idempotent, so the service that executes must not mint them.
//
// The tags are what a producer writes. Parsing goes through the shadow struct
// below so a malformed field is answered with this package's own message rather
// than a JSON decoder's, and a round-trip test here keeps the two spellings equal.
type PlaceOrderPayload struct {
	UserID    uuid.UUID `json:"user_id"`
	AccountID uuid.UUID `json:"account_id"`
	OrderID   uuid.UUID `json:"order_id"`
	Symbol    string    `json:"symbol"`
	Side      string    `json:"side"`
	Amount    int64     `json:"amount"`
}

// Marshal renders the payload for the envelope's payload field.
func (p PlaceOrderPayload) Marshal() ([]byte, error) { return json.Marshal(p) }

type wirePlaceOrder struct {
	UserID    string          `json:"user_id"`
	AccountID string          `json:"account_id"`
	OrderID   string          `json:"order_id"`
	Symbol    string          `json:"symbol"`
	Side      string          `json:"side"`
	Amount    json.RawMessage `json:"amount"`
}

// ParsePlaceOrder decodes a PLACE_ORDER payload.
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
	amount, err := parseUnits(w.Amount, "amount")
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

// Margin returns the locked margin for an order, priced from the given quote: BUY
// pays the ask, SELL pays the bid.
func (p PlaceOrderPayload) Margin(price Money) Money {
	return price.Mul(FromInt(p.Amount)).Div(FromInt(Leverage))
}

// OpenPrice is the price an order is recorded at: the ask for BUY, the bid for
// SELL — the price the sender actually transacted against.
func (p PlaceOrderPayload) OpenPrice(q Quote) Money {
	if p.Side == SideBuy {
		return q.Ask.Money
	}
	return q.Bid.Money
}

// CloseOrderPayload is shared by CLOSE_ORDER and FORCE_CLOSE: the two differ only
// in who may send them, so they share one shape and one code path. close_id is
// what the executor deduplicates on, which is what makes a redelivered close
// change nothing a second time.
type CloseOrderPayload struct {
	UserID    uuid.UUID `json:"user_id"`
	AccountID uuid.UUID `json:"account_id"`
	CloseID   uuid.UUID `json:"close_id"`
	OrderID   uuid.UUID `json:"order_id"`
}

// Marshal renders the payload for the envelope's payload field.
func (p CloseOrderPayload) Marshal() ([]byte, error) { return json.Marshal(p) }

type wireCloseOrder struct {
	UserID    string `json:"user_id"`
	AccountID string `json:"account_id"`
	CloseID   string `json:"close_id"`
	OrderID   string `json:"order_id"`
}

// ParseCloseOrder decodes a CLOSE_ORDER or FORCE_CLOSE payload.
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

// CreateAccountPayload is the CREATE_ACCOUNT payload. balance seeds quota as well:
// quota is free margin, and a brand new account has nothing locked.
type CreateAccountPayload struct {
	UserID    uuid.UUID `json:"user_id"`
	AccountID uuid.UUID `json:"account_id"`
	Balance   Amount    `json:"balance"`
}

// Marshal renders the payload for the envelope's payload field.
func (p CreateAccountPayload) Marshal() ([]byte, error) { return json.Marshal(p) }

type wireCreateAccount struct {
	UserID    string          `json:"user_id"`
	AccountID string          `json:"account_id"`
	Balance   json.RawMessage `json:"balance"`
}

// ParseCreateAccount decodes a CREATE_ACCOUNT payload.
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
	return CreateAccountPayload{UserID: userID, AccountID: accountID, Balance: NewAmount(balance)}, nil
}

// UpdateBalancePayload allows a negative delta: a withdrawal is a legitimate
// deposit-shaped command, and it may take balance and quota negative.
type UpdateBalancePayload struct {
	UserID    uuid.UUID `json:"user_id"`
	AccountID uuid.UUID `json:"account_id"`
	Delta     Amount    `json:"delta"`
}

// Marshal renders the payload for the envelope's payload field.
func (p UpdateBalancePayload) Marshal() ([]byte, error) { return json.Marshal(p) }

type wireUpdateBalance struct {
	UserID    string          `json:"user_id"`
	AccountID string          `json:"account_id"`
	Delta     json.RawMessage `json:"delta"`
}

// ParseUpdateBalance decodes an UPDATE_BALANCE payload.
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
	return UpdateBalancePayload{UserID: userID, AccountID: accountID, Delta: NewAmount(delta)}, nil
}

// DeleteAccountPayload carries no reason: an account is deleted by its owner or by
// an operator, and the guard is whether open orders exist.
type DeleteAccountPayload struct {
	UserID    uuid.UUID `json:"user_id"`
	AccountID uuid.UUID `json:"account_id"`
}

// Marshal renders the payload for the envelope's payload field.
func (p DeleteAccountPayload) Marshal() ([]byte, error) { return json.Marshal(p) }

type wireDeleteAccount struct {
	UserID    string `json:"user_id"`
	AccountID string `json:"account_id"`
}

// ParseDeleteAccount decodes a DELETE_ACCOUNT payload.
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

// ParsePayload decodes the payload of a parsed command according to its
// command_type. It is the dispatch a consumer that reads envelopes needs before it
// can apply anything, and refusing an unknown type here is what keeps a version
// skew from being applied as data.
func ParsePayload(c Command) (any, error) {
	switch c.CommandType {
	case PlaceOrder:
		return ParsePlaceOrder(c.Payload)
	case CloseOrder, ForceClose:
		return ParseCloseOrder(c.Payload)
	case CreateAccount:
		return ParseCreateAccount(c.Payload)
	case UpdateBalance:
		return ParseUpdateBalance(c.Payload)
	case DeleteAccount:
		return ParseDeleteAccount(c.Payload)
	default:
		return nil, Rejectf(CodeUnknownCommand, "unknown command_type %q", string(c.CommandType))
	}
}

func parseUUID(s, field string) (uuid.UUID, error) {
	v, err := uuid.Parse(s)
	if err != nil {
		return uuid.UUID{}, Rejectf(CodeValidation, "%s is not a uuid", field)
	}
	return v, nil
}

func parseMoney(raw json.RawMessage, field string) (Money, error) {
	v, err := ParseJSON(raw)
	if err != nil {
		return Zero, Rejectf(CodeValidation, "%s is not a decimal number", field)
	}
	return v, nil
}

// parseUnits accepts a JSON number or a quoted string, and enforces the positive,
// bounded shape the database CHECK mirrors.
func parseUnits(raw json.RawMessage, field string) (int64, error) {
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
	if n > MaxAmount {
		return 0, Rejectf(CodeValidation, "%s must be at most %d", field, MaxAmount)
	}
	return n, nil
}
