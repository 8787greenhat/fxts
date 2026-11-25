package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"

	"fxts_gateway/internal/broker"
	"fxts_gateway/internal/logger"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
)

// Orders places and closes orders on behalf of a user, and reads what
// fxts_trading has recorded. Ownership is decided here — trading's rows carry no
// identity — and every write is a command on a topic rather than a database
// write. See docs/adr/0002 and docs/adr/0003.
//
// Rate limiting is not one of its concerns: the handler refuses an over-limit
// request before it calls Submit, so a command that arrives here is one that has
// already been given permission to publish.
type Orders struct {
	bindings bindingStore
	trading  tradingReader
	commands *commandPublisher
	topic    string
}

// NewOrders wires the order service. orderTopic is required: an endpoint that
// cannot publish is worse than no endpoint, so this refuses rather than deferring
// the mistake to a request.
func NewOrders(bindings bindingStore, trading tradingReader, pub publisher, orderTopic string) (*Orders, error) {
	if orderTopic == "" {
		return nil, fmt.Errorf("service: an order topic is required")
	}
	if pub == nil {
		return nil, fmt.Errorf("service: a publisher is required")
	}
	return &Orders{
		bindings: bindings,
		trading:  trading,
		commands: newCommandPublisher(pub, nil),
		topic:    orderTopic,
	}, nil
}

// OrderFilter is a narrowed page of GET /orders. An empty field means "no filter"
// rather than "match nothing", which is what a query parameter absent means to a
// client.
//
// The caller is internal/handler, which has already bounded the limit, checked the
// symbol and the status, and decoded the cursor: a filter that arrived here is one
// the endpoint accepted. See internal/handler/validate.go for those rules.
type OrderFilter struct {
	AccountID  uuid.UUID
	Symbol     string
	Status     string
	Limit      int
	KeyNanos   int64
	KeyOrderID uuid.UUID
}

// List reads one page of the caller's orders, newest first.
//
// Every account the caller owns is included, deleted ones too: closing an order is
// impossible after deletion but its history is still the user's, and an order list
// that silently lost rows when an account was deleted would make paging
// unexplainable. Accounts with no binding answer an empty page, not an error.
func (s *Orders) List(ctx context.Context, userID uuid.UUID, filter OrderFilter) (model.OrderPage, error) {
	bindings, err := s.bindings.ListByUser(ctx, userID)
	if err != nil {
		return model.OrderPage{}, storeErr(err)
	}
	ids := make([]uuid.UUID, len(bindings))
	for i, b := range bindings {
		ids[i] = b.AccountID
	}

	// ?account_id narrows the page to one account. It is checked through the
	// binding rather than trusted: an id the caller does not own answers what a
	// nonexistent one answers, so this endpoint cannot enumerate account ids.
	if filter.AccountID != uuid.Nil() {
		if _, err := s.bindings.Get(ctx, filter.AccountID, userID); err != nil {
			return model.OrderPage{}, storeErr(err)
		}
		ids = []uuid.UUID{filter.AccountID}
	} else if len(ids) == 0 {
		// No accounts means no orders, which is an empty page rather than an
		// error: a user who has never been given an account has nothing to see.
		return model.OrderPage{Items: []model.OrderResponse{}}, nil
	}

	// The page size is bounded at the edge; clamping again costs nothing and keeps a
	// filter that came from somewhere other than GET /orders from asking for every
	// order a user has ever had.
	limit := filter.Limit
	if limit < 1 || limit > model.MaxOrderLimit {
		limit = model.DefaultOrderLimit
	}

	query := repo.OrdersQuery{
		AccountIDs: ids,
		Limit:      limit + 1,
		KeyNanos:   filter.KeyNanos,
		KeyOrderID: filter.KeyOrderID,
	}
	if filter.Symbol != "" {
		query.Symbol = filter.Symbol
	}
	if filter.Status != "" {
		query.Statuses = []string{tradingStatus(filter.Status)}
	}

	// One extra row is how a next page is known without a second query: if there
	// were more, the page is truncated to the limit and the cursor points at the
	// last row the client was given.
	rows, err := s.trading.Orders(ctx, query)
	if err != nil {
		return model.OrderPage{}, tradingErr(err)
	}

	page := model.OrderPage{Items: make([]model.OrderResponse, 0, len(rows))}
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[len(rows)-1]
		cursor := encodeCursor(last.CreatedAt, last.OrderID)
		page.NextCursor = &cursor
	}
	for _, row := range rows {
		page.Items = append(page.Items, renderOrder(row))
	}
	return page, nil
}

// Submit publishes one order command. It answers as soon as the broker acks: no
// read-back, because the command is idempotent by its own ids and the outcome is
// trading's to record. The status is "pending" for that reason — see docs/adr/0003.
//
// Which fields the body had to carry, and what action it named, is decided at the
// edge before this is called (see internal/handler/validate.go). The caller's rate
// limit is spent there as well, so what reaches this method is a command that had
// permission to publish. What only this service can decide is who owns the account.
func (s *Orders) Submit(ctx context.Context, userID uuid.UUID, req model.OrderCommandRequest) (model.OrderResult, error) {
	// Ownership and provenance both come from the binding join, read now: a user
	// suspended or demoted since their token was signed changes what this command
	// says about itself.
	owner, err := s.bindings.Owner(ctx, req.AccountID)
	if err != nil {
		return model.OrderResult{}, storeErr(err)
	}
	if owner.UserID != userID {
		return model.OrderResult{}, ErrAccountNotFound
	}
	if owner.Status != model.StatusActive {
		return model.OrderResult{}, ErrUserSuspended
	}
	source, err := sourceForRole(owner.Role)
	if err != nil {
		return model.OrderResult{}, err
	}

	switch req.Action {
	case model.ActionPlace:
		return s.publishPlace(ctx, userID, req, source)
	case model.ActionClose:
		return s.publishClose(ctx, userID, req, source)
	default:
		// Unreachable through the endpoint, which accepts only these two. Reaching
		// it is a caller that did not go through it, which is a bug worth a 500.
		return model.OrderResult{}, fmt.Errorf("service: %q is not an action this endpoint offers", req.Action)
	}
}

func (s *Orders) publishPlace(ctx context.Context, userID uuid.UUID, req model.OrderCommandRequest, source string) (model.OrderResult, error) {
	// The order id is minted here because the client has nothing to offer: it is
	// fxts_trading's idempotency key, so the gateway has to be the one that
	// chooses it and tells the client what it chose.
	orderID := uuid.NewV7()
	err := s.commands.publish(ctx, s.topic, command{
		Type:      model.CmdPlaceOrder,
		Source:    source,
		UserID:    userID,
		AccountID: req.AccountID,
		Payload: model.PlaceOrderPayload{
			UserID:    userID,
			AccountID: req.AccountID,
			OrderID:   orderID,
			Symbol:    req.Symbol,
			Side:      tradingSide(req.Side),
			Amount:    req.Amount,
		},
		LogFields: []string{"order_id", orderID.String()},
	})
	if err != nil {
		return model.OrderResult{}, err
	}
	return model.OrderResult{OrderID: orderID.String(), Status: model.OrderPending}, nil
}

func (s *Orders) publishClose(ctx context.Context, userID uuid.UUID, req model.OrderCommandRequest, source string) (model.OrderResult, error) {
	accountID, err := s.trading.OrderAccount(ctx, req.OrderID)
	if err != nil {
		if errors.Is(err, repo.ErrNoOrder) {
			return model.OrderResult{}, ErrOrderNotFound
		}
		return model.OrderResult{}, tradingErr(err)
	}
	// The order has to sit on the account the caller named. Closing somebody else's
	// order answers what an order that does not exist answers, the same rule that
	// keeps order and account ids unenumerable here; the log records which of the
	// two it was. req.AccountID was already matched to the caller's binding above,
	// so this comparison is the whole ownership test.
	if accountID != req.AccountID {
		logger.L.Warn("service: close refused, the order is not this caller's",
			"user_id", userID.String(), "account_id", req.AccountID.String(),
			"order_id", req.OrderID.String(), "order_account_id", accountID.String())
		return model.OrderResult{}, ErrOrderNotFound
	}

	err = s.commands.publish(ctx, s.topic, command{
		Type:      model.CmdCloseOrder,
		Source:    source,
		UserID:    userID,
		AccountID: req.AccountID,
		Payload: model.CloseOrderPayload{
			UserID:    userID,
			AccountID: req.AccountID,
			CloseID:   uuid.NewV7(),
			OrderID:   req.OrderID,
		},
		LogFields: []string{"order_id", req.OrderID.String()},
	})
	if err != nil {
		return model.OrderResult{}, err
	}
	return model.OrderResult{OrderID: req.OrderID.String(), Status: model.OrderPending}, nil
}

// fxts_trading's wire vocabulary. Its columns CHECK these words, so they are what
// goes on the topic and nowhere else: the API keeps the shorter words a client would
// write (see internal/model/order.go) and this service translates at the seam.
const (
	tradingSideBuy  = "BUY"
	tradingSideSell = "SELL"
)

// tradingSide answers the word fxts_trading stores for a side. An input that is not
// one of the API's two answers empty rather than guessing BUY: a command carrying a
// side nobody chose is a bug worth seeing in the payload, not one filled in quietly.
func tradingSide(side string) string {
	switch side {
	case model.SideBuy:
		return tradingSideBuy
	case model.SideSell:
		return tradingSideSell
	default:
		return ""
	}
}

// tradingStatus spells the API's lowercase status the way gateway_orders stores it.
// Which statuses a caller may ask for is decided at the edge, so this is a change of
// spelling and not a rule.
func tradingStatus(status string) string { return strings.ToUpper(status) }

// renderOrder maps a view row to the API shape: trading's uppercase status and
// bigint timestamps become the lowercase vocabulary and RFC 3339 this service
// answers with everywhere else. Money strings are passed through unchanged.
func renderOrder(row repo.TradingOrder) model.OrderResponse {
	out := model.OrderResponse{
		OrderID:   row.OrderID.String(),
		AccountID: row.AccountID.String(),
		Symbol:    row.Symbol,
		Side:      strings.ToLower(row.Side),
		Amount:    row.Amount,
		Status:    strings.ToLower(row.Status),
		OpenPrice: row.OpenPrice,
		Margin:    row.Margin,
		CreatedAt: time.Unix(0, row.CreatedAt).UTC(),
	}
	if row.Close != nil {
		out.Close = &model.OrderClose{
			CloseID:       row.Close.CloseID.String(),
			Source:        row.Close.Source,
			ClosePrice:    row.Close.ClosePrice,
			BalanceChange: row.Close.BalanceChange,
			CreatedAt:     time.Unix(0, row.Close.CreatedAt).UTC(),
		}
	}
	return out
}

// compile-time assurance that the broker seam is what this service expects.
var _ publisher = broker.Producer(nil)
