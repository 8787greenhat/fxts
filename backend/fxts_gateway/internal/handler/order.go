package handler

import (
	"context"
	"net/http"
	"uuid"

	"fxts_gateway/internal/metrics"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
)

// OrderService is what the order handlers need from internal/service.
type OrderService interface {
	List(ctx context.Context, userID uuid.UUID, filter service.OrderFilter) (model.OrderPage, error)
	Submit(ctx context.Context, userID uuid.UUID, req model.OrderCommandRequest) (model.OrderResult, error)
}

// OrderHandler answers GET /orders and POST /orders. POST is one endpoint with an
// action field rather than two routes, so a client cannot reach a path the gateway
// has no rule for.
//
// limiter is required, and it bounds POST /orders only. A read costs this service a
// query; a write costs fxts_trading a command with money behind it, which is why
// only the write has a ceiling here and why nginx covers the reads (docs/fxts_gateway/TODO.md).
type OrderHandler struct {
	orders  OrderService
	auth    AuthService
	limiter *RateLimiter
}

func NewOrderHandler(orders OrderService, auth AuthService, limiter *RateLimiter) *OrderHandler {
	return &OrderHandler{orders: orders, auth: auth, limiter: limiter}
}

// List reads one page of the caller's orders, newest first, narrowed by the query
// parameters. The cursor is opaque: a client passes back what it was given and
// never reads it.
//
// Every parameter is settled here, so a request the endpoint cannot answer is
// answered without reaching the service at all. The cursor is the one thing this
// package cannot judge on its own — it is the service's token — so the service's
// decoder is asked, and a page is only requested once it accepted one.
func (h *OrderHandler) List(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireScope(w, r, h.auth, model.ScopeOrdersRead)
	if !ok {
		return
	}

	query := r.URL.Query()

	accountID, err := queryUUID("account_id", query)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	limit, err := queryLimit(query)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	symbol, err := queryText("symbol", query, ValidateSymbol)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	status, err := queryText("status", query, ValidateStatus)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	keyNanos, keyOrderID, err := service.DecodeCursor(query.Get("cursor"))
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}

	filter := service.OrderFilter{
		AccountID:  accountID,
		Symbol:     symbol,
		Status:     status,
		Limit:      limit,
		KeyNanos:   keyNanos,
		KeyOrderID: keyOrderID,
	}

	page, err := h.orders.List(r.Context(), userID, filter)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, page)
}

// Submit publishes one order command and answers 202 once the broker acked it.
// The status is pending and there is no command_id in the body: the gateway has
// read nothing back, and the wire's idempotency key is not something a client
// retries with. See docs/adr/fxts_gateway/0003.
//
// The rate limit is spent first, right after the token is verified: the caller has
// to be known to spend their own ceiling rather than an anonymous one, and from
// there nothing else runs — no body decode, no validation, no trading read, no
// publish. A command that is over the limit is one fxts_trading never sees, which is
// the whole point.
//
// Which action the body names, and only the fields that action needs, is settled
// next, also before the service is asked — an order nobody can place is not worth a
// publish, and a body that mixes the two shapes is a client mistake the caller
// should hear about rather than a command trading half-understands.
func (h *OrderHandler) Submit(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireScope(w, r, h.auth, model.ScopeOrdersWrite)
	if !ok {
		return
	}

	if !h.limiter.allow(userID) {
		// Counted here rather than inside the limiter: the limiter is a token bucket
		// with no idea that refusing it is an operational event, and this is the place
		// that knows the request was an order command rather than a read.
		metrics.RateLimitReject()
		respondTooManyRequests(w)
		return
	}

	var req model.OrderCommandRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	req, err := validateOrderCommand(req)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}

	result, err := h.orders.Submit(r.Context(), userID, req)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusAccepted, result)
}
