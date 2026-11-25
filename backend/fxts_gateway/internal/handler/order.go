package handler

import (
	"context"
	"net/http"
	"strconv"
	"uuid"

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
type OrderHandler struct {
	orders OrderService
	auth   AuthService
}

func NewOrderHandler(orders OrderService, auth AuthService) *OrderHandler {
	return &OrderHandler{orders: orders, auth: auth}
}

// List reads one page of the caller's orders, newest first, narrowed by the query
// parameters. The cursor is opaque: a client passes back what it was given and
// never reads it.
func (h *OrderHandler) List(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireScope(w, r, h.auth, model.ScopeOrdersRead)
	if !ok {
		return
	}

	query := r.URL.Query()
	filter := service.OrderFilter{
		Symbol: query.Get("symbol"),
		Status: query.Get("status"),
		Cursor: query.Get("cursor"),
	}

	if raw := query.Get("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil {
			respondServiceErr(w, r, &service.ValidationError{Field: "limit", Reason: "must be a whole number"})
			return
		}
		filter.Limit = limit
	}
	if raw := query.Get("account_id"); raw != "" {
		accountID, err := uuid.Parse(raw)
		if err != nil {
			respondServiceErr(w, r, &service.ValidationError{Field: "account_id", Reason: "must be a uuid"})
			return
		}
		filter.AccountID = accountID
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
// retries with. See docs/adr/0003.
func (h *OrderHandler) Submit(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireScope(w, r, h.auth, model.ScopeOrdersWrite)
	if !ok {
		return
	}

	var req model.OrderCommandRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	result, err := h.orders.Submit(r.Context(), userID, req)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusAccepted, result)
}
