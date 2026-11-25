package handler

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
)

// TestTradingRoutesAskForTheirScope pins the rule that a valid token is not
// enough: each trading endpoint names the scope it needs, and a token without it
// is refused before the service is called. 403 rather than 401 because the token
// is fine — the caller is simply not allowed to do this. See docs/adr/0004.
func TestTradingRoutesAskForTheirScope(t *testing.T) {
	id := uuid.New()

	for _, tc := range []struct {
		name    string
		method  string
		path    string
		body    string
		granted []string
	}{
		{"read without accounts:read", http.MethodGet, "/accounts", "", []string{model.ScopeOrdersRead}},
		{"rename without accounts:write", http.MethodPut, "/accounts", `{"account_id":"00000000-0000-0000-0000-000000000000","alias":"main"}`, []string{model.ScopeAccountsRead}},
		{"orders list without orders:read", http.MethodGet, "/orders", "", []string{model.ScopeAccountsRead}},
		{"submit without orders:write", http.MethodPost, "/orders", `{"action":"place","account_id":"00000000-0000-0000-0000-000000000000","symbol":"EURUSD","side":"buy","amount":1}`, []string{model.ScopeOrdersRead}},
		{"no scopes at all", http.MethodGet, "/accounts", "", []string{}},
	} {
		auth := &stubAuth{userID: id, scopes: tc.granted}
		code, errCode, _ := newAPI(auth, &stubUsers{}).call(t, tc.method, tc.path, "tok", jsonType, tc.body)
		if code != http.StatusForbidden || errCode != "scope_missing" {
			t.Errorf("%s = %d %s, want 403 scope_missing", tc.name, code, errCode)
		}
	}
}

// TestTradingRoutesRequireBearer: the trading endpoints answer the same 401 as
// every other authenticated route, and they answer it before parsing the body.
func TestTradingRoutesRequireBearer(t *testing.T) {
	auth := &stubAuth{verifyErr: service.ErrMissingAuthorization}
	orders := &stubOrders{result: model.OrderResult{OrderID: "o", Status: "pending"}}
	api := &api{auth: auth, users: &stubUsers{}, accounts: &stubAccounts{}, orders: orders}

	for _, tc := range []struct{ method, path, body string }{
		{http.MethodGet, "/accounts", ""},
		{http.MethodPut, "/accounts", `{"account_id":"00000000-0000-0000-0000-000000000000","alias":"main"}`},
		{http.MethodGet, "/orders", ""},
		{http.MethodPost, "/orders", `{"action":"place","account_id":"00000000-0000-0000-0000-000000000000","symbol":"EURUSD","side":"buy","amount":1}`},
	} {
		code, errCode, _ := api.call(t, tc.method, tc.path, "", jsonType, tc.body)
		if code != http.StatusUnauthorized || errCode != "missing_authorization" {
			t.Errorf("%s %s without a token = %d %s, want 401 missing_authorization", tc.method, tc.path, code, errCode)
		}
	}
	if orders.body.Action != "" {
		t.Errorf("the request reached the service despite no token: %+v", orders.body)
	}
}

func TestTradingEndpointStatuses(t *testing.T) {
	id := uuid.New()
	accountID := uuid.New()
	orderID := uuid.New()

	auth := &stubAuth{userID: id}
	api := newAPI(auth, &stubUsers{})
	api.accounts.list = model.AccountList{Items: []model.AccountResponse{{
		AccountID: accountID.String(), Alias: "Main", Status: model.AccountActive,
		Balance: ptr("1000000.0000000000"), Provisioned: true, CreatedAt: time.Now().UTC(),
	}}}
	api.accounts.account = model.AccountResponse{AccountID: accountID.String(), Alias: "Main 2", Status: model.AccountActive, Provisioned: true}
	api.orders.page = model.OrderPage{Items: []model.OrderResponse{{
		OrderID: orderID.String(), AccountID: accountID.String(), Symbol: "EURUSD", Side: "buy",
		Amount: 1, Status: model.OrderOpen, OpenPrice: "1.0850000000", Margin: "10.0000000000",
	}}}
	api.orders.result = model.OrderResult{OrderID: orderID.String(), Status: model.OrderPending}

	tests := []struct {
		name     string
		method   string
		path     string
		body     string
		wantCode int
	}{
		{"accounts list", http.MethodGet, "/accounts", "", http.StatusOK},
		{"accounts rename", http.MethodPut, "/accounts", `{"account_id":"` + accountID.String() + `","alias":"Main 2"}`, http.StatusOK},
		{"orders list", http.MethodGet, "/orders", "", http.StatusOK},
		{"orders submit", http.MethodPost, "/orders", `{"action":"place","account_id":"` + accountID.String() + `","symbol":"EURUSD","side":"buy","amount":1}`, http.StatusAccepted},
	}

	for _, tc := range tests {
		code, errCode, _ := api.call(t, tc.method, tc.path, "tok", jsonType, tc.body)
		if code != tc.wantCode {
			t.Errorf("%s = %d %s, want %d", tc.name, code, errCode, tc.wantCode)
		}
	}
}

// TestOrderSubmitBodyIsPendingOnly pins POST /orders' whole response: a pending
// status and the order id, and nothing else. command_id is the wire's idempotency
// key rather than something a client retries with, so it never appears here —
// see docs/adr/0003.
func TestOrderSubmitBodyIsPendingOnly(t *testing.T) {
	accountID := uuid.New()
	orderID := uuid.New()

	api := newAPI(&stubAuth{userID: uuid.New()}, &stubUsers{})
	api.orders.result = model.OrderResult{OrderID: orderID.String(), Status: model.OrderPending}

	rec := api.do(t, http.MethodPost, "/orders", "tok", jsonType, `{"action":"place","account_id":"`+accountID.String()+`","symbol":"EURUSD","side":"buy","amount":1}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", rec.Code)
	}

	var body map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("body is not an object: %q", rec.Body.String())
	}
	if len(body) != 2 {
		t.Errorf("body has %d fields (%s), want order_id and status only", len(body), rec.Body.String())
	}
	for _, banned := range []string{"command_id", "account_id", "created_at", "error"} {
		if _, ok := body[banned]; ok {
			t.Errorf("body carries %q: %s", banned, rec.Body.String())
		}
	}
	if !strings.Contains(rec.Body.String(), `"status":"pending"`) {
		t.Errorf("body = %s, want status pending", rec.Body.String())
	}
}

// TestOrderSubmitDecodesBothActions: action picks the shape, and what the service
// was handed is the whole body — including order_id, which only close needs.
func TestOrderSubmitDecodesBothActions(t *testing.T) {
	orderID, accountID := uuid.New(), uuid.New()

	for _, tc := range []struct {
		name, body string
		wantAction string
		wantOrder  bool
	}{
		{"place", `{"action":"place","account_id":"` + accountID.String() + `","symbol":"EURUSD","side":"sell","amount":25}`, model.ActionPlace, false},
		{"close", `{"action":"close","account_id":"` + accountID.String() + `","order_id":"` + orderID.String() + `"}`, model.ActionClose, true},
	} {
		orders := &stubOrders{result: model.OrderResult{Status: model.OrderPending}}
		api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: &stubAccounts{}, orders: orders}

		if code, _, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, tc.body); code != http.StatusAccepted {
			t.Fatalf("%s: status = %d, want 202", tc.name, code)
		}
		if orders.body.Action != tc.wantAction {
			t.Errorf("%s: action = %q, want %q", tc.name, orders.body.Action, tc.wantAction)
		}
		if orders.body.AccountID != accountID {
			t.Errorf("%s: account_id = %v, want %v", tc.name, orders.body.AccountID, accountID)
		}
		if got := orders.body.OrderID != uuid.Nil(); got != tc.wantOrder {
			t.Errorf("%s: order_id present = %v, want %v", tc.name, got, tc.wantOrder)
		}
	}
}

// TestOrderSubmitRejectsUnknownFields: the decoder refuses a field it has never
// heard of, before anything about the action is settled. Which fields each action
// may name is decided at the edge too — TestOrderSubmitRefusesWithoutPublishing
// pins that, and internal/service/orders_test.go covers the wire translation of
// what survives that.
func TestOrderSubmitRejectsUnknownFields(t *testing.T) {
	api := newAPI(&stubAuth{userID: uuid.New()}, &stubUsers{})
	accountID := uuid.New()

	for _, body := range []string{
		`{"action":"place","account_id":"` + accountID.String() + `","symbol":"EURUSD","side":"buy","amount":1,"client_order_id":"mine"}`,
		`{"action":"place","account_id":"` + accountID.String() + `","symbol":"EURUSD","side":"buy","amount":1,"user_id":"00000000-0000-0000-0000-000000000000"}`,
		`{"action":"place","account_id":"` + accountID.String() + `","symbol":"EURUSD","side":"buy","amount":1,"source":"GATEWAY_ADMIN"}`,
	} {
		code, errCode, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, body)
		if code != http.StatusBadRequest || errCode != "field_not_allowed" {
			t.Errorf("%s = %d %s, want 400 field_not_allowed", body, code, errCode)
		}
	}
}

// TestRenameOnlyTakesAliasAndID: PUT /accounts accepts exactly the two fields a
// caller may name; alias is the only one it can change.
func TestRenameOnlyTakesAliasAndID(t *testing.T) {
	accountID := uuid.New()
	accounts := &stubAccounts{account: model.AccountResponse{AccountID: accountID.String(), Alias: "Main", Status: model.AccountActive, Provisioned: true}}
	api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: accounts, orders: &stubOrders{}}

	code, errCode, _ := api.call(t, http.MethodPut, "/accounts", "tok", jsonType, `{"account_id":"`+accountID.String()+`","alias":"Main"}`)
	if code != http.StatusOK {
		t.Fatalf("status = %d %s, want 200", code, errCode)
	}
	if accounts.renameReq.AccountID != accountID || accounts.renameReq.Alias != "Main" {
		t.Errorf("service got %+v", accounts.renameReq)
	}

	for _, body := range []string{
		`{"account_id":"` + accountID.String() + `","alias":"Main","balance":"5"}`,
		`{"account_id":"` + accountID.String() + `","alias":"Main","status":"deleted"}`,
	} {
		code, errCode, _ := api.call(t, http.MethodPut, "/accounts", "tok", jsonType, body)
		if code != http.StatusBadRequest || errCode != "field_not_allowed" {
			t.Errorf("%s = %d %s, want 400 field_not_allowed", body, code, errCode)
		}
	}
}

func TestAccountsListQuery(t *testing.T) {
	accounts := &stubAccounts{}
	api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: accounts, orders: &stubOrders{}}

	for _, tc := range []struct {
		query   string
		want    bool
		wantErr bool
	}{
		{"", false, false},
		{"?include_deleted=true", true, false},
		{"?include_deleted=false", false, false},
		{"?include_deleted=maybe", false, true},
		{"?include_deleted=", false, false},
	} {
		code, errCode, _ := api.call(t, http.MethodGet, "/accounts"+tc.query, "tok", "", "")
		if tc.wantErr {
			if code != http.StatusUnprocessableEntity || errCode != "validation_failed" {
				t.Errorf("%s = %d %s, want 422 validation_failed", tc.query, code, errCode)
			}
			continue
		}
		if code != http.StatusOK {
			t.Errorf("%s = %d %s, want 200", tc.query, code, errCode)
		}
		if accounts.includeDeleted != tc.want {
			t.Errorf("%s: include_deleted = %v, want %v", tc.query, accounts.includeDeleted, tc.want)
		}
	}
}

// TestOrdersQueryBecomesAFilter pins the query surface: every parameter is settled
// here into the filter the service reads, and a bad one is answered with the field
// that is wrong rather than a vague 400 — and without asking for a page, so a
// request nobody can act on is not also a read on fxts_trading.
func TestOrdersQueryBecomesAFilter(t *testing.T) {
	accountID := uuid.New()
	keyOrder := uuid.New()
	keyNanos := time.Now().Add(-time.Hour).UnixNano()
	// Whatever this service issued, as an opaque string: the handler never reads it,
	// it only asks the service whether it is one (see internal/service/cursor.go).
	cursor := base64.RawURLEncoding.EncodeToString([]byte(strconv.FormatInt(keyNanos, 10) + ":" + keyOrder.String()))

	for _, tc := range []struct {
		name    string
		query   string
		want    service.OrderFilter
		wantErr string
	}{
		{"bare", "", service.OrderFilter{Limit: model.DefaultOrderLimit}, ""},
		{"all", "?limit=25&account_id=" + accountID.String() + "&symbol=EURUSD&status=closed&cursor=" + cursor,
			service.OrderFilter{Limit: 25, AccountID: accountID, Symbol: "EURUSD", Status: "closed", KeyNanos: keyNanos, KeyOrderID: keyOrder}, ""},
		{"a status in either casing", "?status=OPEN", service.OrderFilter{Limit: model.DefaultOrderLimit, Status: "open"}, ""},
		{"limit not a number", "?limit=many", service.OrderFilter{}, "limit"},
		{"limit over the ceiling", "?limit=10000", service.OrderFilter{}, "limit"},
		{"account_id not a uuid", "?account_id=123", service.OrderFilter{}, "account_id"},
		{"symbol in lowercase", "?symbol=eurusd", service.OrderFilter{}, "symbol"},
		{"status this service cannot report", "?status=pending", service.OrderFilter{}, "status"},
		{"cursor that is not a cursor", "?cursor=not-a-cursor", service.OrderFilter{}, "cursor"},
	} {
		orders := &stubOrders{page: model.OrderPage{Items: []model.OrderResponse{}}}
		api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: &stubAccounts{}, orders: orders}

		code, errCode, message := api.call(t, http.MethodGet, "/orders"+tc.query, "tok", "", "")
		if tc.wantErr != "" {
			if code != http.StatusUnprocessableEntity || errCode != "validation_failed" {
				t.Errorf("%s = %d %s, want 422 validation_failed", tc.name, code, errCode)
			}
			if !strings.Contains(message, tc.wantErr) {
				t.Errorf("%s: message %q does not name %q", tc.name, message, tc.wantErr)
			}
			if orders.listCalls != 0 {
				t.Errorf("%s asked for a page anyway", tc.name)
			}
			continue
		}
		if code != http.StatusOK {
			t.Fatalf("%s: status = %d %s, want 200", tc.name, code, errCode)
		}
		if orders.filter != tc.want {
			t.Errorf("%s: filter = %+v, want %+v", tc.name, orders.filter, tc.want)
		}
	}
}

// TestOrderSubmitRefusesWithoutPublishing: which action the body names, and only the
// fields that action needs, is settled at the edge — an order nobody can place is not
// worth a publish, and the caller hears which field was wrong rather than learning it
// from a command trading half-understands (see docs/adr/0003).
func TestOrderSubmitRefusesWithoutPublishing(t *testing.T) {
	accountID, orderID := uuid.New(), uuid.New()
	idText, orderText := accountID.String(), orderID.String()

	for _, tc := range []struct{ name, body, wantField string }{
		{"no action", `{"account_id":"` + idText + `","symbol":"EURUSD","side":"buy","amount":1}`, "action"},
		{"an action that is not one", `{"action":"cancel","account_id":"` + idText + `"}`, "action"},
		{"no account", `{"action":"place","symbol":"EURUSD","side":"buy","amount":1}`, "account_id"},
		{"a symbol trading would refuse", `{"action":"place","account_id":"` + idText + `","symbol":"eurusd","side":"buy","amount":1}`, "symbol"},
		{"a side that is not one", `{"action":"place","account_id":"` + idText + `","symbol":"EURUSD","side":"long","amount":1}`, "side"},
		{"no amount", `{"action":"place","account_id":"` + idText + `","symbol":"EURUSD","side":"buy"}`, "amount"},
		{"an order_id on a place", `{"action":"place","account_id":"` + idText + `","symbol":"EURUSD","side":"buy","amount":1,"order_id":"` + orderText + `"}`, "order_id"},
		{"no order_id on a close", `{"action":"close","account_id":"` + idText + `"}`, "order_id"},
		{"a symbol on a close", `{"action":"close","account_id":"` + idText + `","order_id":"` + orderText + `","symbol":"EURUSD"}`, "symbol"},
	} {
		orders := &stubOrders{result: model.OrderResult{Status: model.OrderPending}}
		api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: &stubAccounts{}, orders: orders}

		code, errCode, message := api.call(t, http.MethodPost, "/orders", "tok", jsonType, tc.body)
		if code != http.StatusUnprocessableEntity || errCode != "validation_failed" {
			t.Errorf("%s = %d %s, want 422 validation_failed", tc.name, code, errCode)
		}
		if !strings.Contains(message, tc.wantField) {
			t.Errorf("%s: message %q does not name %q", tc.name, message, tc.wantField)
		}
		if orders.submitCalls != 0 {
			t.Errorf("%s published anyway: %+v", tc.name, orders.body)
		}
	}
}

// TestOrderSubmitHandsDownTheNormalizedBody: what the service is given is the API's
// own vocabulary, normalized — the lowercase side and the action it spells for the
// topic itself.
func TestOrderSubmitHandsDownTheNormalizedBody(t *testing.T) {
	accountID := uuid.New()
	orders := &stubOrders{result: model.OrderResult{Status: model.OrderPending}}
	api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: &stubAccounts{}, orders: orders}

	body := `{"action":"PLACE","account_id":"` + accountID.String() + `","symbol":"EURUSD","side":"SELL","amount":25}`
	if code, errCode, _ := api.call(t, http.MethodPost, "/orders", "tok", jsonType, body); code != http.StatusAccepted {
		t.Fatalf("status = %d %s, want 202", code, errCode)
	}
	want := model.OrderCommandRequest{Action: model.ActionPlace, AccountID: accountID, Symbol: "EURUSD", Side: model.SideSell, Amount: 25}
	if orders.body != want {
		t.Errorf("service got %+v, want %+v", orders.body, want)
	}
}

// TestRenameRefusesWithoutWriting: an alias nobody could rename away later, or no
// account to rename, is answered here rather than written.
func TestRenameRefusesWithoutWriting(t *testing.T) {
	accountID := uuid.New()

	for _, tc := range []struct{ name, body, wantField string }{
		{"no alias", `{"account_id":"` + accountID.String() + `","alias":""}`, "alias"},
		{"spaces only", `{"account_id":"` + accountID.String() + `","alias":"   "}`, "alias"},
		{"over the ceiling", `{"account_id":"` + accountID.String() + `","alias":"` + strings.Repeat("x", maxAliasLen+1) + `"}`, "alias"},
		{"a newline", `{"account_id":"` + accountID.String() + `","alias":"bad\nname"}`, "alias"},
		{"no account", `{"alias":"Nameless"}`, "account_id"},
	} {
		accounts := &stubAccounts{account: model.AccountResponse{AccountID: accountID.String()}}
		api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: accounts, orders: &stubOrders{}}

		code, errCode, message := api.call(t, http.MethodPut, "/accounts", "tok", jsonType, tc.body)
		if code != http.StatusUnprocessableEntity || errCode != "validation_failed" {
			t.Errorf("%s = %d %s, want 422 validation_failed", tc.name, code, errCode)
		}
		if !strings.Contains(message, tc.wantField) {
			t.Errorf("%s: message %q does not name %q", tc.name, message, tc.wantField)
		}
		if accounts.renameCalls != 0 {
			t.Errorf("%s renamed anyway: %+v", tc.name, accounts.renameReq)
		}
	}

	// Surrounding whitespace is not part of the name, and the case the user typed is
	// kept: the service is handed the label to store, already trimmed.
	accounts := &stubAccounts{account: model.AccountResponse{AccountID: accountID.String()}}
	api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: accounts, orders: &stubOrders{}}
	if code, errCode, _ := api.call(t, http.MethodPut, "/accounts", "tok", jsonType,
		`{"account_id":"`+accountID.String()+`","alias":"  My Desk  "}`); code != http.StatusOK {
		t.Fatalf("a legal alias = %d %s, want 200", code, errCode)
	}
	if accounts.renameReq.Alias != "My Desk" || accounts.renameReq.AccountID != accountID {
		t.Errorf("service got %+v, want the trimmed alias and the account id", accounts.renameReq)
	}
}

// TestOrdersPageBody: items is always an array, and next_cursor is null on the
// last page rather than an empty string a client might send back.
func TestOrdersPageBody(t *testing.T) {
	api := newAPI(&stubAuth{userID: uuid.New()}, &stubUsers{})
	api.orders.page = model.OrderPage{Items: []model.OrderResponse{}}

	rec := api.do(t, http.MethodGet, "/orders", "tok", "", "")
	if !strings.Contains(rec.Body.String(), `"items":[]`) {
		t.Errorf("body = %s, want an empty items array", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"next_cursor":null`) {
		t.Errorf("body = %s, want next_cursor null on the last page", rec.Body.String())
	}

	cursor := "aGN1cnNvcg"
	api.orders.page = model.OrderPage{NextCursor: &cursor}
	rec = api.do(t, http.MethodGet, "/orders", "tok", "", "")
	if !strings.Contains(rec.Body.String(), `"next_cursor":"`+cursor+`"`) {
		t.Errorf("body = %s, want the cursor handed back", rec.Body.String())
	}
}

// TestTradingErrorMapping covers the codes the trading endpoints can answer. Each
// is produced through the endpoint that reports it, so the table also pins which
// service error is reachable from which route.
func TestTradingErrorMapping(t *testing.T) {
	// ids that are actually ids: a request naming none is refused at the edge, so
	// these bodies carry a real one and the service's answer is what the response is
	// about. The zero uuid would prove only that the handler notices its absence.
	tests := []struct {
		err      error
		method   string
		path     string
		body     string
		wantCode int
		wantText string
	}{
		{service.ErrScopeMissing, http.MethodGet, "/accounts", "", http.StatusForbidden, "scope_missing"},
		{service.ErrAccountNotFound, http.MethodGet, "/orders?account_id=11111111-1111-1111-1111-111111111111", "", http.StatusNotFound, "account_not_found"},
		{service.ErrAccountNotFound, http.MethodPut, "/accounts", `{"account_id":"11111111-1111-1111-1111-111111111111","alias":"main"}`, http.StatusNotFound, "account_not_found"},
		{service.ErrOrderNotFound, http.MethodPost, "/orders", `{"action":"close","account_id":"11111111-1111-1111-1111-111111111111","order_id":"22222222-2222-2222-2222-222222222222"}`, http.StatusNotFound, "order_not_found"},
		{service.ErrAliasTaken, http.MethodPut, "/accounts", `{"account_id":"11111111-1111-1111-1111-111111111111","alias":"main"}`, http.StatusConflict, "alias_taken"},
		{service.ErrAccountBound, http.MethodPut, "/accounts", `{"account_id":"11111111-1111-1111-1111-111111111111","alias":"main"}`, http.StatusConflict, "account_bound"},
		{service.ErrUserSuspended, http.MethodPost, "/orders", `{"action":"place","account_id":"11111111-1111-1111-1111-111111111111","symbol":"EURUSD","side":"buy","amount":1}`, http.StatusForbidden, "user_suspended"},
		{service.ErrTooManyRequests, http.MethodPost, "/orders", `{"action":"place","account_id":"11111111-1111-1111-1111-111111111111","symbol":"EURUSD","side":"buy","amount":1}`, http.StatusTooManyRequests, "too_many_requests"},
		{service.ErrTradingDown, http.MethodGet, "/accounts", "", http.StatusServiceUnavailable, "trading_unavailable"},
		{service.ErrTradingDown, http.MethodGet, "/orders", "", http.StatusServiceUnavailable, "trading_unavailable"},
		{service.ErrPublishFailed, http.MethodPost, "/orders", `{"action":"place","account_id":"11111111-1111-1111-1111-111111111111","symbol":"EURUSD","side":"buy","amount":1}`, http.StatusServiceUnavailable, "order_publish_failed"},
		{errors.New("pool: connection refused"), http.MethodGet, "/orders", "", http.StatusInternalServerError, "internal_error"},
	}

	for _, tc := range tests {
		accounts := &stubAccounts{listErr: tc.err, rename: tc.err}
		orders := &stubOrders{list: tc.err, submit: tc.err}
		api := &api{auth: &stubAuth{userID: uuid.New()}, users: &stubUsers{}, accounts: accounts, orders: orders}

		code, errCode, message := api.call(t, tc.method, tc.path, "tok", jsonType, tc.body)
		if code != tc.wantCode || errCode != tc.wantText {
			t.Errorf("%v via %s %s = %d %s, want %d %s", tc.err, tc.method, tc.path, code, errCode, tc.wantCode, tc.wantText)
		}
		if message == "" {
			t.Errorf("%v: empty message", tc.err)
		}
	}
}

// TestTradingInternalErrorLeaksNothing: fxts_trading's connection string and the
// view names must stay in the logs.
func TestTradingInternalErrorLeaksNothing(t *testing.T) {
	api := newAPI(&stubAuth{userID: uuid.New()}, &stubUsers{})
	api.accounts.listErr = errors.New(`pq: permission denied for table accounts (user=fxts_gateway, dsn=postgres://fxts_gateway:gateway-read@127.0.0.1:5433)`)

	_, _, message := api.call(t, http.MethodGet, "/accounts", "tok", "", "")
	for _, banned := range []string{"pq:", "fxts_gateway", "5433", "dsn"} {
		if strings.Contains(message, banned) {
			t.Errorf("internal error leaked %q: %q", banned, message)
		}
	}
}

func ptr[T any](v T) *T { return &v }
