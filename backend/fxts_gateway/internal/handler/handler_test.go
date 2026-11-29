package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
	"fxts_gateway/internal/stream"
)

// stubAuth answers token checks without signing anything, so the tests cover the
// HTTP layer only. It grants every scope unless a test names fewer: what these
// tests are about is which scope an endpoint asks for, so the stub is permissive
// by default and restrictive only when told.
type stubAuth struct {
	userID      uuid.UUID
	scopes      []string
	verifyErr   error
	pair        model.TokenPair
	loginErr    error
	refreshPair model.TokenPair
	refreshErr  error
	logoutErr   error
	// streamExpiresAt is when a stream grant stops being true. Only a test about a
	// stream ending on its own sets it; everything else gets an hour, so a stream
	// under test is never closed by its token by accident.
	streamExpiresAt time.Time
	streamErr       error

	loginCalls int
	loginReq   model.Credential
}

func (s *stubAuth) Login(_ context.Context, cred model.Credential) (model.TokenPair, error) {
	s.loginCalls++
	s.loginReq = cred
	return s.pair, s.loginErr
}

func (s *stubAuth) Refresh(context.Context, string) (model.TokenPair, error) {
	return s.refreshPair, s.refreshErr
}

func (s *stubAuth) Logout(context.Context, string) error { return s.logoutErr }

func (s *stubAuth) VerifyAccessToken(string) (uuid.UUID, []string, error) {
	if s.verifyErr != nil {
		return uuid.UUID{}, nil, s.verifyErr
	}
	if s.scopes == nil {
		return s.userID, model.ScopesForRole(model.RoleUser), nil
	}
	return s.userID, s.scopes, nil
}

// VerifyStreamToken answers with the same identity and scopes, plus an expiry the
// stub chooses rather than one it signs: the handler's rule about a stream outliving
// its token is about what it does with the expiry, not about how it was verified.
func (s *stubAuth) VerifyStreamToken(string) (service.StreamGrant, error) {
	if s.streamErr != nil {
		return service.StreamGrant{}, s.streamErr
	}
	scopes := s.scopes
	if scopes == nil {
		scopes = model.ScopesForRole(model.RoleUser)
	}
	expires := s.streamExpiresAt
	if expires.IsZero() {
		expires = time.Now().Add(time.Hour)
	}
	return service.StreamGrant{UserID: s.userID, Scopes: scopes, ExpiresAt: expires}, nil
}

// stubUsers answers the account operations with canned values and errors.
type stubUsers struct {
	create    model.UserResponse
	createErr error
	me        model.UserResponse
	meErr     error
	patch     model.UserResponse
	patchErr  error
	passErr   error
	delErr    error

	createCalls int
	patchCalls  int
	passCalls   int
	createReq   model.CreateUserRequest
	patchReq    model.PatchUserRequest
}

func (s *stubUsers) Create(_ context.Context, req model.CreateUserRequest) (model.UserResponse, error) {
	s.createCalls++
	s.createReq = req
	return s.create, s.createErr
}

func (s *stubUsers) Me(context.Context, uuid.UUID) (model.UserResponse, error) {
	return s.me, s.meErr
}

func (s *stubUsers) Patch(_ context.Context, _ uuid.UUID, req model.PatchUserRequest) (model.UserResponse, error) {
	s.patchCalls++
	s.patchReq = req
	return s.patch, s.patchErr
}

func (s *stubUsers) ChangePassword(context.Context, uuid.UUID, string, string) error {
	s.passCalls++
	return s.passErr
}

func (s *stubUsers) Delete(context.Context, uuid.UUID) error { return s.delErr }

// stubAccounts and stubOrders answer the trading endpoints with canned values and
// errors, and record what the handler passed down: what the query parameters
// became, and what the body decoded to. The counts say whether the service was asked
// at all, which is what the tests about refusal are about: a request the endpoint
// refused on its own rules never reaches internal/service (see internal/handler/validate.go).
type stubAccounts struct {
	list    model.AccountList
	listErr error
	account model.AccountResponse
	rename  error
	// owned is what a trade stream is allowed to show: the account ids as they
	// appear on the wire, which is the only thing the fan-out routes by.
	owned    []string
	ownedErr error

	listCalls      int
	renameCalls    int
	ownedCalls     int
	includeDeleted bool
	renameReq      model.RenameAccountRequest
}

func (s *stubAccounts) OwnedIDs(_ context.Context, _ uuid.UUID) ([]string, error) {
	s.ownedCalls++
	return s.owned, s.ownedErr
}

func (s *stubAccounts) List(_ context.Context, _ uuid.UUID, includeDeleted bool) (model.AccountList, error) {
	s.listCalls++
	s.includeDeleted = includeDeleted
	return s.list, s.listErr
}

func (s *stubAccounts) Rename(_ context.Context, _ uuid.UUID, req model.RenameAccountRequest) (model.AccountResponse, error) {
	s.renameCalls++
	s.renameReq = req
	return s.account, s.rename
}

type stubOrders struct {
	page   model.OrderPage
	list   error
	result model.OrderResult
	submit error

	listCalls   int
	submitCalls int
	filter      service.OrderFilter
	body        model.OrderCommandRequest
}

func (s *stubOrders) List(_ context.Context, _ uuid.UUID, filter service.OrderFilter) (model.OrderPage, error) {
	s.listCalls++
	s.filter = filter
	return s.page, s.list
}

func (s *stubOrders) Submit(_ context.Context, _ uuid.UUID, req model.OrderCommandRequest) (model.OrderResult, error) {
	s.submitCalls++
	s.body = req
	return s.result, s.submit
}

// envelope is the parsed failure body.
type envelope struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// api is the whole HTTP surface with its stubs attached, so a test can set one
// endpoint's answer without rebuilding the router.
type api struct {
	auth     *stubAuth
	users    *stubUsers
	accounts *stubAccounts
	orders   *stubOrders
	limiter  *RateLimiter
	hub      *stream.Hub
	// wsPing is how often a stream probes its peer. Zero means no probe, which is
	// what every test that is not about a dead client wants.
	wsPing time.Duration
}

// orderRateTest is the ceiling newAPI wires in for tests that are not about rate
// limiting: high enough that no other test hits it by accident. A test that is about
// the limit replaces it — see ratelimit_test.go.
const orderRateTest = 100

// wsLimits are the hub's bounds newAPI wires in: roomy enough that no test reaches
// them by accident, and small enough that a test about a limit can lower one.
func wsLimits() stream.Limits {
	return stream.Limits{
		MaxConnections:   100,
		MaxTradesPerUser: 10,
		SendQueueMax:     16,
		QuoteMaxAge:      time.Second,
		QuoteMaxSkew:     5 * time.Second,
	}
}

// newAPI builds the api with every seam present. The limiter and the hub are part of
// that: POST /orders spends the first and GET /ws/trades spends the second, so an api
// without them would not be the router main builds.
func newAPI(auth *stubAuth, users *stubUsers) *api {
	return &api{
		auth:     auth,
		users:    users,
		accounts: &stubAccounts{},
		orders:   &stubOrders{},
		limiter:  NewRateLimiter(orderRateTest, nil),
		hub:      stream.NewHub(wsLimits()),
	}
}

func (a *api) router() http.Handler {
	return JSONErrors(Routes(
		NewAuthHandler(a.auth),
		NewUserHandler(a.users, a.auth),
		NewAccountHandler(a.accounts, a.auth),
		NewOrderHandler(a.orders, a.auth, a.limiter),
		NewWSHandler(a.auth, a.users, a.accounts, a.hub, a.wsPing),
		NewQuoteHandler(a.auth, a.hub),
	))
}

// do sends one request and hands back the raw response.
func (a *api) do(t *testing.T, method, path, token, contentType, body string) *httptest.ResponseRecorder {
	t.Helper()

	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	a.router().ServeHTTP(rec, req)
	return rec
}

// call sends one request and reports the status, the error code and the message.
func (a *api) call(t *testing.T, method, path, token, contentType, body string) (int, string, string) {
	t.Helper()

	rec := a.do(t, method, path, token, contentType, body)
	var got envelope
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil && rec.Body.Len() > 0 && rec.Code >= 400 {
		t.Fatalf("%s %s: body is not the error envelope: %q", method, path, rec.Body.String())
	}
	return rec.Code, got.Error.Code, got.Error.Message
}

func call(t *testing.T, auth *stubAuth, users *stubUsers, method, path, token, contentType, body string) (int, string, string) {
	t.Helper()
	return newAPI(auth, users).call(t, method, path, token, contentType, body)
}

const jsonType = "application/json"

func TestSignup(t *testing.T) {
	auth, users := &stubAuth{}, &stubUsers{create: model.UserResponse{Username: "alice"}}

	if code, _, _ := call(t, auth, users, http.MethodPost, "/users", "", jsonType, `{"username":"alice","password":"correct horse battery","email":"a@b.com"}`); code != http.StatusCreated {
		t.Errorf("valid signup = %d, want 201", code)
	}

	for _, body := range []string{
		`{"username":"alice","password":"correct horse battery","email":"a@b.com","role":"admin"}`,
		`{"username":"alice","password":"correct horse battery","email":"a@b.com","id":"00000000-0000-0000-0000-000000000000"}`,
		`{"username":"alice","password":"correct horse battery","email":"a@b.com","status":"suspended"}`,
	} {
		code, errCode, _ := call(t, auth, users, http.MethodPost, "/users", "", jsonType, body)
		if code != http.StatusBadRequest || errCode != "field_not_allowed" {
			t.Errorf("smuggled field in %s = %d %s, want 400 field_not_allowed", body, code, errCode)
		}
	}

	for _, tc := range []struct{ body, wantCode string }{
		{``, "empty_body"},
		{`{}`, "empty_body"},
		{`not json`, "malformed_json"},
		{`["alice"]`, "malformed_json"},
		{`{"username":`, "malformed_json"},
		{`{"username":"alice","password":[1,2],"email":"a@b.com"}`, "malformed_json"},
	} {
		_, code, _ := call(t, auth, users, http.MethodPost, "/users", "", jsonType, tc.body)
		if code != tc.wantCode {
			t.Errorf("body %q = code %q, want %q", tc.body, code, tc.wantCode)
		}
	}
}

// TestAccountRulesRefuseWithoutReachingTheService: what a signup, a login, a profile
// patch and a password change can be refused for is decided from the request alone,
// so a request that breaks one of those rules is answered without asking the service
// anything — no uniqueness read, no bcrypt comparison, no token minted.
func TestAccountRulesRefuseWithoutReachingTheService(t *testing.T) {
	for _, tc := range []struct {
		method    string
		path      string
		token     string
		body      string
		wantField string
	}{
		{http.MethodPost, "/users", "", `{"username":"a","password":"correct horse battery","email":"a@b.com"}`, "username"},
		{http.MethodPost, "/users", "", `{"username":"alice","password":"correct horse battery","email":"nope"}`, "email"},
		{http.MethodPost, "/users", "", `{"username":"alice","password":"short","email":"a@b.com"}`, "password"},
		{http.MethodPost, "/auth/login", "", `{"username":"","password":"correct horse battery"}`, "username"},
		{http.MethodPost, "/auth/login", "", `{"username":"alice","password":""}`, "password"},
		{http.MethodPatch, "/users/me", "tok", `{"username":"a b"}`, "username"},
		{http.MethodPatch, "/users/me", "tok", `{"email":"alice@example"}`, "email"},
		{http.MethodPut, "/users/me/password", "tok", `{"current_password":"correct horse battery","new_password":"short"}`, "password"},
	} {
		auth, users := &stubAuth{userID: uuid.New()}, &stubUsers{}
		code, errCode, message := call(t, auth, users, tc.method, tc.path, tc.token, jsonType, tc.body)
		if code != http.StatusUnprocessableEntity || errCode != "validation_failed" {
			t.Errorf("%s %s = %d %s, want 422 validation_failed", tc.method, tc.path, code, errCode)
		}
		if !strings.Contains(message, tc.wantField) {
			t.Errorf("%s %s: message %q does not name %q", tc.method, tc.path, message, tc.wantField)
		}
		if users.createCalls != 0 || users.patchCalls != 0 || users.passCalls != 0 || auth.loginCalls != 0 {
			t.Errorf("%s %s asked the service anyway: %+v %q", tc.method, tc.path, users, auth.loginReq)
		}
	}

	// A request that passes is handed down in the API's own normalized spelling: the
	// lowercase username the row is keyed on, and the address as its owner wrote it.
	auth, users := &stubAuth{userID: uuid.New()}, &stubUsers{create: model.UserResponse{Username: "alice"}}
	if code, errCode, _ := call(t, auth, users, http.MethodPost, "/users", "", jsonType,
		`{"username":"Alice","password":"correct horse battery","email":"Alice@Example.com"}`); code != http.StatusCreated {
		t.Fatalf("a legal signup = %d %s, want 201", code, errCode)
	}
	if users.createReq.Username != "alice" || users.createReq.Email != "Alice@Example.com" {
		t.Errorf("service got %+v, want the lowercase username and the address as typed", users.createReq)
	}

	// A login is not normalized: a name spelled wrongly has to cost the same bcrypt
	// run as one spelled right, so the service sees what the caller typed.
	auth = &stubAuth{userID: uuid.New()}
	if code, errCode, _ := call(t, auth, users, http.MethodPost, "/auth/login", "", jsonType,
		`{"username":"ALICE","password":"correct horse battery"}`); code != http.StatusOK {
		t.Fatalf("a legal login = %d %s, want 200", code, errCode)
	}
	if auth.loginReq.Username != "ALICE" {
		t.Errorf("service got %q, want the name as typed", auth.loginReq.Username)
	}
}

func TestContentTypeIsRequired(t *testing.T) {
	auth, users := &stubAuth{}, &stubUsers{}

	for _, ct := range []string{"", "text/plain", "application/xml", "application/json; charset=utf-8"} {
		code, errCode, _ := call(t, auth, users, http.MethodPost, "/users", "", ct, `{"username":"alice","password":"correct horse battery","email":"a@b.com"}`)
		if ct == "application/json; charset=utf-8" {
			if code != http.StatusCreated {
				t.Errorf("Content-Type %q = %d, want accepted", ct, code)
			}
			continue
		}
		if code != http.StatusBadRequest || errCode != "invalid_content_type" {
			t.Errorf("Content-Type %q = %d %s, want 400 invalid_content_type", ct, code, errCode)
		}
	}
}

func TestBodySizeLimit(t *testing.T) {
	auth, users := &stubAuth{}, &stubUsers{}

	under := `{"username":"alice","password":"correct horse battery","email":"a@b.com","junk":"` + strings.Repeat("x", maxBodyBytes-128) + `"}`
	if code, errCode, _ := call(t, auth, users, http.MethodPost, "/users", "", jsonType, under); code != http.StatusBadRequest || errCode != "field_not_allowed" {
		t.Errorf("body just under the limit = %d %s, want 400 field_not_allowed (size accepted)", code, errCode)
	}

	over := `{"username":"alice","password":"correct horse battery","email":"a@b.com","junk":"` + strings.Repeat("x", maxBodyBytes+1) + `"}`
	if code, errCode, _ := call(t, auth, users, http.MethodPost, "/users", "", jsonType, over); code != http.StatusBadRequest || errCode != "malformed_json" {
		t.Errorf("oversized body = %d %s, want 400 malformed_json", code, errCode)
	}
}

func TestAuthenticatedRoutesRequireBearer(t *testing.T) {
	auth := &stubAuth{verifyErr: service.ErrMissingAuthorization}
	users := &stubUsers{}

	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/users/me"},
		{http.MethodPatch, "/users/me"},
		{http.MethodPut, "/users/me/password"},
		{http.MethodDelete, "/users/me"},
	} {
		body := ""
		if tc.method == http.MethodPatch {
			body = `{"username":"bob"}`
		}
		if tc.method == http.MethodPut {
			body = `{"current_password":"aaaaaaaa","new_password":"bbbbbbbb"}`
		}
		code, errCode, _ := call(t, auth, users, tc.method, tc.path, "", jsonType, body)
		if code != http.StatusUnauthorized || errCode != "missing_authorization" {
			t.Errorf("%s %s without a token = %d %s, want 401 missing_authorization", tc.method, tc.path, code, errCode)
		}
	}
}

func TestEndpointStatuses(t *testing.T) {
	id := uuid.New()
	auth := &stubAuth{userID: id, pair: model.TokenPair{AccessToken: "a", RefreshToken: "r", TokenType: "Bearer", ExpiresIn: 900}}
	users := &stubUsers{
		create: model.UserResponse{ID: id, Username: "alice", Role: model.RoleUser},
		me:     model.UserResponse{ID: id, Username: "alice", Role: model.RoleUser},
		patch:  model.UserResponse{ID: id, Username: "bob", Role: model.RoleUser},
	}

	tests := []struct {
		name     string
		method   string
		path     string
		token    string
		body     string
		wantCode int
	}{
		{"signup", http.MethodPost, "/users", "", `{"username":"alice","password":"correct horse battery","email":"a@b.com"}`, http.StatusCreated},
		{"me", http.MethodGet, "/users/me", "tok", "", http.StatusOK},
		{"patch", http.MethodPatch, "/users/me", "tok", `{"username":"bob"}`, http.StatusOK},
		{"password change", http.MethodPut, "/users/me/password", "tok", `{"current_password":"aaaaaaaa","new_password":"bbbbbbbb"}`, http.StatusOK},
		{"delete", http.MethodDelete, "/users/me", "tok", "", http.StatusNoContent},
		{"login", http.MethodPost, "/auth/login", "", `{"username":"alice","password":"correct horse battery"}`, http.StatusOK},
		{"refresh", http.MethodPost, "/auth/refresh", "", `{"refresh_token":"r"}`, http.StatusOK},
		{"logout", http.MethodPost, "/auth/logout", "", `{"refresh_token":"r"}`, http.StatusNoContent},
	}

	for _, tc := range tests {
		code, errCode, _ := call(t, auth, users, tc.method, tc.path, tc.token, jsonType, tc.body)
		if code != tc.wantCode {
			t.Errorf("%s = %d %s, want %d", tc.name, code, errCode, tc.wantCode)
		}
		if code >= 400 {
			continue
		}
		if tc.wantCode == http.StatusNoContent {
			continue
		}
	}
}

func TestPatchRejectsServerControlledFields(t *testing.T) {
	auth := &stubAuth{userID: uuid.New()}
	users := &stubUsers{}

	for _, body := range []string{`{"role":"admin"}`, `{"status":"suspended"}`, `{"id":"00000000-0000-0000-0000-000000000000"}`, `{"password":"aaaaaaaa"}`} {
		code, errCode, _ := call(t, auth, users, http.MethodPatch, "/users/me", "tok", jsonType, body)
		if code != http.StatusBadRequest || errCode != "field_not_allowed" {
			t.Errorf("patch %s = %d %s, want 400 field_not_allowed", body, code, errCode)
		}
	}
}

func TestErrorMapping(t *testing.T) {
	auth, users := &stubAuth{}, &stubUsers{}

	tests := []struct {
		err      error
		wantCode int
		wantText string
	}{
		{&ValidationError{Field: "email", Reason: "must look like local@domain"}, http.StatusUnprocessableEntity, "validation_failed"},
		{service.ErrCursorInvalid, http.StatusUnprocessableEntity, "validation_failed"},
		{service.ErrDuplicateUsername, http.StatusConflict, "duplicate_username"},
		{service.ErrDuplicateEmail, http.StatusConflict, "duplicate_email"},
		{service.ErrInvalidCredentials, http.StatusUnauthorized, "invalid_credentials"},
		{service.ErrMissingAuthorization, http.StatusUnauthorized, "missing_authorization"},
		{service.ErrTokenExpired, http.StatusUnauthorized, "token_expired"},
		{service.ErrTokenInvalid, http.StatusUnauthorized, "token_invalid"},
		{service.ErrRefreshTokenInvalid, http.StatusUnauthorized, "refresh_token_invalid"},
		{service.ErrUserNotFound, http.StatusUnauthorized, "user_not_found"},
		{service.ErrUserSuspended, http.StatusForbidden, "user_suspended"},
		{errors.New("driver: connection refused"), http.StatusInternalServerError, "internal_error"},
	}

	for _, tc := range tests {
		users.createErr = tc.err
		code, errCode, message := call(t, auth, users, http.MethodPost, "/users", "", jsonType, `{"username":"alice","password":"correct horse battery","email":"a@b.com"}`)
		if code != tc.wantCode || errCode != tc.wantText {
			t.Errorf("%v = %d %s, want %d %s", tc.err, code, errCode, tc.wantCode, tc.wantText)
		}
		if message == "" {
			t.Errorf("%v: empty message", tc.err)
		}
	}

	// A wrapped error still maps.
	users.createErr = errors.Join(service.ErrDuplicateEmail, errors.New("pq: duplicate key"))
	if _, errCode, _ := call(t, auth, users, http.MethodPost, "/users", "", jsonType, `{"username":"alice","password":"correct horse battery","email":"a@b.com"}`); errCode != "duplicate_email" {
		t.Errorf("wrapped error = %s, want duplicate_email", errCode)
	}
	users.createErr = nil
}

func TestUnknownInternalErrorLeaksNothing(t *testing.T) {
	auth, users := &stubAuth{}, &stubUsers{createErr: errors.New("pq: syntax error at or near \"SELECT\"")}

	_, _, message := call(t, auth, users, http.MethodPost, "/users", "", jsonType, `{"username":"alice","password":"correct horse battery","email":"a@b.com"}`)
	if strings.Contains(message, "pq:") || strings.Contains(message, "SELECT") {
		t.Errorf("internal error leaked the detail: %q", message)
	}
}

func TestUnknownRouteAndMethod(t *testing.T) {
	auth, users := &stubAuth{}, &stubUsers{}

	if code, errCode, _ := call(t, auth, users, http.MethodGet, "/nope", "", "", ""); code != http.StatusNotFound || errCode != "route_not_found" {
		t.Errorf("unknown path = %d %s, want 404 route_not_found", code, errCode)
	}
	if code, errCode, _ := call(t, auth, users, http.MethodGet, "/auth/login", "", "", ""); code != http.StatusMethodNotAllowed || errCode != "method_not_allowed" {
		t.Errorf("wrong method = %d %s, want 405 method_not_allowed", code, errCode)
	}
	if code, errCode, _ := call(t, auth, users, http.MethodPost, "/users/me", "", jsonType, "{}"); code != http.StatusMethodNotAllowed || errCode != "method_not_allowed" {
		t.Errorf("POST /users/me = %d %s, want 405 method_not_allowed", code, errCode)
	}
}

// TestMethodNotAllowedKeepsAllow pins that wrapping the stdlib 405 keeps the
// Allow header it advertises.
func TestMethodNotAllowedKeepsAllow(t *testing.T) {
	rec := httptest.NewRecorder()
	newAPI(&stubAuth{}, &stubUsers{}).router().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/auth/login", nil))

	if got := rec.Header().Get("Allow"); got != "POST" {
		t.Errorf("Allow = %q, want POST", got)
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
}

func TestSuccessResponsesHaveNoEnvelope(t *testing.T) {
	auth := &stubAuth{userID: uuid.New()}
	users := &stubUsers{me: model.UserResponse{Username: "alice", Role: model.RoleUser, Status: model.StatusActive}}

	rec := httptest.NewRecorder()
	newAPI(auth, users).router().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/users/me", nil))

	if strings.Contains(rec.Body.String(), `"error"`) {
		t.Errorf("success body carries an envelope: %s", rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", got)
	}
	if !strings.Contains(rec.Body.String(), `"username":"alice"`) {
		t.Errorf("body = %s, want the user view", rec.Body.String())
	}
}
