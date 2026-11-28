// Package handler is the HTTP surface. It decodes and validates requests,
// answers every failure with one JSON envelope, and delegates the decisions to
// internal/service.
package handler

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"fxts_gateway/internal/service"
	"fxts_gateway/internal/stream"
	"io"
	"mime"
	"net/http"
	"reflect"
	"sort"
	"strings"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
)

// maxBodyBytes caps a request body. Auth payloads are a few hundred bytes, and
// an uncapped body is a free memory attack.
const maxBodyBytes = 1 << 20

// errorEnvelope is the only failure shape this service answers with. Code is
// stable, so a client can switch on it without matching prose.
type errorEnvelope struct {
	Error errorFields `json:"error"`
}

type errorFields struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func respondJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		logger.L.Error("handler: cannot write response", "error", err.Error())
	}
}

func respondError(w http.ResponseWriter, status int, code, message string) {
	respondJSON(w, status, errorEnvelope{Error: errorFields{Code: code, Message: message}})
}

// respondRetryableError answers one of the two stream ceilings. Both say that this
// process is full rather than that the caller is wrong, and neither is something a
// client can time on its own: it has no way to know when a slot frees. One second is
// not a measured number, it is "retry on the next thing you were going to do anyway".
func respondRetryableError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Retry-After", "1")
	respondError(w, status, code, message)
}

// respondServiceErr maps a failure onto a status and a code: a validation error this
// package raised, an error internal/service returned, or internal/stream's refusal
// to take another connection. Anything unrecognized is an internal error: the detail
// goes to the logs, not to the client. The one failure a request can hit without
// reaching the service is the rate limit, and that answers through
// respondTooManyRequests rather than here.
func respondServiceErr(w http.ResponseWriter, r *http.Request, err error) {
	var validation *ValidationError

	switch {
	case errors.As(err, &validation):
		respondError(w, http.StatusUnprocessableEntity, "validation_failed", validation.Error())
	// The page cursor is the service's own token, so only it can say whether one is
	// real. The endpoint asks before it asks for a page, and this is the answer it
	// gives back.
	case errors.Is(err, service.ErrCursorInvalid):
		respondError(w, http.StatusUnprocessableEntity, "validation_failed", err.Error())
	case errors.Is(err, service.ErrDuplicateUsername):
		respondError(w, http.StatusConflict, "duplicate_username", "username already taken")
	case errors.Is(err, service.ErrDuplicateEmail):
		respondError(w, http.StatusConflict, "duplicate_email", "email already taken")
	case errors.Is(err, service.ErrInvalidCredentials):
		respondError(w, http.StatusUnauthorized, "invalid_credentials", "username or password is incorrect")
	case errors.Is(err, service.ErrMissingAuthorization):
		respondError(w, http.StatusUnauthorized, "missing_authorization", "Authorization: Bearer <token> is required")
	case errors.Is(err, service.ErrTokenExpired):
		respondError(w, http.StatusUnauthorized, "token_expired", "token has expired")
	case errors.Is(err, service.ErrTokenInvalid):
		respondError(w, http.StatusUnauthorized, "token_invalid", "token is not valid")
	case errors.Is(err, service.ErrRefreshTokenInvalid):
		respondError(w, http.StatusUnauthorized, "refresh_token_invalid", "refresh token is not current")
	case errors.Is(err, service.ErrUserNotFound):
		respondError(w, http.StatusUnauthorized, "user_not_found", "the token points at a user that no longer exists")
	case errors.Is(err, service.ErrUserSuspended):
		respondError(w, http.StatusForbidden, "user_suspended", "this user is suspended")
	case errors.Is(err, service.ErrScopeMissing):
		respondError(w, http.StatusForbidden, "scope_missing", "this token does not carry the scope the endpoint needs")
	case errors.Is(err, service.ErrAccountNotFound):
		respondError(w, http.StatusNotFound, "account_not_found", "no account of yours matches that id")
	case errors.Is(err, service.ErrOrderNotFound):
		respondError(w, http.StatusNotFound, "order_not_found", "no order of yours matches that id")
	case errors.Is(err, service.ErrAliasTaken):
		respondError(w, http.StatusConflict, "alias_taken", "you already have an account with that alias")
	case errors.Is(err, service.ErrAccountsExist):
		respondError(w, http.StatusConflict, "accounts_exist", "delete this user's accounts first")
	case errors.Is(err, service.ErrAccountBound):
		respondError(w, http.StatusConflict, "account_bound", "that account id is already bound to a user")
	case errors.Is(err, service.ErrTradingDown):
		respondError(w, http.StatusServiceUnavailable, "trading_unavailable", "the trading database is not reachable")
	case errors.Is(err, service.ErrPublishFailed):
		respondError(w, http.StatusServiceUnavailable, "order_publish_failed", "the order command could not be published")
	// The stream refusals come from internal/stream rather than a service: they are
	// this process being full or leaving, which is a status a caller can retry
	// rather than a decision about what it is allowed to see. The two ceilings carry
	// a Retry-After; the shutdown one does not, because the right answer to it is a
	// different instance rather than a later attempt at this one.
	case errors.Is(err, stream.ErrShuttingDown):
		respondError(w, http.StatusServiceUnavailable, "gateway_shutting_down", "this gateway is shutting down")
	case errors.Is(err, stream.ErrLimit):
		respondRetryableError(w, http.StatusServiceUnavailable, "stream_limit",
			"this gateway has every stream slot in use; another instance may have one free")
	case errors.Is(err, stream.ErrUserLimit):
		respondRetryableError(w, http.StatusTooManyRequests, "too_many_streams",
			"this user already has every trade stream this gateway allows")
	default:
		logger.L.Error("handler: request failed", "path", r.URL.Path, "error", err.Error())
		respondError(w, http.StatusInternalServerError, "internal_error", "internal error")
	}
}

// decodeJSON reads the request body into dst, which must be a struct: its json
// tags are the only fields accepted, so nothing can smuggle in a role or an id.
// It answers the request itself and reports false when the body was rejected.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if !wantsJSON(r) {
		respondError(w, http.StatusBadRequest, "invalid_content_type", "Content-Type must be application/json")
		return false
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		respondError(w, http.StatusBadRequest, "malformed_json", fmt.Sprintf("request body must be under %d bytes", maxBodyBytes))
		return false
	}
	if len(bytes.TrimSpace(body)) == 0 {
		respondError(w, http.StatusBadRequest, "empty_body", "request body is required")
		return false
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		respondError(w, http.StatusBadRequest, "malformed_json", "request body must be a JSON object")
		return false
	}
	if len(fields) == 0 {
		respondError(w, http.StatusBadRequest, "empty_body", "request body must name at least one field")
		return false
	}

	allowed := jsonFields(dst)
	var rejected []string
	for key := range fields {
		if !allowed[key] {
			rejected = append(rejected, key)
		}
	}
	if len(rejected) > 0 {
		sort.Strings(rejected)
		respondError(w, http.StatusBadRequest, "field_not_allowed", fmt.Sprintf("field %q is not accepted here", rejected[0]))
		return false
	}

	if err := json.Unmarshal(body, dst); err != nil {
		logger.L.Debug("handler: body did not decode", "path", r.URL.Path, "error", err.Error())
		respondError(w, http.StatusBadRequest, "malformed_json", "request body has the wrong shape")
		return false
	}
	return true
}

// wantsJSON requires an application/json Content-Type. There is no guessing: a
// wrong type is a clear 400 rather than a confusing parse failure.
func wantsJSON(r *http.Request) bool {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return false
	}
	return mediaType == "application/json"
}

// jsonFields lists the JSON keys a struct accepts, read from its json tags.
func jsonFields(dst any) map[string]bool {
	t := reflect.TypeOf(dst)
	if t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	fields := map[string]bool{}
	if t == nil || t.Kind() != reflect.Struct {
		return fields
	}
	for i := 0; i < t.NumField(); i++ {
		tag := t.Field(i).Tag.Get("json")
		if tag == "" || tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		fields[string(name)] = true
	}
	return fields
}

// stdlibFailureBody is the exact text net/http writes for a path it cannot match,
// and for a path that does not take the method. Only the routing tree knows the
// Allow list, so those two answers have to come from the mux — and this Go
// version's ServeMux cannot have its handlers replaced. Recognising the bodies is
// how the envelope still covers them: a wrapper that rewrote every 404 would also
// rewrite a 404 a handler wrote itself, and that body is the one a caller needs.
// GET /orders?account_id=… for an account you do not own is exactly that.
var stdlibFailureBody = map[int]string{
	http.StatusNotFound:         "404 page not found\n",
	http.StatusMethodNotAllowed: "Method Not Allowed\n",
}

// JSONErrors replaces the plain-text body net/http writes for an unmatched path
// and for a method the path does not take. The mux's Allow header survives: only
// the body changes. Anything else, including a handler's own 404, is written out
// exactly as the handler wrote it.
func JSONErrors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &envelopeWriter{w: w, method: r.Method}
		defer rec.release() // a held response that never wrote a body still gets one
		next.ServeHTTP(rec, r)
	})
}

// envelopeWriter holds a routing-tree 404 or 405 until its body arrives, so the
// stdlib's text can be recognised and replaced. Every other status passes
// straight through, which is why a handler's own failure body is never touched.
type envelopeWriter struct {
	w       http.ResponseWriter
	method  string
	status  int
	held    bool
	pending bytes.Buffer
}

func (e *envelopeWriter) Header() http.Header { return e.w.Header() }

func (e *envelopeWriter) WriteHeader(status int) {
	if e.status != 0 {
		return // a second WriteHeader is the stdlib complaining, not a new response
	}
	e.status = status
	_, isStdlib := stdlibFailureBody[status]
	if !isStdlib {
		e.w.WriteHeader(status)
		return
	}
	e.held = true
}

func (e *envelopeWriter) Write(p []byte) (int, error) {
	if !e.held {
		return e.w.Write(p)
	}

	n, err := e.pending.Write(p)
	if err != nil {
		e.release()
		return n, err
	}
	if e.pending.String() == stdlibFailureBody[e.status] {
		e.replaceWithEnvelope()
	}
	return n, nil
}

// replaceWithEnvelope answers the held response with the standard failure body,
// keeping the status the mux chose.
func (e *envelopeWriter) replaceWithEnvelope() {
	code := "route_not_found"
	message := "no route matches this request"
	if e.status == http.StatusMethodNotAllowed {
		code = "method_not_allowed"
		message = "this path does not accept " + e.method
	}

	e.held = false
	e.pending.Reset()
	e.w.Header().Set("Content-Type", "application/json")
	e.w.WriteHeader(e.status)
	if err := json.NewEncoder(e.w).Encode(errorEnvelope{
		Error: errorFields{Code: code, Message: message},
	}); err != nil {
		logger.L.Error("handler: cannot write response", "error", err.Error())
	}
}

// release writes whatever a held response had, unchanged. It runs after the
// handler returned, which is how a held response that never wrote a body still
// gets its status.
func (e *envelopeWriter) release() {
	if !e.held {
		return
	}
	e.held = false
	e.w.WriteHeader(e.status)
	if e.pending.Len() > 0 {
		if _, err := e.w.Write(e.pending.Bytes()); err != nil {
			logger.L.Error("handler: cannot write response", "error", err.Error())
		}
	}
}

// Unwrap keeps http.ResponseController working through this wrapper, the same
// way logger.statusRecorder does.
func (e *envelopeWriter) Unwrap() http.ResponseWriter { return e.w }
