// Package handler is the HTTP surface. It decodes and validates requests,
// answers every failure with one JSON envelope, and delegates the decisions to
// internal/service.
package handler

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"reflect"
	"sort"
	"strings"

	"fxts_gateway/internal/logger"
	"fxts_gateway/internal/service"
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

// respondServiceErr maps a service error onto a status and a code. Anything
// unrecognized is an internal error: the detail goes to the logs, not to the
// client.
func respondServiceErr(w http.ResponseWriter, r *http.Request, err error) {
	var validation *service.ValidationError

	switch {
	case errors.As(err, &validation):
		respondError(w, http.StatusUnprocessableEntity, "validation_failed", validation.Error())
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
		respondError(w, http.StatusUnauthorized, "user_not_found", "the token points at an account that no longer exists")
	case errors.Is(err, service.ErrAccountSuspended):
		respondError(w, http.StatusForbidden, "account_suspended", "this account is suspended")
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

// JSONErrors replaces the plain-text 404 and 405 bodies that net/http's
// ServeMux writes with the same envelope as every other failure.
func JSONErrors(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &envelopeWriter{w: w}
		next.ServeHTTP(rec, r)
		if rec.intercepted && !rec.wroteBody {
			code := "route_not_found"
			message := "no route matches this request"
			if rec.status == http.StatusMethodNotAllowed {
				code = "method_not_allowed"
				message = "this path does not accept " + r.Method
			}
			_ = json.NewEncoder(rec.w).Encode(errorEnvelope{Error: errorFields{Code: code, Message: message}})
		}
	})
}

// envelopeWriter intercepts a stdlib 404 or 405 before its text body is
// written, keeping the status and the Allow header but swapping in JSON.
type envelopeWriter struct {
	w           http.ResponseWriter
	status      int
	intercepted bool
	wroteBody   bool
}

func (e *envelopeWriter) Header() http.Header { return e.w.Header() }

func (e *envelopeWriter) WriteHeader(status int) {
	if e.status != 0 {
		return
	}
	e.status = status
	if status == http.StatusNotFound || status == http.StatusMethodNotAllowed {
		e.intercepted = true
		e.w.Header().Set("Content-Type", "application/json")
		e.w.WriteHeader(status)
		return
	}
	e.w.WriteHeader(status)
}

func (e *envelopeWriter) Write(p []byte) (int, error) {
	if e.intercepted {
		return len(p), nil // swallow the stdlib plain-text body
	}
	e.wroteBody = true
	return e.w.Write(p)
}

// Unwrap keeps http.ResponseController working through this wrapper, the same
// way logger.statusRecorder does.
func (e *envelopeWriter) Unwrap() http.ResponseWriter { return e.w }
