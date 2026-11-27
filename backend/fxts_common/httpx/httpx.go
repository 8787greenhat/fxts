// Package httpx is the HTTP plumbing a service needs to serve requests: a server
// with timeouts and an honest shutdown, a request body that cannot be used to
// exhaust memory, and the one JSON shape a failure takes.
//
// What stays out of here is the API's vocabulary. Which status a particular failure
// answers with, and what its code string is called, belongs to the service that
// published the API — fxts_gateway's codes are its contract with its callers — so
// this package hands back a sentinel error and lets the handler decide.
package httpx

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"
)

// The failures a request body can produce. They are sentinel errors rather than
// statuses because a service decides what a body that is too big costs a caller:
// fxts_gateway answers 422 for a body it cannot read and 413 for one it refused to
// read, and neither is a rule this package gets to make.
var (
	// ErrContentType says the request did not send JSON where JSON was expected.
	ErrContentType = errors.New("httpx: request body is not application/json")

	// ErrBodyTooLarge says the body exceeded the cap before it was read.
	ErrBodyTooLarge = errors.New("httpx: request body is too large")

	// ErrBodyInvalid says the body was readable but is not valid JSON, or is
	// valid JSON that does not fit the shape the endpoint expects.
	ErrBodyInvalid = errors.New("httpx: request body is not valid JSON")

	// ErrBodyEmpty says there was nothing to read.
	ErrBodyEmpty = errors.New("httpx: request body is empty")

	// ErrUnknownField says the body named something the target does not declare. It
	// is separate from ErrBodyInvalid because a service answers the two differently:
	// fxts_gateway says "field_not_allowed" for a field it does not accept, which is
	// a caller's mistake about the API, and "malformed_json" for a body it could not
	// read at all.
	ErrUnknownField = errors.New("httpx: request body names a field this endpoint does not accept")

	// ErrTarget says the value being decoded into declares no json fields. That is a
	// bug in the service, not a request a caller can be blamed for, so it is its own
	// error rather than ErrBodyInvalid: a handler answers 500 for it.
	ErrTarget = errors.New("httpx: the decode target declares no json fields")
)

// UnknownFieldError is ErrUnknownField with the name the caller sent, so a handler can
// put that name in its own message without re-reading the body.
type UnknownFieldError struct {
	Field string
}

func (e *UnknownFieldError) Error() string {
	return fmt.Sprintf("%s: %q", ErrUnknownField, e.Field)
}

// Unwrap makes errors.Is answer for the sentinel, which is how a handler that does not
// care about the name still maps the refusal.
func (e *UnknownFieldError) Unwrap() error { return ErrUnknownField }

// MaxBodyBytes is the default cap on a request body. A control API's payloads are a
// few hundred bytes; an uncapped body is a free memory attack, and a cap that is
// generous enough to never bite is not a cap.
const MaxBodyBytes = 1 << 20

// Server is an HTTP server with its own listener, timeouts, and graceful shutdown.
// The address is guarded because Run records the address it actually bound while a
// caller — usually a test waiting for the port to be up — is reading it.
type Server struct {
	mu   sync.Mutex
	addr string
	http *http.Server
}

// NewServer builds the server on addr with handler. The timeouts are set here rather
// than left to the default server: a handler that blocks forever, or a client that
// opens a connection and never sends a request, is the failure a ReadHeaderTimeout
// exists for.
func NewServer(host, port string, handler http.Handler) *Server {
	return &Server{
		addr: net.JoinHostPort(host, port),
		http: &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 5 * time.Second,
			// No ReadTimeout or WriteTimeout: a stream response is open for as long
			// as the caller stays connected, and a blanket write deadline would cut
			// it off. Handlers bound their own work with a context instead.
			IdleTimeout:    60 * time.Second,
			MaxHeaderBytes: 1 << 20,
		},
	}
}

// Addr is the address the server listens on: what the caller asked for until Run has
// bound it, and the real address afterwards. A caller that asked for port 0 to get a
// throwaway port has no way to learn what it got otherwise, and its tests need to.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.addr
}

// setAddr records what the listener actually bound, which is how a caller that asked
// for port 0 learns the port it got.
func (s *Server) setAddr(addr string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addr = addr
}

// Run listens until ctx is cancelled, then lets in-flight requests finish within
// budget. Whatever is still open when the budget runs out is closed, because Run
// returns either way and a port nobody expects to be listening must not be one.
// The listener is created here rather than in NewServer so a port collision is
// reported by the code that can exit, rather than by a goroutine nobody watches.
func (s *Server) Run(ctx context.Context, budget time.Duration) error {
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	s.setAddr(ln.Addr().String())

	done := make(chan struct{})
	go func() {
		defer close(done)
		<-ctx.Done()
		// The shutdown context is our own, not the caller's: the caller's is
		// already cancelled, and requests that must still finish cannot be built
		// on a cancelled context.
		shutCtx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		if err := s.http.Shutdown(shutCtx); err != nil {
			// The budget ran out. Whatever is still open is closed rather than left
			// serving: Run has returned, so a caller that carries on — draining its
			// consumers, flushing its logs — is no longer behind a listening port,
			// and a port nobody thinks is listening anymore must not be one.
			_ = s.http.Close()
		}
	}()

	if err := s.http.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	<-done
	return nil
}

// DecodeJSON reads the request body into dst, which must be a struct whose json tags
// are the allow-list: an unknown field is refused rather than silently dropped,
// because a field a caller sent and the service ignored is a request that did
// something other than what the caller asked. The names are matched exactly, so
// `Symbol` is not `symbol`.
//
// The content type is checked, the body is capped, and an empty body is its own
// error. Every failure is one of this package's sentinels, so the handler decides the
// status. A refused body leaves dst untouched: the allow-list is checked before
// anything is decoded, so a handler cannot apply half of a request it rejected.
func DecodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	return DecodeJSONLimit(w, r, MaxBodyBytes, dst)
}

// DecodeJSONLimit is DecodeJSON with a cap of the handler's own.
func DecodeJSONLimit(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any) error {
	// There is no guessing about the content type: a missing header is as much a
	// refusal as a wrong one, because a caller that sent form data has to be told
	// rather than parsed anyway.
	ct := r.Header.Get("Content-Type")
	media, _, err := mime.ParseMediaType(ct)
	if err != nil || media != "application/json" {
		return fmt.Errorf("%w: got %q", ErrContentType, ct)
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return ErrBodyTooLarge
		}
		return ErrBodyInvalid
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return ErrBodyEmpty
	}
	// A body has to be a JSON object. `null`, an array, and a scalar are all valid
	// JSON that decoding into a struct either accepts without touching it or fails
	// on confusingly, and a handler must not apply a request nobody sent. Unmarshal
	// also refuses a second value after the first, so two requests sent as one body
	// are refused here too.
	if trimmed := bytes.TrimLeft(body, " \t\r\n"); trimmed[0] != '{' {
		return ErrBodyInvalid
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return fmt.Errorf("%w: %v", ErrBodyInvalid, err)
	}
	// An object with no fields says nothing either: it decodes into a struct of zero
	// values, which a handler cannot tell apart from a request that named every field
	// as its default.
	if len(fields) == 0 {
		return ErrBodyEmpty
	}

	allowed, err := jsonFields(dst)
	if err != nil {
		return err
	}
	if field := unknownField(allowed, fields); field != "" {
		return &UnknownFieldError{Field: field}
	}

	dec := json.NewDecoder(bytes.NewReader(body))
	// The allow-list above covers the fields this struct declares, including the ones
	// it inherits. This catches a field inside a nested object, which is the same
	// mistake one level down.
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("%w: %v", ErrBodyInvalid, err)
	}
	return nil
}

// jsonFields is the set of names dst declares, read from its json tags, and the type
// each one carries so a nested object can be checked against its own struct. A field
// with no tag is named by its Go name, which is what encoding/json fills. A target
// that declares no fields is ErrTarget: a handler that passes a map, or a struct with
// no tags, has nothing to allow, and refusing every field of every request would look
// like the caller's mistake rather than the service's.
func jsonFields(dst any) (map[string]reflect.Type, error) {
	t := reflect.TypeOf(dst)
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	fields, ok := structFields(t)
	if !ok || len(fields) == 0 {
		return nil, fmt.Errorf("%w: %T", ErrTarget, dst)
	}
	return fields, nil
}

// structFields is jsonFields for a type already dereferenced, which is what a nested
// object needs: asking the type of a reflect.Type is asking about reflect, not about
// the request.
func structFields(t reflect.Type) (map[string]reflect.Type, bool) {
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil || t.Kind() != reflect.Struct {
		return nil, false
	}

	fields := map[string]reflect.Type{}
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.PkgPath != "" && !f.Anonymous {
			continue // unexported: encoding/json cannot fill it either
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if f.Anonymous && name == "" {
			// An embedded struct's fields belong to the outer name, which is what
			// encoding/json does.
			inner, ok := structFields(f.Type)
			if !ok {
				continue
			}
			for k, v := range inner {
				fields[k] = v
			}
			continue
		}
		if name == "" {
			name = f.Name
		}
		fields[name] = f.Type
	}
	return fields, true
}

// unknownField is the first name in fields that the allow-list does not declare, in
// the order the caller wrote them on the wire — which is what json.Unmarshal reports
// too, so the refusal names the field the caller is most likely to have mistyped
// first. Nested objects are checked against their own struct.
func unknownField(allowed map[string]reflect.Type, fields map[string]json.RawMessage) string {
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)

	for _, name := range names {
		t, ok := allowed[name]
		if !ok {
			return name
		}
		inner := bytes.TrimLeft(fields[name], " \t\r\n")
		if len(inner) == 0 || inner[0] != '{' {
			continue
		}
		for t.Kind() == reflect.Pointer {
			t = t.Elem()
		}
		if t.Kind() != reflect.Struct {
			continue
		}
		nested, ok := structFields(t)
		if !ok {
			continue
		}
		var sub map[string]json.RawMessage
		if err := json.Unmarshal(fields[name], &sub); err != nil {
			continue
		}
		if field := unknownField(nested, sub); field != "" {
			return field
		}
	}
	return ""
}

// WriteJSON writes body as a JSON response. A write failure is returned rather
// than swallowed: the status is already sent, so the caller's only sane response is
// to log that the answer never arrived.
func WriteJSON(w http.ResponseWriter, status int, body any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	return json.NewEncoder(w).Encode(body)
}

// ErrorEnvelope is the failure shape this family answers with: one object under
// `error`, with a stable `code` a caller can switch on without matching prose, and
// a human `message`.
type ErrorEnvelope struct {
	Error ErrorFields `json:"error"`
}

// ErrorFields is the body of an ErrorEnvelope.
type ErrorFields struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// WriteError answers with the error envelope. The code is the caller's: this
// package knows that a failure has a code, not what the code should be.
func WriteError(w http.ResponseWriter, status int, code, message string) error {
	return WriteJSON(w, status, ErrorEnvelope{Error: ErrorFields{Code: code, Message: message}})
}
