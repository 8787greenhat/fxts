package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A server is built before it is bound, so the address is what the caller asked for
// until Run has listened on it. Port 0 is how a test gets a throwaway port, and the
// test cannot use it without learning what it got.
func TestNewServerReportsWhatItBound(t *testing.T) {
	s := NewServer("127.0.0.1", "0", http.NotFoundHandler())
	require.Equal(t, "127.0.0.1:0", s.Addr(), "what the caller asked for, before it is bound")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, time.Second) }()

	bound := waitBound(t, s)
	require.NotEqual(t, "127.0.0.1:0", bound, "a wildcard port is resolved once it is listening")
	host, port, err := net.SplitHostPort(bound)
	require.NoError(t, err)
	require.NotEqual(t, "0", port, "so the caller knows which port to reach")
	require.NotEmpty(t, host)

	cancel()
	require.NoError(t, <-done)
	require.NoError(t, tryListen(t, bound),
		"the port is released when Run returns, so a restart can take it")
}

// The timeouts exist because the default server has none: a connection opened and
// never used, and a header that never finishes arriving, are both free until
// ReadHeaderTimeout says otherwise. A write deadline is deliberately absent — a
// stream response stays open for as long as the caller stays connected, and a
// blanket deadline would cut it off.
func TestNewServerHasTimeoutsAndNoWriteDeadline(t *testing.T) {
	s := NewServer("127.0.0.1", "0", http.NotFoundHandler())

	require.Equal(t, 5*time.Second, s.http.ReadHeaderTimeout, "a slow client cannot hold a connection open by trickling a header")
	require.Equal(t, 60*time.Second, s.http.IdleTimeout, "a keep-alive connection that stops being used is closed")
	require.Equal(t, 1<<20, s.http.MaxHeaderBytes)
	require.Zero(t, s.http.ReadTimeout,
		"the body is not timed out: a slow body is not a broken one, and the cap on size is what bounds it")
	require.Zero(t, s.http.WriteTimeout,
		"a stream response would be cut off by a write deadline, and handlers bound their own work with a context instead")
}

// Run reports what failed to bind. A service that cannot publish its metrics port has
// to say so on its way out rather than serve nothing quietly.
func TestRunReportsAPortCollision(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	first := NewServer("127.0.0.1", "0", http.NotFoundHandler())
	done := make(chan error, 1)
	go func() { done <- first.Run(ctx, time.Second) }()
	addr := waitBound(t, first)

	taken := NewServer("127.0.0.1", portOf(t, addr), http.NotFoundHandler())
	require.Error(t, taken.Run(ctx, time.Second), "a second server on the same port fails at once, with the error the OS gave")

	cancel()
	require.NoError(t, <-done)
}

// Cancelling stops the server, and an in-flight request still finishes: this is the
// shutdown a SIGTERM triggers while callers are mid-request.
func TestRunLetsAnOpenRequestFinish(t *testing.T) {
	release := make(chan struct{})
	s := NewServer("127.0.0.1", "0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			<-release
		}
		_, _ = w.Write([]byte("served"))
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, 5*time.Second) }()
	base := "http://" + waitBound(t, s)

	require.Equal(t, "served", get(t, base+"/x"))

	inFlight := make(chan string, 1)
	go func() { inFlight <- get(t, base+"/slow") }()
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		t.Fatalf("Run returned while a request was still open: %v", err)
	case <-time.After(150 * time.Millisecond):
		// The budget has not been spent and the request is still being served.
	}
	close(release)
	require.Equal(t, "served", <-inFlight)
	require.NoError(t, <-done)
}

// A request that will not finish gets cut off when the budget runs out rather than
// holding the process past its grace period: the caller's shutdown budget is what the
// supervisor is counting down, and Run returning means nothing is left listening.
func TestRunEndsWithTheBudget(t *testing.T) {
	abandoned := make(chan struct{})
	s := NewServer("127.0.0.1", "0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
		close(abandoned)
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, 60*time.Millisecond) }()
	base := "http://" + waitBound(t, s)

	stuck := make(chan struct{})
	go func() {
		resp, err := http.Get(base + "/never")
		if err == nil {
			_, _ = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}
		close(stuck)
	}()
	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("Run outlived its shutdown budget, which is the failure that outlives SIGTERM")
	}

	select {
	case <-abandoned:
	case <-time.After(time.Second):
		t.Fatal("the request the budget gave up on was never told to stop")
	}
	<-stuck
	require.Error(t, getErr(t, base+"/after"),
		"nothing answers on that port anymore, behind a Run that returned")
	require.NoError(t, tryListen(t, s.Addr()), "and the port itself is released")
}

func TestRunServesWhatItWasGiven(t *testing.T) {
	s := NewServer("127.0.0.1", "0", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/x", r.URL.Path)
		_, _ = w.Write([]byte(r.Header.Get("X-Test")))
	}))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx, time.Second) }()

	base := "http://" + waitBound(t, s)
	req, err := http.NewRequest(http.MethodGet, base+"/x", nil)
	require.NoError(t, err)
	req.Header.Set("X-Test", "passed through")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "passed through", string(body))

	cancel()
	require.NoError(t, <-done)
}

type payload struct {
	Symbol string `json:"symbol"`
	Qty    int    `json:"qty"`
}

func jsonRequest(body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	return req
}

// The struct's json tags are the allow-list: a field a caller sent and the service
// ignored is a request that did something other than what the caller asked, so an
// unknown field is refused rather than silently dropped.
func TestDecodeReadsTheFieldsAStructDeclares(t *testing.T) {
	rec := httptest.NewRecorder()
	var got payload
	require.NoError(t, DecodeJSON(rec, jsonRequest(`{"symbol":"EURUSD","qty":3}`), &got))
	require.Equal(t, payload{Symbol: "EURUSD", Qty: 3}, got)
}

// A wrong content type is a clear refusal rather than a parse failure, and there is no
// guessing when the header is missing: a caller that posted form data has to be told.
func TestDecodeRequiresAnExplicitJSONContentType(t *testing.T) {
	var got payload
	for _, ct := range []string{"text/plain", "application/xml", "multipart/form-data", "application/octet-stream", "json", "application/json+xml"} {
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"symbol":"EURUSD"}`))
		req.Header.Set("Content-Type", ct)
		err := DecodeJSON(httptest.NewRecorder(), req, &got)
		require.ErrorIs(t, err, ErrContentType, "Content-Type: %q", ct)
		require.ErrorContains(t, err, ct, "and the refusal quotes the header, because that is the typo")
		require.Empty(t, got.Symbol, "a refused body leaves the target untouched")
	}

	noHeader := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"symbol":"EURUSD"}`))
	require.ErrorIs(t, DecodeJSON(httptest.NewRecorder(), noHeader, &payload{}), ErrContentType,
		"a request that names no content type is not a JSON request")

	// What still counts as JSON: the type alone, with a charset, and in any case.
	for _, ct := range []string{"application/json", "application/JSON", "application/json; charset=utf-8", "application/json;charset=UTF-8"} {
		req := httptest.NewRequest(http.MethodPost, "/orders", strings.NewReader(`{"symbol":"GBPUSD"}`))
		req.Header.Set("Content-Type", ct)
		var got payload
		require.NoError(t, DecodeJSON(httptest.NewRecorder(), req, &got), "Content-Type: %q", ct)
		require.Equal(t, "GBPUSD", got.Symbol)
	}
}

// An uncapped body is a free memory attack, and a cap generous enough never to bite
// is not a cap. The refusal has to be distinguishable from a broken body: they cost a
// caller different statuses.
func TestDecodeCapsTheBody(t *testing.T) {
	pad := strings.Repeat("x", MaxBodyBytes)
	err := DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"symbol":"`+pad+`"}`), &payload{})
	require.ErrorIs(t, err, ErrBodyTooLarge)
	require.NotErrorIs(t, err, ErrBodyInvalid, "a refused size is not a broken body")

	// The ceiling counts the bytes read, so a body of exactly the ceiling is read and
	// a body one byte past it is not.
	inside := `{"symbol":"` + strings.Repeat("x", MaxBodyBytes-len(`{"symbol":""}`)) + `"}`
	var got payload
	require.NoError(t, DecodeJSON(httptest.NewRecorder(), jsonRequest(inside), &got),
		"a body of exactly the ceiling is read")
	require.Len(t, got.Symbol, MaxBodyBytes-len(`{"symbol":""}`))

	past := inside + "x"
	require.ErrorIs(t, DecodeJSON(httptest.NewRecorder(), jsonRequest(past), &payload{}), ErrBodyTooLarge)
}

// A handler reading a batch endpoint wants its own ceiling, not the default one.
func TestDecodeTakesTheHandlersOwnCeiling(t *testing.T) {
	var got payload
	require.NoError(t, DecodeJSONLimit(httptest.NewRecorder(), jsonRequest(`{"symbol":"EURUSD"}`), 64, &got))
	require.Equal(t, "EURUSD", got.Symbol)

	// A field padded past the handler's own cap is refused even though the default
	// ceiling would have allowed it.
	err := DecodeJSONLimit(httptest.NewRecorder(), jsonRequest(`{"symbol":"`+strings.Repeat("x", 128)+`"}`), 64, &payload{})
	require.ErrorIs(t, err, ErrBodyTooLarge)

	// And the ceiling still stops the read before the content type is argued about:
	// a request whose body is refused was refused on size.
	err = DecodeJSONLimit(httptest.NewRecorder(), jsonRequest(`{"symbol":"`+strings.Repeat("x", 128)+`"}`), 64, &payload{})
	require.NotErrorIs(t, err, ErrContentType)
}

// Nothing to read is its own error: decoding an absent body leaves the target at its
// zero value, which a handler cannot tell apart from a request that named every field
// as its default.
func TestDecodeRefusesABodyThatSaysNothing(t *testing.T) {
	for _, body := range []string{"", "   ", "\n\t ", "{}", "{ }", "\n{}\n"} {
		var got payload
		err := DecodeJSON(httptest.NewRecorder(), jsonRequest(body), &got)
		require.ErrorIs(t, err, ErrBodyEmpty, "%q", body)
		require.NotErrorIs(t, err, ErrBodyInvalid, "there was nothing wrong with the shape, there was nothing")
		require.Equal(t, payload{}, got)
	}
}

// `null`, an array, and a scalar are all valid JSON. Decoding one into a struct either
// accepts it without touching the struct or fails with a message about a type, and
// either way a handler is left applying a request nobody sent.
func TestDecodeRefusesJSONThatIsNotAnObject(t *testing.T) {
	for _, body := range []string{"null", "true", "42", `"EURUSD"`, "[]", `[{"symbol":"EURUSD"}]`, "  null"} {
		var got payload
		err := DecodeJSON(httptest.NewRecorder(), jsonRequest(body), &got)
		require.ErrorIs(t, err, ErrBodyInvalid, "%s", body)
		require.NotErrorIs(t, err, ErrBodyEmpty, "a body that exists is not an empty one")
		require.Equal(t, payload{}, got)
	}
}

func TestDecodeRefusesAMalformedBody(t *testing.T) {
	for _, body := range []string{
		`{`, `{"symbol":`, `{"symbol": }`, `not json`, `{"symbol":"EURUSD"`,
		`{"symbol":"a","qty":}`, `{"symbol": a}`,
	} {
		err := DecodeJSON(httptest.NewRecorder(), jsonRequest(body), &payload{})
		require.ErrorIs(t, err, ErrBodyInvalid, "%s", body)
		require.NotErrorIs(t, err, ErrBodyEmpty)
	}

	// Two objects in one body are two requests sent as one: the first is not applied
	// silently while the second is dropped.
	require.ErrorIs(t, DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"symbol":"a"}{"symbol":"b"}`), &payload{}), ErrBodyInvalid)
}

// A field the struct does not declare is refused by name, before anything is decoded:
// the caller has to be told which field they sent that means nothing here, and a
// handler must not be left holding half of a request it rejected.
func TestDecodeRefusesAFieldTheStructDoesNotDeclare(t *testing.T) {
	var got payload
	err := DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"symbol":"EURUSD","role":"admin"}`), &got)
	require.ErrorIs(t, err, ErrUnknownField)
	require.NotErrorIs(t, err, ErrBodyInvalid,
		"a field nobody declares is a mistake about the API, not a body that could not be read")

	var unknown *UnknownFieldError
	require.True(t, errors.As(err, &unknown), "the refusal carries the name, because that is what the caller got wrong")
	require.Equal(t, "role", unknown.Field)
	require.ErrorContains(t, err, `"role"`)
	require.Equal(t, payload{}, got, "nothing was applied from a refused body")

	// A name is a name: `Symbol` is not `symbol`, so a caller whose casing is wrong is
	// told which field they sent rather than having it applied by a loose match.
	err = DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"SYMBOL":"EURUSD"}`), &payload{})
	require.ErrorIs(t, err, ErrUnknownField)
	require.True(t, errors.As(err, &unknown))
	require.Equal(t, "SYMBOL", unknown.Field)

	// The same refusal applies to a field smuggled into a nested object, which is the
	// same mistake one level down.
	var nested struct {
		Inner payload `json:"inner"`
	}
	err = DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"inner":{"symbol":"EURUSD","qty":1,"extra":true}}`), &nested)
	require.ErrorIs(t, err, ErrUnknownField)
	require.True(t, errors.As(err, &unknown))
	require.Equal(t, "extra", unknown.Field)
	require.Equal(t, nested, struct {
		Inner payload `json:"inner"`
	}{}, "and no part of the request was applied")

	// A field the struct declares but tagged out is not accepted either.
	var tagged struct {
		Symbol string `json:"symbol"`
		Secret string `json:"-"`
	}
	err = DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"symbol":"EURUSD","Secret":"x"}`), &tagged)
	require.ErrorIs(t, err, ErrUnknownField)
	require.True(t, errors.As(err, &unknown))
	require.Equal(t, "Secret", unknown.Field)

	// An unexported field cannot be filled by encoding/json either, so it is not a
	// name a caller may send.
	var unexported struct {
		Symbol string `json:"symbol"`
		hidden string
	}
	err = DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"symbol":"EURUSD","hidden":"x"}`), &unexported)
	require.ErrorIs(t, err, ErrUnknownField)

	// An embedded struct's fields belong to the outer name, which is what a caller sees
	// and what encoding/json fills — including when the embedded type is itself
	// unexported, which encoding/json still flattens.
	type base struct {
		AccountID string `json:"account_id"`
	}
	order := struct {
		base
		Symbol string `json:"symbol"`
	}{}
	require.NoError(t, DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"account_id":"a","symbol":"EURUSD"}`), &order))
	require.Equal(t, "a", order.AccountID)
	require.Equal(t, "EURUSD", order.Symbol)

	err = DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"account_id":"a","symbol":"EURUSD","nope":1}`), &order)
	require.ErrorIs(t, err, ErrUnknownField)
	require.True(t, errors.As(err, &unknown))
	require.Equal(t, "nope", unknown.Field)

	// A field with no tag is named by its Go name, which is what encoding/json fills.
	var untagged struct {
		Symbol string
	}
	require.NoError(t, DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"Symbol":"EURUSD"}`), &untagged))
	require.Equal(t, "EURUSD", untagged.Symbol)
	require.ErrorIs(t, DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"symbol":"EURUSD"}`), &untagged), ErrUnknownField)
}

// A value of the wrong type for a declared field is a wrong shape, and it is the
// service's own struct that says so. dst may hold whatever decoded before the failure,
// which is why the contract is that a handler applies it only when the error is nil.
func TestDecodeRefusesAValueOfTheWrongType(t *testing.T) {
	var got payload
	err := DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"symbol":"EURUSD","qty":"three"}`), &got)
	require.ErrorIs(t, err, ErrBodyInvalid)
	require.NotErrorIs(t, err, ErrUnknownField, "the field is declared; the value is what is wrong")
	require.ErrorContains(t, err, "qty")
}

// A target that declares no json fields has nothing to allow, so refusing every field
// of every request would blame the caller for the service's own wiring. It is its own
// error for that reason: a handler answers 500 for it.
func TestDecodeRefusesATargetWithNoJSONFields(t *testing.T) {
	for _, dst := range []any{nil, &map[string]any{}, &[]string{}, &struct{}{}, new(int)} {
		err := DecodeJSON(httptest.NewRecorder(), jsonRequest(`{"symbol":"EURUSD"}`), dst)
		require.ErrorIs(t, err, ErrTarget, "%T", dst)
		require.NotErrorIs(t, err, ErrBodyInvalid, "the body is fine; the target is not")
		require.NotErrorIs(t, err, ErrUnknownField, "and the caller sent nothing wrong")
	}
}

// A successful decode reads the body to the end: a handler that returns with bytes
// unread leaves the connection in a state the next request on it inherits.
func TestDecodeReadsTheBodyToTheEnd(t *testing.T) {
	req := jsonRequest(`{"symbol":"EURUSD"}`)
	require.NoError(t, DecodeJSON(httptest.NewRecorder(), req, &payload{}))
	body, err := io.ReadAll(req.Body)
	require.NoError(t, err)
	require.Empty(t, body, "nothing is left unread")

	// A body refused for its shape was read all the same, so a refused request does not
	// leave a connection half-read either.
	req = jsonRequest(`nope`)
	require.ErrorIs(t, DecodeJSON(httptest.NewRecorder(), req, &payload{}), ErrBodyInvalid)
	body, err = io.ReadAll(req.Body)
	require.NoError(t, err)
	require.Empty(t, body)
}

func TestWriteJSONSendsTheStatusAndTheEncoding(t *testing.T) {
	rec := httptest.NewRecorder()
	require.NoError(t, WriteJSON(rec, http.StatusCreated, payload{Symbol: "EURUSD", Qty: 3}))

	require.Equal(t, http.StatusCreated, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	require.JSONEq(t, `{"symbol":"EURUSD","qty":3}`, rec.Body.String())
}

// HTML is escaped the way the standard library escapes it, which is what this family's
// callers already receive today: escaping changes no bytes a JSON parser reads back,
// and changing it would change the bytes on a published API.
func TestWriteJSONEscapesLikeTheStdlib(t *testing.T) {
	rec := httptest.NewRecorder()
	require.NoError(t, WriteJSON(rec, http.StatusOK, map[string]string{"note": "a<b & c>d"}))

	require.Contains(t, rec.Body.String(), "a\\u003cb \\u0026 c\\u003ed")
	require.NotContains(t, rec.Body.String(), `a<b`)

	// A caller's parser reads the same text back, which is the only thing escaping is
	// allowed to change.
	var back map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &back))
	require.Equal(t, "a<b & c>d", back["note"])
}

// A value that cannot be encoded is a bug in what the handler built, not something a
// caller can provoke. The status is already sent, so the only honest thing left is to
// report the failure to whoever can log it, with nothing half-written.
func TestWriteJSONReportsAnEncodableFailure(t *testing.T) {
	rec := httptest.NewRecorder()
	err := WriteJSON(rec, http.StatusOK, make(chan int))

	require.Error(t, err)
	require.Empty(t, rec.Body.String(), "nothing was half-written")
}

func TestWriteErrorSendsTheEnvelope(t *testing.T) {
	rec := httptest.NewRecorder()
	require.NoError(t, WriteError(rec, http.StatusUnprocessableEntity, "quote_stale", "the quote is older than the market allows"))

	require.Equal(t, http.StatusUnprocessableEntity, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	require.JSONEq(t, `{"error":{"code":"quote_stale","message":"the quote is older than the market allows"}}`,
		rec.Body.String(),
		"one object under `error`, so a caller switches on the code without matching prose")

	// A message that quotes a caller's own text arrives escaped, which a parser reads
	// back unchanged: the text a handler wrote is the text a caller reads.
	rec = httptest.NewRecorder()
	require.NoError(t, WriteError(rec, http.StatusBadRequest, "field_not_allowed", `field "a<b" is not accepted here`))
	var back ErrorEnvelope
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &back))
	require.Equal(t, `field "a<b" is not accepted here`, back.Error.Message)
	require.Equal(t, "field_not_allowed", back.Error.Code)
}

// An envelope with a code that is empty is a caller's bug, and it still arrives as an
// envelope: this package knows a failure has a code, not what it should be.
func TestWriteErrorKeepsTheEnvelopeWhateverTheCodeIs(t *testing.T) {
	rec := httptest.NewRecorder()
	require.NoError(t, WriteError(rec, http.StatusInternalServerError, "", ""))
	require.JSONEq(t, `{"error":{"code":"","message":""}}`, rec.Body.String())
	require.Equal(t, http.StatusInternalServerError, rec.Code)
}

// The envelope marshals the same way the shared type declares it, which is what a
// caller's parser is written against.
func TestErrorEnvelopeShape(t *testing.T) {
	raw, err := json.Marshal(ErrorEnvelope{Error: ErrorFields{Code: "no_quote", Message: "no quote for GBPUSD"}})
	require.NoError(t, err)
	require.Equal(t, `{"error":{"code":"no_quote","message":"no quote for GBPUSD"}}`, string(raw))

	var back ErrorEnvelope
	require.NoError(t, json.Unmarshal(raw, &back))
	require.Equal(t, "no_quote", back.Error.Code)
}

func waitBound(t *testing.T, s *Server) string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if addr := s.Addr(); !strings.HasSuffix(addr, ":0") {
			return addr
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the server never reported a bound address")
	return "" // unreachable: t.Fatal ends the test
}

func portOf(t *testing.T, addr string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	return port
}

func get(t *testing.T, url string) string {
	t.Helper()
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return string(body)
}

// getErr reports how a request failed, which is how a test says a port that has been
// closed answers nobody. A request that succeeded is itself the failure to report.
func getErr(t *testing.T, url string) error {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	return errors.New("the port answered " + resp.Status)
}

func tryListen(t *testing.T, addr string) error {
	t.Helper()
	ln, err := net.Listen("tcp", addr)
	if err == nil {
		_ = ln.Close()
	}
	return err
}
