package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
)

// quoteEntry is one symbol of a batch, spelled as fxts_trading writes it: the prices
// as text, because a number would be this test's rounding of a producer's price.
func quoteEntry(symbol, ask, bid string) string {
	return `{"symbol":` + strconv.Quote(symbol) + `,"ask":` + strconv.Quote(ask) + `,"bid":` + strconv.Quote(bid) + `}`
}

// quoteBatchJSON is one fx.quotes message: nanoseconds, and every entry carrying the
// batch's own timestamp.
func quoteBatchJSON(at time.Time, entries ...string) string {
	return `{"timestamp":` + strconv.FormatInt(at.UnixNano(), 10) + `,"quotes":[` + joinFields(entries) + `]}`
}

// readQuotes decodes GET /quotes' body, and fails the test on anything that is not
// that body: a list this service answers with is `items`, and `null` where a page
// expects an array is the difference between "no prices" and a client that crashes.
func readQuotes(t *testing.T, rec *httptest.ResponseRecorder) model.QuoteList {
	t.Helper()

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /quotes = %d, want 200 (%s)", rec.Code, rec.Body.String())
	}
	var got model.QuoteList
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("body is not a quote list: %v (%q)", err, rec.Body.String())
	}
	return got
}

// TestQuoteSnapshotNeedsATokenAndNoScope is GET /quotes' authorization rule: a valid
// access token is enough, whatever scopes it carries, because a price belongs to
// nobody — the same rule GET /ws/quotes states and for the same reason. What it must
// still refuse is the absence of a token, and a token it cannot read.
func TestQuoteSnapshotNeedsATokenAndNoScope(t *testing.T) {
	batch := quoteBatchJSON(time.Now(), quoteEntry("EURUSD", "1.0850000000", "1.0840000000"))

	for _, tc := range []struct {
		name   string
		scopes []string
	}{
		{"a token with no scopes", []string{}},
		{"a token with only orders:write", []string{model.ScopeOrdersWrite}},
		{"a token with every scope", model.ScopesForRole(model.RoleUser)},
	} {
		a := newAPI(&stubAuth{userID: wsUser, scopes: tc.scopes}, &stubUsers{})
		publish(t, a.hub, testQuotesTopic, batch)

		got := readQuotes(t, a.do(t, http.MethodGet, "/quotes", "whatever", "", ""))
		if len(got.Items) != 1 || got.Items[0].Symbol != "EURUSD" {
			t.Errorf("%s: items = %v, want the one held price", tc.name, got.Items)
		}
	}

	// An empty Authorization is this endpoint's ordinary caller, so it is refused the
	// way every endpoint refuses it, rather than answered with an empty market.
	noToken := newAPI(&stubAuth{verifyErr: service.ErrMissingAuthorization}, &stubUsers{})
	if status, errCode, _ := noToken.call(t, http.MethodGet, "/quotes", "", "", ""); status != http.StatusUnauthorized || errCode != "missing_authorization" {
		t.Errorf("no token = %d %s, want 401 missing_authorization", status, errCode)
	}

	for _, want := range []struct {
		err  error
		code string
	}{{service.ErrTokenExpired, "token_expired"}, {service.ErrTokenInvalid, "token_invalid"}} {
		a := newAPI(&stubAuth{userID: wsUser, verifyErr: want.err}, &stubUsers{})
		if status, errCode, _ := a.call(t, http.MethodGet, "/quotes", "whatever", "", ""); status != http.StatusUnauthorized || errCode != want.code {
			t.Errorf("%s = %d %s, want 401 %s", want.err, status, errCode, want.code)
		}
	}
}

// TestQuoteSnapshotAnswersEmptyWhereThereIsNoMarket: a stack with nothing publishing
// fx.quotes is answered with an empty list rather than an error, because the endpoint
// is not broken — the topic is. A page reads this as "no prices yet", the same thing
// a quote stream answers before its first batch.
func TestQuoteSnapshotAnswersEmptyWhereThereIsNoMarket(t *testing.T) {
	a := newAPI(&stubAuth{userID: wsUser}, &stubUsers{})

	rec := a.do(t, http.MethodGet, "/quotes", "whatever", "", "")
	if got := rec.Body.String(); got != "{\"items\":[]}\n" {
		t.Errorf("body = %q, want an empty items array rather than null", got)
	}
}

// TestQuoteSnapshotHoldsTheNewestPricePerSymbol, in symbol order: the buffer is a map,
// so without the sort a page polling once a second would see the same market reshuffle
// between two answers, and a symbol named twice in one run has two prices to choose from.
func TestQuoteSnapshotHoldsTheNewestPricePerSymbol(t *testing.T) {
	a := newAPI(&stubAuth{userID: wsUser}, &stubUsers{})
	now := time.Now()

	publish(t, a.hub, testQuotesTopic,
		// Inside the window newAPI sets (1s), and older than the second batch: it has
		// to age, or this test cannot tell a held price from a fresh one.
		quoteBatchJSON(now.Add(-300*time.Millisecond),
			quoteEntry("GBPUSD", "1.2700000000", "1.2695000000"),
			quoteEntry("EURUSD", "1.0800000000", "1.0795000000")),
		quoteBatchJSON(now,
			quoteEntry("EURUSD", "1.0850000000", "1.0840000000"),
			quoteEntry("USDJPY", "150.2000000000", "150.1000000000")),
	)

	got := readQuotes(t, a.do(t, http.MethodGet, "/quotes", "whatever", "", ""))
	if len(got.Items) != 3 {
		t.Fatalf("items = %v, want one entry for each of the three symbols", got.Items)
	}
	for i, want := range []string{"EURUSD", "GBPUSD", "USDJPY"} {
		if got.Items[i].Symbol != want {
			t.Errorf("items[%d] = %s, want %s: symbols are sorted so two polls read as a diff",
				i, got.Items[i].Symbol, want)
		}
	}

	// EURUSD was quoted by both batches: the newer one is the answer, and its
	// timestamp is the batch that carried it — which is how a caller tells a fresh
	// price from the freshest one this process happens to hold.
	eurusd := got.Items[0]
	if eurusd.Ask != "1.0850000000" || eurusd.Bid != "1.0840000000" {
		t.Errorf("EURUSD = %s/%s, want the newer batch's prices", eurusd.Ask, eurusd.Bid)
	}
	if !eurusd.Timestamp.Equal(now.UTC()) {
		t.Errorf("EURUSD timestamp = %s, want the batch's %s", eurusd.Timestamp, now.UTC())
	}
	if got.Items[1].Timestamp.Equal(now.UTC()) {
		t.Errorf("GBPUSD timestamp = %s, want the older batch it came from", got.Items[1].Timestamp)
	}
}

// TestQuoteSnapshotDropsAStalePrice: the window is the same one the stream applies, so
// a page is never shown a price the service would refuse to trade on. The answer is the
// symbol missing, not the symbol at its last known value.
func TestQuoteSnapshotDropsAStalePrice(t *testing.T) {
	a := streamAPI(t, streamLimits(), nil) // streamLimits ages a price out in 100ms
	publish(t, a.hub, testQuotesTopic, quoteBatchJSON(time.Now(),
		quoteEntry("EURUSD", "1.0850000000", "1.0840000000")))

	got := readQuotes(t, a.do(t, http.MethodGet, "/quotes", "whatever", "", ""))
	if len(got.Items) != 1 {
		t.Fatalf("items = %v, want the price while it is fresh", got.Items)
	}

	time.Sleep(150 * time.Millisecond)
	aged := readQuotes(t, a.do(t, http.MethodGet, "/quotes", "whatever", "", ""))
	if len(aged.Items) != 0 {
		t.Errorf("items = %v after the window, want nothing: a stale price shown as a price is the failure", aged.Items)
	}
}

// TestQuoteSnapshotIsNotCacheable: the answer is a second old and changes a second
// later, so a proxy or a browser that held it would show a market that has moved.
func TestQuoteSnapshotIsNotCacheable(t *testing.T) {
	a := newAPI(&stubAuth{userID: wsUser}, &stubUsers{})

	rec := a.do(t, http.MethodGet, "/quotes", "whatever", "", "")
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
}

// TestQuoteSnapshotIsNotTheStream: GET /quotes answers the same buffer the socket
// streams, so a page can see prices at all — a browser cannot put an Authorization
// header on an upgrade (docs/adr/fxts_gateway/0018). A plain GET reaching /ws/quotes
// is still the stream's own refusal, not this endpoint's answer.
func TestQuoteSnapshotIsNotTheStream(t *testing.T) {
	a := newAPI(&stubAuth{userID: wsUser}, &stubUsers{me: model.UserResponse{ID: wsUser, Status: model.StatusActive}})
	publish(t, a.hub, testQuotesTopic, quoteBatchJSON(time.Now(),
		quoteEntry("EURUSD", "1.0850000000", "1.0840000000")))

	if _, code, _ := a.call(t, http.MethodGet, "/ws/quotes", "whatever", "", ""); code != "websocket_upgrade_required" {
		t.Errorf("a plain GET on /ws/quotes = %s, want websocket_upgrade_required", code)
	}
	if got := readQuotes(t, a.do(t, http.MethodGet, "/quotes", "whatever", "", "")); len(got.Items) != 1 {
		t.Errorf("items = %v, want the same price the stream would have opened with", got.Items)
	}
}
