package handler

import (
	"net/http"
	"time"

	"fxts_gateway/internal/model"
)

// QuoteSource is what GET /quotes needs: the prices this process holds, already
// filtered to the freshness window. It is the hub's snapshot, asked for as the frame
// a quote connection opens with rather than through a second accessor: one freshness
// rule and one order, so the body a page polls and the first frame a stream receives
// cannot drift apart.
type QuoteSource interface {
	Snapshot(now time.Time) model.SnapshotFrame
}

// QuoteHandler answers GET /quotes: the latest price this instance has seen for each
// symbol, once, from the same buffer GET /ws/quotes streams.
//
// It needs a valid access token and no scope, which is GET /ws/quotes' rule and for
// the same reason: a quote belongs to nobody, so there is nothing to scope, while an
// endpoint that answers anonymously is a market feed anyone can point at a broker
// (`docs/adr/fxts_gateway/0004`).
//
// This endpoint exists because a page cannot reach the socket. GET /ws/quotes takes
// its token in the `Authorization` header of the upgrade request and nowhere else,
// and a browser's `WebSocket` cannot set that header; the alternatives — a token in a
// query parameter, which lands in access logs, or one in a subprotocol, which the
// server would have to echo back — are the two refusals
// (`docs/fxts_gateway/AUTH.md`, `docs/adr/fxts_gateway/0008`). A page polling an
// in-memory snapshot is what is left, and it costs nothing the broker is not already
// doing: one mutex and a slice copy, no database, no consumer, no subscription, and
// nothing kept longer than the freshness window the stream already applies
// (`docs/adr/fxts_gateway/0008`).
//
// The caller's live status is not read. Suspension is decided where a command is
// published and where a user's row is read anyway (`internal/service/orders.go`), and
// a token is otherwise true until it expires (`docs/adr/fxts_gateway/0004`); GET /ws/quotes
// checks it at the upgrade only because a socket has no later request to check on.
// Asking here would cost a query per poll for a rule the token already carries, and
// what it would withhold is a price that belongs to nobody.
type QuoteHandler struct {
	auth   AuthService
	quotes QuoteSource
}

func NewQuoteHandler(auth AuthService, quotes QuoteSource) *QuoteHandler {
	return &QuoteHandler{auth: auth, quotes: quotes}
}

// List answers the snapshot. An empty list is a real answer rather than a failure:
// it says no batch has arrived inside the freshness window, which is what a stack
// with nothing publishing `fx.quotes` looks like from the API, and answering the last
// known price instead would be a price from an outage presented as the market.
//
// Symbols are sorted and each appears once, so two polls read as a diff a client can
// compare rather than as a reshuffled list.
func (h *QuoteHandler) List(w http.ResponseWriter, r *http.Request) {
	// A snapshot is a second old and answers differently a second later, so nothing
	// along the way may hold it: nginx caches nothing by default, and this is what
	// makes that explicit rather than assumed.
	w.Header().Set("Cache-Control", "no-store")
	if _, _, ok := requireToken(w, r, h.auth); !ok {
		return
	}
	respondJSON(w, http.StatusOK, model.QuoteList{Items: h.quotes.Snapshot(time.Now()).Quotes})
}
