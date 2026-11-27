package model

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strings"
	"time"
)

// The frame types the two streams answer with. Every frame names itself in
// `type`, so a caller can tell a trade event from a quote batch without having
// to remember which endpoint it opened — the quote stream also sends a snapshot
// before its first batch, and that is the third type.
const (
	FrameTradeEvent    = "trade_event"
	FrameQuoteBatch    = "quote_batch"
	FrameQuoteSnapshot = "quote_snapshot"
	FrameStatus        = "status"
)

// Trade event statuses, spelled as this API spells them. fxts_trading writes
// OK/REJECTED/FAILED, and the translation happens here rather than in a query:
// the same rule that lowercases an order status (docs/adr/0006). `ok` says the
// command took effect, never that a position is gone.
const (
	EventOK       = "ok"
	EventRejected = "rejected"
	EventFailed   = "failed"
)

// The command types the trade stream forwards, in this API's spelling. An
// account command is not a trade: it has no order in it, and GET /accounts is
// already the answer about an account.
const (
	EventPlaceOrder = "place_order"
	EventCloseOrder = "close_order"
	EventForceClose = "force_close"
)

// FailedEventText replaces fxts_trading's text on a failed event. That text is a
// database or broker error from another service, and a caller cannot do anything
// with it; error_code still names what happened, and the real text goes to the
// logs. A rejected event keeps its text, because that text is the reason the
// caller can act on.
const FailedEventText = "the order could not be processed"

// Reasons a status frame carries. They are about the stream, not the market:
// a stream that stopped answering is not a market with nothing to say.
const (
	ReasonTokenExpired  = "token_expired"
	ReasonStreamPaused  = "stream_paused"
	ReasonStreamResumed = "stream_resumed"
)

// Streams are named where a status frame needs to say which one changed.
const (
	StreamTrades = "trades"
	StreamQuotes = "quotes"
)

// TradeEvent is one fx.trades message in this API's dialect. CommandID is kept
// for one use only — quieting an exact duplicate — and is never sent: a caller
// matches an event to its own request with order_id or close_id, which is the
// only key it was ever given (docs/adr/0008). Detail is fxts_trading's own text,
// for the logs; what a caller sees is MessageFor.
type TradeEvent struct {
	CommandID   string
	AccountID   string
	CommandType string
	Timestamp   time.Time
	Status      string
	ErrorCode   string
	Detail      string
	Data        any
}

// MessageFor is the error text a caller may be told. Only a rejection explains
// itself: a failure is another service's infrastructure, and its text is a log
// line rather than something a client can act on.
func (e TradeEvent) MessageFor() string {
	switch e.Status {
	case EventRejected:
		return e.Detail
	case EventFailed:
		return FailedEventText
	default:
		return ""
	}
}

// TradeEventFrame is the trade_event frame. It carries no command_id and no
// source: the first is the wire's idempotency key and the second is this
// service's provenance claim, neither of which belongs at the edge.
type TradeEventFrame struct {
	Type        string    `json:"type"`
	AccountID   string    `json:"account_id"`
	CommandType string    `json:"command_type"`
	Timestamp   time.Time `json:"timestamp"`
	Status      string    `json:"status"`
	ErrorCode   string    `json:"error_code,omitempty"`
	Error       string    `json:"error,omitempty"`
	Data        any       `json:"data,omitempty"`
}

// Frame renders the event as it goes to a connection.
func (e TradeEvent) Frame() TradeEventFrame {
	return TradeEventFrame{
		Type:        FrameTradeEvent,
		AccountID:   e.AccountID,
		CommandType: e.CommandType,
		Timestamp:   e.Timestamp,
		Status:      e.Status,
		ErrorCode:   e.ErrorCode,
		Error:       e.MessageFor(),
		Data:        e.Data,
	}
}

// StreamPlaceOrder is the data block of an accepted place_order event. Trading's
// field names survive; `side` becomes this API's spelling. order_quote and
// margin stay strings, because money cannot be a JSON float (docs/adr/0006).
type StreamPlaceOrder struct {
	OrderID    string `json:"order_id"`
	Symbol     string `json:"symbol"`
	Side       string `json:"side"`
	Amount     int64  `json:"amount"`
	OrderQuote string `json:"order_quote"`
	Margin     string `json:"margin"`
}

// StreamCloseOrder is the data block of an accepted close_order or force_close
// event. balance_after and quota_after are absent when trading did not read them
// — an empty string would read as a money value of zero.
type StreamCloseOrder struct {
	CloseID        string `json:"close_id"`
	OrderID        string `json:"order_id"`
	Symbol         string `json:"symbol"`
	CloseQuote     string `json:"close_quote"`
	BalanceChange  string `json:"balance_change"`
	MarginReturned string `json:"margin_returned"`
	BalanceAfter   string `json:"balance_after,omitempty"`
	QuotaAfter     string `json:"quota_after,omitempty"`
}

// wireTradeEvent is one fx.trades message as fxts_trading writes it. schema_version,
// command_id and source are read or ignored rather than checked: adding a field is
// backward compatible, and a gateway that refused a newer version would stop
// streaming the moment trading added one.
type wireTradeEvent struct {
	CommandID   string          `json:"command_id"`
	CommandType string          `json:"command_type"`
	AccountID   string          `json:"account_id,omitempty"`
	Timestamp   int64           `json:"timestamp"`
	Status      string          `json:"status"`
	ErrorCode   string          `json:"error_code,omitempty"`
	Error       string          `json:"error,omitempty"`
	Data        json.RawMessage `json:"data,omitempty"`
}

// ParseTradeEvent decodes one fx.trades message into this API's dialect, and
// refuses one the stream has no business forwarding: an unknown status, an
// account command, an event with no account to send it to, or an event with no
// stamp to order it by. A refused event is a log line, not a closed connection —
// trading's dead-letter path is another service's problem, and this edge must not
// lose the rest of the topic over it.
func ParseTradeEvent(raw []byte) (TradeEvent, error) {
	var w wireTradeEvent
	if err := json.Unmarshal(raw, &w); err != nil {
		return TradeEvent{}, fmt.Errorf("trade event is not valid JSON: %v", err)
	}

	status := strings.ToLower(w.Status)
	switch status {
	case EventOK, EventRejected, EventFailed:
	default:
		return TradeEvent{}, fmt.Errorf("trade event status %q is not one this stream forwards", w.Status)
	}

	commandType := strings.ToLower(w.CommandType)
	switch commandType {
	case EventPlaceOrder, EventCloseOrder, EventForceClose:
	default:
		return TradeEvent{}, fmt.Errorf("command type %q is not an order event", w.CommandType)
	}

	// An event with no account id is one trading could not read the payload of.
	// There is no connection to route it to, and the zero uuid would read as an
	// account that exists.
	if w.AccountID == "" {
		return TradeEvent{}, errors.New("trade event names no account")
	}
	if w.Timestamp <= 0 {
		return TradeEvent{}, errors.New("trade event carries no timestamp")
	}

	event := TradeEvent{
		CommandID:   w.CommandID,
		AccountID:   w.AccountID,
		CommandType: commandType,
		Timestamp:   time.Unix(0, w.Timestamp).UTC(),
		Status:      status,
		ErrorCode:   strings.ToLower(w.ErrorCode),
		Detail:      w.Error,
	}

	if len(w.Data) == 0 || string(w.Data) == "null" {
		return event, nil
	}
	switch commandType {
	case EventPlaceOrder:
		var data StreamPlaceOrder
		if err := json.Unmarshal(w.Data, &data); err != nil {
			return TradeEvent{}, fmt.Errorf("place_order event data has the wrong shape: %v", err)
		}
		data.Side = strings.ToLower(data.Side)
		event.Data = data
	default:
		var data StreamCloseOrder
		if err := json.Unmarshal(w.Data, &data); err != nil {
			return TradeEvent{}, fmt.Errorf("%s event data has the wrong shape: %v", commandType, err)
		}
		event.Data = data
	}
	return event, nil
}

// Quote is one symbol's price, with the decimals exactly as the producer wrote
// them: ask and bid are taken from the message's own text and never parsed as a
// float, which would re-round them. Timestamp is the batch's own stamp, which is
// what makes an older batch lose to a newer one.
type Quote struct {
	Symbol    string
	Ask       string
	Bid       string
	Timestamp time.Time
}

// QuoteBatch is one fx.quotes message. Every price in a batch shares the
// message's timestamp: they are one snapshot of the market.
type QuoteBatch struct {
	Timestamp time.Time
	Quotes    []Quote
}

// quoteSymbolPattern accepts the symbol names this family produces — the same
// pattern fxts_trading parses quotes with, so a symbol neither service can name
// never reaches a caller as a price.
var quoteSymbolPattern = regexp.MustCompile(`^[A-Z]{6,9}$`)

// pricePattern accepts a decimal literal: the bare number and the quoted string
// producers in this family both use. A sign is not accepted, because a negative
// price is not a price, and neither is a fraction or an expression.
var pricePattern = regexp.MustCompile(`^[0-9]+(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

type wireQuoteBatch struct {
	Timestamp int64       `json:"timestamp"`
	Quotes    []wireQuote `json:"quotes"`
}

type wireQuote struct {
	Symbol string          `json:"symbol"`
	Ask    json.RawMessage `json:"ask"`
	Bid    json.RawMessage `json:"bid"`
}

// ParseQuoteBatch decodes one fx.quotes message. A bad symbol or a non-positive
// price is dropped rather than rejected, exactly as fxts_trading drops it: a zero
// price is a valid-looking quote with a fresh timestamp, and broadcasting it
// would show a caller a market that does not exist. A symbol named twice in one
// batch keeps its first entry, since both carry the batch's timestamp and the
// second is not newer.
func ParseQuoteBatch(raw []byte) (QuoteBatch, error) {
	var w wireQuoteBatch
	if err := json.Unmarshal(raw, &w); err != nil {
		return QuoteBatch{}, fmt.Errorf("quote message is not valid JSON: %v", err)
	}
	if w.Timestamp <= 0 {
		return QuoteBatch{}, errors.New("quote message carries no timestamp")
	}

	at := time.Unix(0, w.Timestamp).UTC()
	batch := QuoteBatch{Timestamp: at}
	seen := make(map[string]struct{}, len(w.Quotes))

	for _, q := range w.Quotes {
		if !quoteSymbolPattern.MatchString(q.Symbol) {
			continue
		}
		ask, ok := priceText(q.Ask)
		if !ok {
			continue
		}
		bid, ok := priceText(q.Bid)
		if !ok {
			continue
		}
		// Every entry of a batch carries the batch's timestamp, so a symbol named
		// twice has two entries of equal age — and fxts_trading keeps the one it
		// read first, because its merge discards anything not strictly newer. The
		// same rule here means the snapshot and the frames never disagree.
		if _, dup := seen[q.Symbol]; dup {
			continue
		}
		seen[q.Symbol] = struct{}{}
		batch.Quotes = append(batch.Quotes, Quote{Symbol: q.Symbol, Ask: ask, Bid: bid, Timestamp: at})
	}
	return batch, nil
}

// priceText renders one price field as the string this API answers with. The
// literal is kept as written — a float would re-round the decimal the producer
// wrote — and only its sign is checked, with an exact rational rather than a
// float so no rounding happens on the way to that check.
func priceText(raw json.RawMessage) (string, bool) {
	text := string(raw)
	if len(text) > 1 && text[0] == '"' && text[len(text)-1] == '"' {
		text = text[1 : len(text)-1]
	}
	if !pricePattern.MatchString(text) {
		return "", false
	}
	r, ok := new(big.Rat).SetString(text)
	if !ok || r.Sign() <= 0 {
		return "", false
	}
	return text, true
}

// QuoteEntry is one price inside a quote_batch frame. The batch's timestamp is
// the frame's, not the entry's: the prices of one batch are one snapshot.
type QuoteEntry struct {
	Symbol string `json:"symbol"`
	Ask    string `json:"ask"`
	Bid    string `json:"bid"`
}

// QuoteFrame is the quote_batch frame: one batch, as it arrived.
type QuoteFrame struct {
	Type      string       `json:"type"`
	Timestamp time.Time    `json:"timestamp"`
	Quotes    []QuoteEntry `json:"quotes"`
}

// SnapshotEntry is one symbol of a quote_snapshot. It carries its own timestamp
// because the symbols of a snapshot came from different batches, and which one
// each price came from is the only way a caller can tell a fresh price from the
// freshest one this process has.
type SnapshotEntry struct {
	Symbol    string    `json:"symbol"`
	Ask       string    `json:"ask"`
	Bid       string    `json:"bid"`
	Timestamp time.Time `json:"timestamp"`
}

// SnapshotFrame is the quote_snapshot frame, sent once when a connection opens.
// A symbol this process has never seen is simply absent: answering nothing is
// honest where answering zero would be a price.
type SnapshotFrame struct {
	Type   string          `json:"type"`
	Quotes []SnapshotEntry `json:"quotes"`
}

// StatusFrame says something about the stream rather than the market.
type StatusFrame struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
	Stream string `json:"stream,omitempty"`
}
