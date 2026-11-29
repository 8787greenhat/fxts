package model

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// This file is the streams' edge: what fxts_common's contract says becomes what
// this API says. Decoding and structural refusal are the contract's
// (fxts_common/wire, docs/fxts_common/MESSAGES.md); what stays here is the
// translation a caller of GET /ws/trades and GET /ws/quotes is promised, and the
// two refusals that belong to a stream rather than to a contract — a command type
// that moves an account rather than an order, and an event with no account to
// send it to. See docs/adr/fxts_gateway/0006 for why field rules live here at all.
//
// Money and prices cross this edge as the text the producer wrote. The contract
// also holds them as exact decimals, and a stream that forwarded those would be
// forwarding its own rounding of a producer's price; AskText and BidText exist so
// it does not have to (fxts_common/wire/quotes.go).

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
// OK/REJECTED/FAILED, and the translation happens here rather than in a query: the
// same rule that lowercases an order status (docs/adr/fxts_gateway/0006). `ok` says the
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
// only key it was ever given (docs/adr/fxts_gateway/0008). Detail is fxts_trading's own text,
// for the logs; what a caller sees is MessageFor.
type TradeEvent struct {
	CommandID   uuid.UUID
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
// margin stay strings, because money cannot be a JSON float (docs/adr/fxts_gateway/0006).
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

// ParseTradeEvent decodes one fx.trades message into this API's dialect. The
// contract does the structural part — JSON, schema_version, a command_type or
// status it has never heard of, an id that is not a uuid — and refuses the message
// outright (fxts_common/wire/events.go). What this edge adds is the two things a
// stream has to know and a contract does not: that an account command is not a
// trade, and that an event naming no account has no connection to be sent to.
//
// A refused event is a log line, not a closed connection — trading's dead-letter
// path is another service's problem, and this edge must not lose the rest of the
// topic over it.
func ParseTradeEvent(raw []byte) (TradeEvent, error) {
	e, err := wire.ParseEvent(raw)
	if err != nil {
		return TradeEvent{}, err
	}

	commandType := wire.CommandType(e.CommandType)
	if !commandType.IsTrade() {
		return TradeEvent{}, fmt.Errorf("command type %q is not an order event", e.CommandType)
	}

	// An event with no account id is one trading could not read the payload of.
	// There is no connection to route it to, and the zero uuid would read as an
	// account that exists.
	accountID, ok := e.Account()
	if !ok {
		return TradeEvent{}, errors.New("trade event names no account")
	}
	if e.Timestamp <= 0 {
		return TradeEvent{}, errors.New("trade event carries no timestamp")
	}

	event := TradeEvent{
		CommandID:   e.CommandID,
		AccountID:   accountID.String(),
		CommandType: tradeEventCommand(commandType),
		Timestamp:   time.Unix(0, e.Timestamp).UTC(),
		Status:      tradeEventStatus(e.Status),
		ErrorCode:   strings.ToLower(e.ErrorCode),
		Detail:      e.Error,
	}

	// Only an OK event carries a data block. Reading one that is absent would be
	// guessing at a shape trading only writes when the command took effect.
	if len(e.Data) == 0 || string(e.Data) == "null" {
		return event, nil
	}
	if commandType == wire.PlaceOrder {
		data, err := e.PlaceOrderData()
		if err != nil {
			return TradeEvent{}, fmt.Errorf("place_order event data has the wrong shape: %v", err)
		}
		event.Data = StreamPlaceOrder{
			OrderID:    data.OrderID,
			Symbol:     data.Symbol,
			Side:       strings.ToLower(data.Side),
			Amount:     data.Amount,
			OrderQuote: wire.Text(data.OrderQuote.Money),
			Margin:     wire.Text(data.Margin.Money),
		}
		return event, nil
	}

	data, err := e.CloseData()
	if err != nil {
		return TradeEvent{}, fmt.Errorf("%s event data has the wrong shape: %v", event.CommandType, err)
	}
	event.Data = StreamCloseOrder{
		CloseID:        data.CloseID,
		OrderID:        data.OrderID,
		Symbol:         data.Symbol,
		CloseQuote:     wire.Text(data.CloseQuote.Money),
		BalanceChange:  wire.Text(data.BalanceChange.Money),
		MarginReturned: wire.Text(data.MarginReturned.Money),
		BalanceAfter:   moneyText(data.BalanceAfter),
		QuotaAfter:     moneyText(data.QuotaAfter),
	}
	return event, nil
}

// tradeEventStatus spells the contract's status the way this API answers it. The
// contract has already refused anything outside its own three.
func tradeEventStatus(s wire.Status) string {
	return strings.ToLower(string(s))
}

// tradeEventCommand spells the contract's command type the way this API answers
// it. The edge has already refused the account commands, so only three arrive.
func tradeEventCommand(t wire.CommandType) string {
	return strings.ToLower(string(t))
}

// moneyText is a money field that may not have been read. An absent one stays
// absent in the frame rather than becoming a zero the caller would apply.
func moneyText(a *wire.Amount) string {
	if a == nil {
		return ""
	}
	return wire.Text(a.Money)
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

// BatchFrame renders one decoded batch as the frame a connection receives. The
// prices are the producer's own text, so a batch is forwarded as it was written
// rather than as this process would print it.
func BatchFrame(b wire.QuoteBatch) QuoteFrame {
	entries := make([]QuoteEntry, 0, len(b.Quotes))
	for _, q := range b.Quotes {
		entries = append(entries, QuoteEntry{Symbol: q.Symbol, Ask: q.AskText, Bid: q.BidText})
	}
	return QuoteFrame{
		Type:      FrameQuoteBatch,
		Timestamp: time.Unix(0, b.Timestamp).UTC(),
		Quotes:    entries,
	}
}

// DistinctBatch keeps the first entry of each symbol in a batch and drops the
// rest. Every entry of a batch carries the batch's own timestamp, so a symbol
// named twice has two entries of equal age — and fxts_trading keeps the one it
// read first, because its merge discards anything not strictly newer. The same
// rule here means the snapshot and the frames never disagree, and that a frame
// cannot name one symbol at two prices.
func DistinctBatch(b wire.QuoteBatch) wire.QuoteBatch {
	seen := make(map[string]struct{}, len(b.Quotes))
	out := wire.QuoteBatch{Timestamp: b.Timestamp}
	for _, q := range b.Quotes {
		if _, dup := seen[q.Symbol]; dup {
			continue
		}
		seen[q.Symbol] = struct{}{}
		out.Quotes = append(out.Quotes, q)
	}
	return out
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

// SnapshotEntryOf renders one held quote. Its timestamp is the batch that carried
// it, which is what says how old the price is.
func SnapshotEntryOf(q wire.Quote) SnapshotEntry {
	return SnapshotEntry{
		Symbol:    q.Symbol,
		Ask:       q.AskText,
		Bid:       q.BidText,
		Timestamp: time.Unix(0, q.Timestamp).UTC(),
	}
}

// StatusFrame says something about the stream rather than the market.
type StatusFrame struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
	Stream string `json:"stream,omitempty"`
}
