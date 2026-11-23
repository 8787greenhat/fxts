package model

import (
	"encoding/json"

	"fxts_trading/internal/money"
)

// Quote is one symbol's price snapshot. It is the freshest pair the service has
// seen for that symbol, and it is only ever replaced by a newer timestamp.
type Quote struct {
	Symbol    string
	Ask       money.Money
	Bid       money.Money
	Timestamp int64 // Unix nanoseconds, from the message envelope
}

// QuoteBatch is one fx.quotes message. Prices in a batch share the message's
// timestamp: they are one snapshot of the market, and asking the producer to
// stamp every symbol separately buys nothing.
//
// The wire field is `quotes`. `qoutes` — the misspelling in the original spec —
// is still accepted, because a producer that shipped the typo must not be the
// reason a symbol looks untradeable.
type QuoteBatch struct {
	Timestamp int64
	Quotes    []Quote
}

type wireQuoteBatch struct {
	Timestamp Nano        `json:"timestamp"`
	Quotes    []wireQuote `json:"quotes"`
	Misnamed  []wireQuote `json:"qoutes"`
}

type wireQuote struct {
	Symbol string          `json:"symbol"`
	Ask    json.RawMessage `json:"ask"`
	Bid    json.RawMessage `json:"bid"`
}

// ParseQuoteBatch decodes one fx.quotes message. Entries with a non-positive
// price or a bad symbol are dropped: a zero price is a valid-looking quote with
// a fresh timestamp, and it would silently price orders at nothing.
func ParseQuoteBatch(data []byte) (QuoteBatch, error) {
	var w wireQuoteBatch
	if err := json.Unmarshal(data, &w); err != nil {
		return QuoteBatch{}, Rejectf(CodeValidation, "quote message is not valid JSON: %v", err)
	}
	if w.Timestamp <= 0 {
		return QuoteBatch{}, Rejectf(CodeValidation, "quote message timestamp is required")
	}
	entries := w.Quotes
	if len(entries) == 0 {
		entries = w.Misnamed
	}
	out := QuoteBatch{Timestamp: int64(w.Timestamp)}
	for _, q := range entries {
		if !symbolPattern.MatchString(q.Symbol) {
			continue
		}
		ask, err := money.ParseJSON(q.Ask)
		if err != nil || !ask.IsPositive() {
			continue
		}
		bid, err := money.ParseJSON(q.Bid)
		if err != nil || !bid.IsPositive() {
			continue
		}
		out.Quotes = append(out.Quotes, Quote{
			Symbol:    q.Symbol,
			Ask:       ask,
			Bid:       bid,
			Timestamp: int64(w.Timestamp),
		})
	}
	return out, nil
}
