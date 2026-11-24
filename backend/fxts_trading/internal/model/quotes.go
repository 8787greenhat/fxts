package model

import "encoding/json"

// Quote is one symbol's price snapshot. It is the freshest pair the service has
// seen for that symbol, and it is only ever replaced by a newer timestamp.
type Quote struct {
	Symbol    string
	Ask       Money
	Bid       Money
	Timestamp int64 // Unix nanoseconds, from the message envelope
}

// QuoteBatch is one fx.quotes message. Prices in a batch share the message's
// timestamp: they are one snapshot of the market, and asking the producer to
// stamp every symbol separately buys nothing.
//
// The wire field is `quotes`, spelled that way and only that way. The original
// spec's `qoutes` is not accepted: an unknown field parses to nothing here, so a
// producer carrying the misspelling produces an empty batch rather than an error.
type QuoteBatch struct {
	Timestamp int64
	Quotes    []Quote
}

type wireQuoteBatch struct {
	Timestamp Nano        `json:"timestamp"`
	Quotes    []wireQuote `json:"quotes"`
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
	out := QuoteBatch{Timestamp: int64(w.Timestamp)}
	for _, q := range w.Quotes {
		if !symbolPattern.MatchString(q.Symbol) {
			continue
		}
		ask, err := ParseJSON(q.Ask)
		if err != nil || !ask.IsPositive() {
			continue
		}
		bid, err := ParseJSON(q.Bid)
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
