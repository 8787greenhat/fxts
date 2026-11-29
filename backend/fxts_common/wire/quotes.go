package wire

import "encoding/json"

// Quote is one symbol's price snapshot: the freshest pair a process has seen for
// that symbol, replaced only by a newer timestamp.
//
// Ask and Bid are exact decimals, and AskText and BidText are the spellings the
// producer sent, which are not always the same string: a producer that sends
// "1.234560000" is saying a value that renders as "1.2345600000" at the contract's
// scale. Keeping both means a service that forwards prices — fxts_gateway's quote
// stream does — can forward what the producer said rather than its own rounding of
// it, and a service that decides things reads the decimal.
type Quote struct {
	Symbol    string
	Ask       Amount
	Bid       Amount
	AskText   string
	BidText   string
	Timestamp int64 // Unix nanoseconds, from the message envelope
}

// QuoteBatch is one fx.quotes message. Prices in a batch share the message's
// timestamp: they are one snapshot of the market, and asking the producer to stamp
// every symbol separately buys nothing.
//
// The wire field is `quotes`, spelled that way and only that way. The original
// spec's `qoutes` is not accepted anywhere in this family: an unknown field decodes
// to nothing, so a producer carrying the misspelling sends a batch with no prices —
// which this package refuses rather than accepting as an empty snapshot
// (docs/adr/fxts_common/0005).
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

// ParseQuoteBatch decodes one fx.quotes message.
//
// An entry with a bad symbol or a non-positive price is dropped: a zero price is a
// valid-looking quote with a fresh timestamp, and it would silently price an order
// at nothing — for a risk service, it would decide a liquidation against a fiction.
//
// A batch that has no usable quote left in it is an error rather than an empty
// snapshot. Accepting one means a producer that renamed a field, or one that
// publishes `{"quotes": []}`, looks like a market that went quiet rather than a
// producer that is broken, and the consumer's prices quietly stop moving.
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
		askText, ok := priceText(q.Ask)
		if !ok {
			continue
		}
		ask, err := ParseJSON(q.Ask)
		if err != nil || !ask.IsPositive() {
			continue
		}
		bidText, ok := priceText(q.Bid)
		if !ok {
			continue
		}
		bid, err := ParseJSON(q.Bid)
		if err != nil || !bid.IsPositive() {
			continue
		}
		out.Quotes = append(out.Quotes, Quote{
			Symbol:    q.Symbol,
			Ask:       Amount{ask},
			Bid:       Amount{bid},
			AskText:   askText,
			BidText:   bidText,
			Timestamp: int64(w.Timestamp),
		})
	}
	if len(out.Quotes) == 0 {
		return QuoteBatch{}, Rejectf(CodeValidation,
			"quote batch carries no usable quote: %d entries, none of them a symbol with two positive prices",
			len(w.Quotes))
	}
	return out, nil
}

// Marshal renders a batch as an fx.quotes message, at the contract's scale. It is
// what a producer that generates prices — a simulator, a test — publishes through,
// so the message a consumer is tested against is the message a real producer sends.
func (b QuoteBatch) Marshal() ([]byte, error) {
	quotes := make([]wireQuote, 0, len(b.Quotes))
	for _, q := range b.Quotes {
		ask, err := json.Marshal(q.Ask)
		if err != nil {
			return nil, err
		}
		bid, err := json.Marshal(q.Bid)
		if err != nil {
			return nil, err
		}
		quotes = append(quotes, wireQuote{Symbol: q.Symbol, Ask: ask, Bid: bid})
	}
	return json.Marshal(wireQuoteBatch{Timestamp: Nano(b.Timestamp), Quotes: quotes})
}

// priceText returns the token as the producer spelled it, with the surrounding
// quotes removed when there were any.
func priceText(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return "", false
	}
	s := string(raw)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	return s, true
}
