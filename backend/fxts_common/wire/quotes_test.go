package wire

import (
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

func nanoAt(t *testing.T) int64 {
	t.Helper()
	return time.Now().UnixNano()
}

// A quote batch is priced from whatever JSON shape the producer used: a quoted
// decimal or a bare number for money, and either form for the timestamp. Two parsers
// that disagree about what a valid price is means one of them prices a position the
// other refuses.
func TestParseQuoteBatchAcceptsBothWireForms(t *testing.T) {
	fresh, err := ParseQuoteBatch(json.RawMessage(
		`{"timestamp":1700000000000000000,"quotes":[{"symbol":"EURUSD","ask":"1.0550000000","bid":"1.0549000000"}]}`))
	require.NoError(t, err)
	require.Len(t, fresh.Quotes, 1)
	require.Equal(t, "EURUSD", fresh.Quotes[0].Symbol)
	require.Equal(t, "1.0550000000", Text(fresh.Quotes[0].Ask.Money))
	require.Equal(t, "1.0550000000", fresh.Quotes[0].AskText, "the producer's own spelling is kept")
	require.Equal(t, int64(1700000000000000000), fresh.Timestamp)
	require.Equal(t, int64(1700000000000000000), fresh.Quotes[0].Timestamp,
		"entries share the message's timestamp, so last-wins is a per-symbol race and not a per-entry one")

	bare, err := ParseQuoteBatch(json.RawMessage(
		`{"timestamp":"1700000000000000001","quotes":[{"symbol":"GBPUSD","ask":1.3,"bid":1.2999}]}`))
	require.NoError(t, err)
	require.Len(t, bare.Quotes, 1)
	require.Equal(t, int64(1700000000000000001), bare.Timestamp, "a quoted Unix-nano timestamp is the same instant")
	require.Equal(t, "1.3", bare.Quotes[0].Ask.String(),
		"the decimal keeps the producer's scale rather than padding it")
	require.Equal(t, "1.3", bare.Quotes[0].AskText,
		"and the text keeps the spelling, which is what a stream that forwards prices sends on")
	require.Equal(t, "1.3000000000", Text(bare.Quotes[0].Ask.Money))
}

// A service that forwards prices — fxts_gateway's quote stream does — sends what the
// producer said rather than its own rounding of it, while a service that decides
// things reads the decimal. The two spellings differ whenever the producer sends
// fewer decimals than the contract's scale.
func TestQuoteKeepsBothSpellingsOfAPrice(t *testing.T) {
	b, err := ParseQuoteBatch(json.RawMessage(
		`{"timestamp":1700000000000000000,"quotes":[{"symbol":"KRMUSD","ask":"1.234560000","bid":0.5}]}`))
	require.NoError(t, err)
	q := b.Quotes[0]
	require.Equal(t, "1.234560000", q.AskText)
	require.Equal(t, "1.2345600000", Text(q.Ask.Money), "the contract's scale is a different string")
	require.Equal(t, "0.5", q.BidText)
	require.True(t, q.Ask.Equal(decimal.RequireFromString("1.234560000")))
}

// The wire field is `quotes`, spelled that way and only that way. The original spec's
// `qoutes` is not an alias anywhere in this family: an unknown field decodes to
// nothing, so a producer carrying the misspelling sends a batch with no prices.
// Reading that as a valid empty snapshot is what makes a broken producer look like a
// quiet market, so the batch is refused instead.
func TestMisspelledQuotesFieldIsRefused(t *testing.T) {
	_, err := ParseQuoteBatch(json.RawMessage(
		`{"timestamp":1700000000000000000,"qoutes":[{"symbol":"EURUSD","ask":"1.055","bid":"1.0549"}]}`))
	require.Error(t, err, "an unknown field is not a market that went quiet")
	require.Equal(t, CodeValidation, codeOf(t, err))
	require.NotContains(t, err.Error(), "qoutes", "the refusal says what is missing, not what was found")
}

func TestEmptyQuoteBatchIsRefused(t *testing.T) {
	for _, body := range []string{
		`{"timestamp":1700000000000000000,"quotes":[]}`,
		`{"timestamp":1700000000000000000}`,
		`{"timestamp":1700000000000000000,"quotes":[{"symbol":"EURUSD","ask":0,"bid":1}]}`,
		`{"timestamp":1700000000000000000,"quotes":[{"symbol":"eurusd","ask":1,"bid":1}]}`,
	} {
		_, err := ParseQuoteBatch(json.RawMessage(body))
		require.Equal(t, CodeValidation, codeOf(t, err), body)
	}
}

// A zero price is a valid-looking quote with a fresh timestamp: it would silently
// price an order at nothing, and for a service that decides liquidations it would
// decide one against a fiction.
func TestParseQuoteBatchDropsUnusableEntries(t *testing.T) {
	b, err := ParseQuoteBatch(json.RawMessage(`{"timestamp":1700000000000000000,"quotes":[
		{"symbol":"EURUSD","ask":"0","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"-1","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"1.055","bid":"0"},
		{"symbol":"EURUSD","ask":"1.055","bid":"-0.5"},
		{"symbol":"eurusd","ask":"1.055","bid":"1.0549"},
		{"symbol":"EUR","ask":"1.055","bid":"1.0549"},
		{"symbol":"EURUSD2","ask":"1.055","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"abc","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"NaN","bid":"1.0549"},
		{"symbol":"EURUSD","ask":null,"bid":"1.0549"},
		{"symbol":"EURUSD","ask":"1.055","bid":null},
		{"symbol":"EURUSD","ask":"1.055"},
		{"symbol":"EURUSD","bid":"1.0549"},
		{"symbol":"KRMUSD","ask":0.01,"bid":0.02}
	]}`))
	require.NoError(t, err, "one bad entry is not a bad message")
	require.Len(t, b.Quotes, 1, "only the usable entry survives")
	require.Equal(t, "KRMUSD", b.Quotes[0].Symbol)
	require.Equal(t, "0.010", b.Quotes[0].Ask.StringFixed(3))
	require.Equal(t, "0.01", b.Quotes[0].AskText, "and still at the producer's own scale")
}

func TestParseQuoteBatchRefusesAMessageWithoutATimestamp(t *testing.T) {
	_, err := ParseQuoteBatch(json.RawMessage(`{"quotes":[{"symbol":"EURUSD","ask":"1.055","bid":"1.0549"}]}`))
	require.Equal(t, CodeValidation, codeOf(t, err),
		"an unpriced snapshot cannot be aged, so last-wins has nothing to order by")

	_, err = ParseQuoteBatch(json.RawMessage(`{"timestamp":0,"quotes":[{"symbol":"EURUSD","ask":1,"bid":1}]}`))
	require.Equal(t, CodeValidation, codeOf(t, err))

	_, err = ParseQuoteBatch(json.RawMessage(`{`))
	require.Equal(t, CodeValidation, codeOf(t, err))

	_, err = ParseQuoteBatch(json.RawMessage(`{"timestamp":"now","quotes":[{"symbol":"EURUSD","ask":1,"bid":1}]}`))
	require.Equal(t, CodeValidation, codeOf(t, err))
}

// Duplicate symbols in one message are one snapshot: both entries carry the same
// timestamp, so which one a consumer keeps is the reader's last-wins rule rather than
// something this parser decides by reordering the batch.
func TestParseQuoteBatchKeepsEntriesInOrder(t *testing.T) {
	b, err := ParseQuoteBatch(json.RawMessage(`{"timestamp":1700000000000000000,"quotes":[
		{"symbol":"EURUSD","ask":"1.055","bid":"1.0549"},
		{"symbol":"GBPUSD","ask":"1.3","bid":"1.2999"},
		{"symbol":"EURUSD","ask":"1.056","bid":"1.0550"}
	]}`))
	require.NoError(t, err)
	require.Len(t, b.Quotes, 3)
	require.Equal(t, "1.055", b.Quotes[0].Ask.String())
	require.Equal(t, "1.056", b.Quotes[2].Ask.String(),
		"the batch is passed through as it arrived rather than de-duplicated here")
}

func TestQuoteBatchMarshalRoundTrip(t *testing.T) {
	at := nanoAt(t)
	b := QuoteBatch{
		Timestamp: at,
		Quotes: []Quote{
			{Symbol: "EURUSD", Ask: NewAmount(decimal.RequireFromString("1.08512")),
				Bid: NewAmount(decimal.RequireFromString("1.08500"))},
			{Symbol: "GBPUSD", Ask: NewAmount(decimal.RequireFromString("0.78")),
				Bid: NewAmount(decimal.RequireFromString("0.77"))},
		},
	}
	body, err := b.Marshal()
	require.NoError(t, err)

	back, err := ParseQuoteBatch(body)
	require.NoError(t, err)
	require.Equal(t, at, back.Timestamp)
	require.Len(t, back.Quotes, 2)
	require.Equal(t, "EURUSD", back.Quotes[0].Symbol)
	require.Equal(t, "1.08512", back.Quotes[0].Ask.String())
	require.Equal(t, "1.0851200000", back.Quotes[0].AskText,
		"a batch written by this package carries the contract's scale, in both spellings")
	require.Equal(t, "0.78", back.Quotes[1].Ask.String())
	require.True(t, back.Quotes[0].Ask.Equal(b.Quotes[0].Ask.Money),
		"so the message a producer generates is the message a consumer is tested against")

	// Money leaves as a quoted string: a JSON float would re-round it on the consumer.
	require.Contains(t, string(body), `"ask":"1.0851200000"`)
	require.Contains(t, string(body), `"timestamp":`+strconv.FormatInt(at, 10))
	require.NotContains(t, string(body), "qoutes")
}

func TestQuoteBatchMarshalRefusesNothingItCannotPrice(t *testing.T) {
	// An entry with no symbol marshals as an entry a consumer drops, which is the
	// only honest thing to do with it: the producer's own ParseQuoteBatch would
	// refuse the message rather than pretend it priced nothing.
	body, err := QuoteBatch{Timestamp: nanoAt(t), Quotes: []Quote{{Ask: NewAmount(FromInt(1))}}}.Marshal()
	require.NoError(t, err)
	_, err = ParseQuoteBatch(body)
	require.Equal(t, CodeValidation, codeOf(t, err))
}

func TestQuoteTimestampRoundTripsAsAnInt64(t *testing.T) {
	// A Unix-nano timestamp does not fit in a JSON float's exact range, which is why
	// this package reads and writes it as an integer or a decimal string, never as a
	// float.
	at := int64(1700000000123456789)
	b, err := ParseQuoteBatch(json.RawMessage(
		`{"timestamp":` + strconv.FormatInt(at, 10) + `,"quotes":[{"symbol":"EURUSD","ask":1,"bid":1}]}`))
	require.NoError(t, err)
	require.Equal(t, at, b.Timestamp)
	require.Equal(t, at, b.Quotes[0].Timestamp)

	body, err := QuoteBatch{Timestamp: at, Quotes: []Quote{{
		Symbol: "EURUSD", Ask: NewAmount(FromInt(1)), Bid: NewAmount(FromInt(1)),
	}}}.Marshal()
	require.NoError(t, err)
	require.Contains(t, string(body), strconv.FormatInt(at, 10), "no scientific notation, no rounding")
}
