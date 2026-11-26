package model

import (
	"encoding/json"
	"math/big"
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

// rejectCode reads the business rejection out of a parse error, which is how this
// service's errors carry a code the caller can classify.
func rejectCode(t *testing.T, err error) Code {
	t.Helper()
	var r Reject
	require.ErrorAs(t, err, &r)
	return r.Code
}

// A quote batch is priced from whatever JSON shape the producer used. Trading
// accepts a quoted decimal or a bare number for money and either form for the
// timestamp, and this service has to agree: two parsers that disagree about what
// a valid price is means one of them prices a position the other refuses.
func TestParseQuoteBatchAcceptsBothWireForms(t *testing.T) {
	fresh, err := ParseQuoteBatch([]byte(
		`{"timestamp":1700000000000000000,"quotes":[{"symbol":"EURUSD","ask":"1.0550000000","bid":"1.0549000000"}]}`))
	require.NoError(t, err)
	require.Len(t, fresh.Quotes, 1)
	require.Equal(t, "EURUSD", fresh.Quotes[0].Symbol)
	require.Equal(t, "1.0550000000", Text(fresh.Quotes[0].Ask))
	require.Equal(t, int64(1700000000000000000), fresh.Timestamp)
	require.Equal(t, int64(1700000000000000000), fresh.Quotes[0].Timestamp,
		"entries share the message's timestamp, so last-wins is a per-symbol race and not a per-entry one")

	bare, err := ParseQuoteBatch([]byte(
		`{"timestamp":"1700000000000000001","quotes":[{"symbol":"GBPUSD","ask":1.3,"bid":1.2999}]}`))
	require.NoError(t, err)
	require.Len(t, bare.Quotes, 1)
	require.Equal(t, int64(1700000000000000001), bare.Timestamp, "a quoted Unix-nano timestamp is the same instant")
	require.Equal(t, "1.3", bare.Quotes[0].Ask.String(),
		"the decimal keeps the producer's scale rather than padding it")
}

// The wire field is `quotes`. The original spec's `qoutes` parses to an empty
// batch rather than an error, which is fxts_trading's behaviour and a hazard worth
// pinning: it looks like a quiet market, not a producer bug.
func TestMisspelledQuotesFieldIsAnEmptyBatchNotAnError(t *testing.T) {
	b, err := ParseQuoteBatch([]byte(
		`{"timestamp":1700000000000000000,"qoutes":[{"symbol":"EURUSD","ask":"1.055","bid":"1.0549"}]}`))
	require.NoError(t, err, "an unknown field is not a refusal, so the offsets move past it")
	require.Empty(t, b.Quotes)
}

// A zero price is a fresh-looking quote. Keeping it would price a position at
// nothing, and for a risk engine that is a liquidation decided against a fiction.
func TestParseQuoteBatchDropsUnusableEntries(t *testing.T) {
	b, err := ParseQuoteBatch([]byte(`{"timestamp":1700000000000000000,"quotes":[
		{"symbol":"EURUSD","ask":"0","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"-1","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"1.055","bid":"0"},
		{"symbol":"eurusd","ask":"1.055","bid":"1.0549"},
		{"symbol":"EUR","ask":"1.055","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"abc","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"NaN","bid":"1.0549"},
		{"symbol":"EURUSD","ask":"1.055","bid":"1.0549"}
	]}`))
	require.NoError(t, err, "one bad entry is not a bad message")
	require.Len(t, b.Quotes, 1, "only the usable entry survives")
	require.Equal(t, "1.055", b.Quotes[0].Ask.StringFixed(3))
}

func TestParseQuoteBatchRefusesAMessageWithoutATimestamp(t *testing.T) {
	_, err := ParseQuoteBatch([]byte(`{"quotes":[{"symbol":"EURUSD","ask":"1.055","bid":"1.0549"}]}`))
	require.Error(t, err)
	require.Equal(t, CodeValidation, rejectCode(t, err))

	_, err = ParseQuoteBatch([]byte(`{`))
	require.Error(t, err)
	require.Equal(t, CodeValidation, rejectCode(t, err))
}

func TestParseJSONReadsMoneyFromEitherForm(t *testing.T) {
	for _, raw := range []string{`"1.1000000000"`, `1.1`} {
		d, err := ParseJSON(json.RawMessage(raw))
		require.NoError(t, err, raw)
		require.Equal(t, "1.1", d.String())
	}
	for _, raw := range []string{``, `null`, `"x"`, `"NaN"`, `"Infinity"`, `"1.2.3"`} {
		_, err := ParseJSON(json.RawMessage(raw))
		require.ErrorIs(t, err, ErrInvalid, raw)
	}
}

// The database column is numeric, and reading it as a float would re-round the
// exact decimal trading just wrote. A NULL or a NaN is a wrong query shape, not a
// value of zero.
func TestFromNumericKeepsTheExactDecimal(t *testing.T) {
	d, err := FromNumeric(pgtype.Numeric{Int: big.NewInt(123456), Exp: -4, Valid: true})
	require.NoError(t, err)
	require.Equal(t, "12.3456", d.String())

	_, err = FromNumeric(pgtype.Numeric{Valid: false})
	require.ErrorIs(t, err, ErrInvalid, "a NULL is not a zero")

	_, err = FromNumeric(pgtype.Numeric{Int: big.NewInt(1), NaN: true, Valid: true})
	require.ErrorIs(t, err, ErrInvalid)

	_, err = FromNumeric(pgtype.Numeric{Int: big.NewInt(1), InfinityModifier: pgtype.Infinity, Valid: true})
	require.ErrorIs(t, err, ErrInvalid)
}

func TestParseEventReadsTheEnvelope(t *testing.T) {
	evn, err := ParseEvent([]byte(
		`{"schema_version":1,"command_id":"019e0000-0000-7000-8000-000000000001","command_type":"FORCE_CLOSE",` +
			`"source":"RISK_ENGINE","account_id":"019e0000-0000-7000-8000-00000000000a","timestamp":1700000000000000000,` +
			`"status":"REJECTED","error_code":"QUOTE_STALE","error":"quote is older than the limit"}`))
	require.NoError(t, err)
	require.Equal(t, StatusRejected, evn.Status)
	require.Equal(t, CodeQuoteStale, evn.Code())
	require.Equal(t, "019e0000-0000-7000-8000-00000000000a", evn.AccountID)

	// Trading publishes no account_id when it could not read the payload at all.
	// The zero UUID would read as an account that exists, so an empty string is
	// what the caller sees and the caller drops it.
	noAcct, err := ParseEvent([]byte(
		`{"command_id":"019e0000-0000-7000-8000-000000000002","command_type":"PLACE_ORDER","status":"FAILED"}`))
	require.NoError(t, err)
	require.Empty(t, noAcct.AccountID)
}

func TestParseEventRefusesWhatTradingWouldRefuse(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		code       Code
	}{
		{"not json", `{`, CodeValidation},
		{"no command_id", `{"command_type":"FORCE_CLOSE","status":"OK"}`, CodeValidation},
		{"nil command_id", `{"command_id":"00000000-0000-0000-0000-000000000000","command_type":"FORCE_CLOSE","status":"OK"}`, CodeValidation},
		{"unknown command_type", `{"command_id":"019e0000-0000-7000-8000-000000000003","command_type":"MIGRATE_ACCOUNT","status":"OK"}`, CodeUnknownCommand},
		{"unknown status", `{"command_id":"019e0000-0000-7000-8000-000000000004","command_type":"FORCE_CLOSE","status":"PENDING"}`, CodeValidation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseEvent([]byte(tc.body))
			require.Error(t, err)
			require.Equal(t, tc.code, rejectCode(t, err))
		})
	}
}

// Which refusals leave a position closeable is the difference between retrying a
// stop-out and abandoning it. A stale price is a moment in the market; a code
// about the order is a fact about the book.
func TestRetriableClassifiesEveryCode(t *testing.T) {
	retriable := []Code{
		CodeQuoteStale, CodeNoQuote, CodeInternal, CodeStaleCommand, CodeFutureTimestamp,
	}
	permanent := []Code{
		CodeValidation, CodeUnknownCommand, CodeInsufficientQuota, CodeAccountNotFound,
		CodeAccountDeleted, CodeAccountHasOrders, CodeOrderNotOpen, CodeOrderConflict,
	}
	for _, c := range retriable {
		require.True(t, c.Retriable(), c)
	}
	for _, c := range permanent {
		require.False(t, c.Retriable(), c)
	}
	// A code from a newer trading version is permanent-by-default, which is the
	// safe direction: it stops a close rather than looping one.
	require.False(t, Code("SOMETHING_NEW").Retriable())
}

// A clock disagreement stops every stop-out silently, so both codes have to be
// recognisable as infrastructure faults rather than market conditions.
func TestClockFaultNamesOnlyTheTwoClockCodes(t *testing.T) {
	require.True(t, CodeFutureTimestamp.ClockFault())
	require.True(t, CodeStaleCommand.ClockFault())
	for _, c := range []Code{CodeQuoteStale, CodeNoQuote, CodeInternal, CodeValidation} {
		require.False(t, c.ClockFault(), c)
	}
}

// The envelope is what trading's parser reads, so this is the contract in the only
// form that matters: bytes on the wire, read back the way the consumer reads them.
func TestMarshalCloseEnvelopeIsWhatTradingParses(t *testing.T) {
	cmd, closeID := uuid.NewV7(), uuid.NewV7()
	accountID, orderID := uuid.NewV7(), uuid.NewV7()

	value := ClosePayload{CommandID: cmd, AccountID: accountID, CloseID: closeID, OrderID: orderID}.Marshal()

	var envelope struct {
		SchemaVersion int    `json:"schema_version"`
		CommandID     string `json:"command_id"`
		CommandType   string `json:"command_type"`
		Source        string `json:"source"`
		Timestamp     int64  `json:"timestamp"`
		Payload       struct {
			UserID    string `json:"user_id"`
			AccountID string `json:"account_id"`
			CloseID   string `json:"close_id"`
			OrderID   string `json:"order_id"`
		} `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(value, &envelope))

	require.Equal(t, SchemaVersion, envelope.SchemaVersion)
	require.Equal(t, CommandForceClose, envelope.CommandType)
	require.Equal(t, SourceRiskEngine, envelope.Source, "trading honors FORCE_CLOSE only from this source")
	require.Equal(t, cmd.String(), envelope.CommandID)
	require.Positive(t, envelope.Timestamp, "trading ages commands against CMD_MAX_AGE from this stamp")

	require.Equal(t, NoUser.String(), envelope.Payload.UserID,
		"the field is required to parse as a UUID and records nothing")
	require.Equal(t, accountID.String(), envelope.Payload.AccountID)
	require.Equal(t, closeID.String(), envelope.Payload.CloseID)
	require.Equal(t, orderID.String(), envelope.Payload.OrderID)

	// Trading's ParseCloseOrder reads exactly these four fields and refuses any
	// one of them that is absent or not a UUID, so this is the shape pin rather
	// than a description: four keys, each a UUID, no money and no symbol.
	var shaped struct {
		Payload map[string]json.RawMessage `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(value, &shaped))
	require.Len(t, shaped.Payload, 4)
	for _, f := range []string{"user_id", "account_id", "close_id", "order_id"} {
		raw, ok := shaped.Payload[f]
		require.True(t, ok, f+" is required")
		var s string
		require.NoError(t, json.Unmarshal(raw, &s), f+" must be a string, not a nested object")
		_, err := uuid.Parse(s)
		require.NoError(t, err, f+" must parse as a UUID")
	}
}
