package model

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// envelope builds a command message with the given type and payload.
func envelope(commandType, source string, payload string) []byte {
	return []byte(`{"command_id":"` + uuid.NewV7().String() +
		`","command_type":"` + commandType +
		`","source":"` + source +
		`","timestamp":` + strconv.FormatInt(time.Now().UnixNano(), 10) +
		`,"payload":` + payload + `}`)
}

func codeOf(t *testing.T, err error) Code {
	t.Helper()
	require.Error(t, err)
	var r Reject
	require.True(t, errors.As(err, &r), "every parse error carries a code, got %v", err)
	return r.Code
}

func TestEnvelopeAcceptsBothTimestampShapes(t *testing.T) {
	id := uuid.NewV7()
	at := time.Now().UnixNano()
	for _, raw := range []string{
		`{"command_id":"` + id.String() + `","command_type":"PLACE_ORDER","source":"USER","timestamp":` +
			strconv.FormatInt(at, 10) + `,"payload":{}}`,
		`{"command_id":"` + id.String() + `","command_type":"PLACE_ORDER","source":"USER","timestamp":"` +
			strconv.FormatInt(at, 10) + `","payload":{}}`,
	} {
		c, err := ParseEnvelope([]byte(raw))
		require.NoError(t, err)
		require.Equal(t, id, c.CommandID)
		require.Equal(t, Nano(at), c.Timestamp)
		require.Equal(t, at, c.Timestamp.Time().UnixNano())
	}
}

func TestEnvelopeRejects(t *testing.T) {
	for _, tc := range []struct {
		name, json string
		want       Code
	}{
		{"not json", `{`, CodeValidation},
		{"command_id is not a uuid",
			`{"command_id":"nope","command_type":"PLACE_ORDER","source":"USER","timestamp":1,"payload":{}}`,
			CodeValidation},
		{"timestamp missing",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"USER","payload":{}}`,
			CodeValidation},
		{"timestamp not a number",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"USER","timestamp":"now","payload":{}}`,
			CodeValidation},
		{"source missing",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","timestamp":1,"payload":{}}`,
			CodeValidation},
		{"source we cannot store",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"BOT","timestamp":1,"payload":{}}`,
			CodeValidation},
		{"unknown command_type",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"MELT_MARKET","source":"USER","timestamp":1,"payload":{}}`,
			CodeUnknownCommand},
		{"payload missing",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"USER","timestamp":1}`,
			CodeValidation},
	} {
		_, err := ParseEnvelope([]byte(tc.json))
		require.Equal(t, tc.want, codeOf(t, err), tc.name)
	}
}

func TestEnvelopeAcceptsEveryKnownSource(t *testing.T) {
	// The gateway publishes as GATEWAY_USER or GATEWAY_ADMIN and its provisioning
	// script as ACCOUNTCTL. USER is retired but still accepted, because commands
	// already on the wire and cmd/loadgen carry it.
	for _, source := range SourceNames {
		require.True(t, KnownSources[source], source)
		c, err := ParseEnvelope(envelope(string(PlaceOrder), source, `{}`))
		require.NoError(t, err, source)
		require.Equal(t, source, c.Source)
	}

	// The rejection names the whole vocabulary: a caller who guessed a source
	// needs to see the set, not one example.
	_, err := ParseEnvelope(envelope(string(PlaceOrder), "GATEWAY_BOT", `{}`))
	require.Contains(t, err.Error(), strings.Join(SourceNames, " | "))
	require.Equal(t, CodeValidation, codeOf(t, err))
}

func TestUnknownCommandIsNotAClientError(t *testing.T) {
	// A sender newer than we are is not evidence of a bad client, so the code must
	// not be VALIDATION: dead-lettering it is what lets a human notice the version
	// skew instead of teaching the wrong lesson downstream.
	_, err := ParseEnvelope(envelope("MELT_MARKET", SourceUser, `{}`))
	require.Equal(t, CodeUnknownCommand, codeOf(t, err))
}

func TestKnownCommandTypes(t *testing.T) {
	for _, ct := range []CommandType{
		PlaceOrder, CloseOrder, ForceClose, CreateAccount, UpdateBalance, DeleteAccount,
	} {
		require.True(t, KnownCommandTypes[ct], ct)
		c, err := ParseEnvelope(envelope(string(ct), SourceUser, `{}`))
		require.NoError(t, err)
		require.Equal(t, ct, c.CommandType)
	}
}

func TestCheckAge(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	at := func(d time.Duration) Command {
		return Command{Timestamp: Nano(now.Add(d).UnixNano())}
	}

	require.NoError(t, at(-time.Second).CheckAge(30*time.Second, 5*time.Second, now))
	require.Equal(t, CodeStaleCommand,
		codeOf(t, at(-31*time.Second).CheckAge(30*time.Second, 5*time.Second, now)))
	require.Equal(t, CodeFutureTimestamp,
		codeOf(t, at(6*time.Second).CheckAge(30*time.Second, 5*time.Second, now)))

	// A clock a little ahead is normal between machines, and trading it is right.
	require.NoError(t, at(4*time.Second).CheckAge(30*time.Second, 5*time.Second, now))
}

func TestOpenPriceAndMargin(t *testing.T) {
	q := Quote{
		Symbol:    "EURUSD",
		Ask:       decimal.RequireFromString("1.08512"),
		Bid:       decimal.RequireFromString("1.08500"),
		Timestamp: time.Now().UnixNano(),
	}
	buy := PlaceOrderPayload{Side: SideBuy, Amount: 100}
	sell := PlaceOrderPayload{Side: SideSell, Amount: 100}

	require.Equal(t, "1.08512", buy.OpenPrice(q).String())
	require.Equal(t, "1.085", sell.OpenPrice(q).String(),
		"a SELL position is opened at the bid, which is the price the sender transacted against")

	// margin = price × amount / Leverage, exactly: 1.08512 × 100 / 10.
	require.Equal(t, "10.8512", buy.Margin(q.Ask).String())
	require.Equal(t, "10.85", sell.Margin(q.Bid).String())
}

func TestPlaceOrderValidation(t *testing.T) {
	// fields builds a payload from a fragment that adds the command's own fields;
	// the fragment never carries the closing brace.
	fields := func(patch string) json.RawMessage {
		prefix := `{"user_id":"` + uuid.NewV7().String() +
			`","account_id":"` + uuid.NewV7().String() +
			`","order_id":"` + uuid.NewV7().String() + `"`
		return json.RawMessage(prefix + patch + `}`)
	}
	good := `,"symbol":"EURUSD","side":"BUY","amount":10`

	_, err := ParsePlaceOrder(fields(good))
	require.NoError(t, err)

	for _, tc := range []struct{ name, patch string }{
		{"symbol lowercase", `,"symbol":"eurusd","side":"BUY","amount":10`},
		{"symbol too short", `,"symbol":"EU","side":"BUY","amount":10`},
		{"symbol with digits", `,"symbol":"EURUSD2","side":"BUY","amount":10`},
		{"symbol missing", `,"side":"BUY","amount":10`},
		{"side missing", `,"symbol":"EURUSD","amount":10`},
		{"side neither", `,"symbol":"EURUSD","side":"LONG","amount":10`},
		{"amount zero", `,"symbol":"EURUSD","side":"BUY","amount":0`},
		{"amount negative", `,"symbol":"EURUSD","side":"BUY","amount":-1`},
		{"amount fractional", `,"symbol":"EURUSD","side":"BUY","amount":1.5`},
		{"amount over the cap", `,"symbol":"EURUSD","side":"BUY","amount":1000000001`},
		{"amount missing", `,"symbol":"EURUSD","side":"BUY"`},
	} {
		_, err := ParsePlaceOrder(fields(tc.patch))
		require.Equal(t, CodeValidation, codeOf(t, err), tc.name)
	}

	// Quoted and unquoted amounts are the same integer.
	p, err := ParsePlaceOrder(fields(`,"symbol":"EURUSD","side":"BUY","amount":"10"`))
	require.NoError(t, err)
	require.Equal(t, int64(10), p.Amount)

	// The cap is inclusive: it exists to keep margin inside numeric(38,10).
	_, err = ParsePlaceOrder(fields(`,"symbol":"EURUSD","side":"BUY","amount":1000000000`))
	require.NoError(t, err)
}

func TestAccountPayloads(t *testing.T) {
	ids := func() string {
		return `{"user_id":"` + uuid.NewV7().String() +
			`","account_id":"` + uuid.NewV7().String() + `"`
	}

	_, err := ParseCreateAccount(json.RawMessage(ids() + `,"balance":-1}`))
	require.Equal(t, CodeValidation, codeOf(t, err),
		"a negative starting balance is not a thing an account can be born with")

	p, err := ParseCreateAccount(json.RawMessage(ids() + `,"balance":"1000.25"}`))
	require.NoError(t, err)
	require.Equal(t, "1000.25", p.Balance.String())

	// A withdrawal is a deposit-shaped command with a negative delta, and it is
	// allowed to take balance and quota negative.
	u, err := ParseUpdateBalance(json.RawMessage(ids() + `,"delta":-500.5}`))
	require.NoError(t, err)
	require.Equal(t, "-500.5", u.Delta.String())

	_, err = ParseDeleteAccount(json.RawMessage(ids() + `}`))
	require.NoError(t, err)

	for _, parse := range []func(json.RawMessage) (any, error){
		func(raw json.RawMessage) (any, error) { return ParseCreateAccount(raw) },
		func(raw json.RawMessage) (any, error) { return ParseUpdateBalance(raw) },
		func(raw json.RawMessage) (any, error) { return ParseDeleteAccount(raw) },
	} {
		_, err := parse(json.RawMessage(`{"account_id":"` + uuid.NewV7().String() + `"}`))
		require.Equal(t, CodeValidation, codeOf(t, err),
			"user_id is required even though we never validate it against the gateway's users table")
	}
}

func TestCloseOrderPayloadIsShared(t *testing.T) {
	raw := json.RawMessage(`{"user_id":"` + uuid.NewV7().String() +
		`","account_id":"` + uuid.NewV7().String() +
		`","close_id":"` + uuid.NewV7().String() +
		`","order_id":"` + uuid.NewV7().String() + `"}`)
	p, err := ParseCloseOrder(raw)
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil(), p.CloseID)

	_, err = ParseCloseOrder(json.RawMessage(`{"user_id":"` + uuid.NewV7().String() +
		`","account_id":"` + uuid.NewV7().String() + `","close_id":"` + uuid.NewV7().String() + `"}`))
	require.Equal(t, CodeValidation, codeOf(t, err),
		"order_id is what the transaction locks on, so a close without it cannot be applied")
}

func TestQuoteBatchParsing(t *testing.T) {
	at := time.Now().UnixNano()

	good, err := ParseQuoteBatch(json.RawMessage(`{"timestamp":` + strconv.FormatInt(at, 10) +
		`,"quotes":[{"symbol":"EURUSD","ask":"1.08512","bid":1.085},{"symbol":"GBPUSD","ask":0.78,"bid":0.77}]}`))
	require.NoError(t, err)
	require.Len(t, good.Quotes, 2)
	for _, q := range good.Quotes {
		require.Equal(t, at, q.Timestamp,
			"prices in one message share the message's timestamp: they are one snapshot")
	}
	require.Equal(t, "1.08512", good.Quotes[0].Ask.String())

	// `qoutes` was the original spec's misspelling. It is not an alias: an
	// unknown field decodes to nothing, so a producer carrying it yields an
	// empty batch and leaves its symbols unpriced.
	misspelled, err := ParseQuoteBatch(json.RawMessage(`{"timestamp":` + strconv.FormatInt(at, 10) +
		`,"qoutes":[{"symbol":"EURUSD","ask":1.085,"bid":1.084}]}`))
	require.NoError(t, err)
	require.Len(t, misspelled.Quotes, 0)

	// Garbage entries are dropped rather than poisoning the cache: a zero price is
	// a fresh-looking quote that would price orders at nothing.
	mixed, err := ParseQuoteBatch(json.RawMessage(`{"timestamp":` + strconv.FormatInt(at, 10) +
		`,"quotes":[{"symbol":"EURUSD","ask":0,"bid":1},{"symbol":"eurusd","ask":1,"bid":1},` +
		`{"symbol":"BTCUSD","ask":"x","bid":1},{"symbol":"US","ask":1,"bid":1},` +
		`{"symbol":"KRMUSD","ask":0.01,"bid":0.02}]}`))
	require.NoError(t, err)
	require.Len(t, mixed.Quotes, 1)
	require.Equal(t, "KRMUSD", mixed.Quotes[0].Symbol)

	_, err = ParseQuoteBatch(json.RawMessage(`{"quotes":[{"symbol":"EURUSD","ask":1,"bid":1}]}`))
	require.Equal(t, CodeValidation, codeOf(t, err))
}

func TestEventMarshal(t *testing.T) {
	accountID := uuid.NewV7()
	c := Command{
		CommandID:   uuid.NewV7(),
		CommandType: PlaceOrder,
		Source:      SourceUser,
	}

	ok := NewEvent(c, accountID, time.Unix(1_700_000_000, 0), NewPlaceOrderData(
		uuid.NewV7(), "EURUSD", SideBuy, 10,
		decimal.RequireFromString("1.08512"), decimal.RequireFromString("1.08512")))
	body := string(ok.Marshal())

	require.Contains(t, body, `"schema_version":1`)
	require.Contains(t, body, `"status":"OK"`)
	require.Contains(t, body, `"margin":"1.0851200000"`,
		"money leaves the service as a string: a JSON float would re-round it on the consumer")
	require.NotContains(t, body, "error_code", "an OK event has nothing to explain")

	rejected := RejectedEvent(c, accountID, time.Unix(1_700_000_000, 0),
		Rejectf(CodeInsufficientQuota, "quota 1 below margin 2"))
	require.Contains(t, string(rejected.Marshal()), `"status":"REJECTED"`)
	require.Contains(t, string(rejected.Marshal()), `"error_code":"INSUFFICIENT_QUOTA"`)

	// An account the payload could not name is answerable: account_id is a string
	// precisely so it can be empty.
	unknown := RejectedEvent(c, uuid.Nil(), time.Unix(1_700_000_000, 0),
		Rejectf(CodeValidation, "amount must be greater than zero"))
	require.Equal(t, "", unknown.AccountID)

	failed := FailedEvent(c, accountID, time.Unix(1_700_000_000, 0), errors.New("connection reset"))
	require.Contains(t, string(failed.Marshal()), `"status":"FAILED"`)
	require.Contains(t, string(failed.Marshal()), `"error_code":"INTERNAL"`)
}

func TestRejectErrorNamesItsCode(t *testing.T) {
	err := Rejectf(CodeNoQuote, "no quote for %s", "EURUSD")
	require.Equal(t, "NO_QUOTE: no quote for EURUSD", err.Error())
	require.True(t, strings.HasPrefix(err.Error(), string(CodeNoQuote)))
}
