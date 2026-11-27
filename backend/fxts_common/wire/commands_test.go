package wire

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// fields builds a payload from a fragment that adds the command's own fields; the
// fragment never carries the closing brace.
func fields(patch string) json.RawMessage {
	prefix := `{"user_id":"` + uuid.NewV7().String() +
		`","account_id":"` + uuid.NewV7().String() +
		`","order_id":"` + uuid.NewV7().String() + `"`
	return json.RawMessage(prefix + patch + `}`)
}

const goodPlaceOrder = `,"symbol":"EURUSD","side":"BUY","amount":10`

// payload turns a fragment into a payload: something that already opens an object is
// a whole payload — a body that names fewer fields than the command needs — and
// anything else is appended to the three ids every order command names.
func payload(patch string) json.RawMessage {
	if strings.HasPrefix(patch, "{") || patch == `"10"` {
		return json.RawMessage(patch)
	}
	return fields(patch)
}

func TestPlaceOrderPayload(t *testing.T) {
	p, err := ParsePlaceOrder(fields(goodPlaceOrder))
	require.NoError(t, err)
	require.Equal(t, "EURUSD", p.Symbol)
	require.Equal(t, SideBuy, p.Side)
	require.Equal(t, int64(10), p.Amount)
	require.NotEqual(t, uuid.Nil(), p.OrderID,
		"order_id is the primary key that makes a redelivered command idempotent")

	for _, tc := range []struct{ name, patch string }{
		{"symbol lowercase", `,"symbol":"eurusd","side":"BUY","amount":10`},
		{"symbol too short", `,"symbol":"EU","side":"BUY","amount":10`},
		{"symbol with digits", `,"symbol":"EURUSD2","side":"BUY","amount":10`},
		{"symbol too long", `,"symbol":"EURUSDXXXYY","side":"BUY","amount":10`},
		{"symbol missing", `,"side":"BUY","amount":10`},
		{"side missing", `,"symbol":"EURUSD","amount":10`},
		{"side neither", `,"symbol":"EURUSD","side":"LONG","amount":10`},
		{"side lowercase", `,"symbol":"EURUSD","side":"buy","amount":10`},
		{"amount zero", `,"symbol":"EURUSD","side":"BUY","amount":0`},
		{"amount negative", `,"symbol":"EURUSD","side":"BUY","amount":-1`},
		{"amount fractional", `,"symbol":"EURUSD","side":"BUY","amount":1.5`},
		{"amount numeric string", `,"symbol":"EURUSD","side":"BUY","amount":"10.5"`},
		{"amount not a number", `,"symbol":"EURUSD","side":"BUY","amount":"ten"`},
		{"amount over the cap", `,"symbol":"EURUSD","side":"BUY","amount":1000000001`},
		{"amount missing", `,"symbol":"EURUSD","side":"BUY"`},
		{"user_id not a uuid", `,"user_id":"nope","symbol":"EURUSD","side":"BUY","amount":10`},
		{"account_id not a uuid", `,"account_id":"nope","symbol":"EURUSD","side":"BUY","amount":10`},
		{"order_id not a uuid", `,"order_id":"nope","symbol":"EURUSD","side":"BUY","amount":10`},
		{"account_id missing", `{"user_id":"` + uuid.NewV7().String() +
			`","order_id":"` + uuid.NewV7().String() + `","symbol":"EURUSD","side":"BUY","amount":10}`},
		{"payload is not an object", `"10"`},
		{"payload is not json", `{`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParsePlaceOrder(payload(tc.patch))
			require.Equal(t, CodeValidation, codeOf(t, err))
		})
	}

	// Quoted and unquoted amounts are the same integer: two parsers that disagree
	// about a valid spelling means one of them refuses a command the other applied.
	for _, raw := range []string{`10`, `"10"`} {
		p, err := ParsePlaceOrder(fields(`,"symbol":"EURUSD","side":"BUY","amount":` + raw))
		require.NoError(t, err, raw)
		require.Equal(t, int64(10), p.Amount, raw)
	}

	// The cap is inclusive: it exists to keep price × amount / Leverage inside
	// numeric(38,10), and a margin that overflows rolls back a whole batch.
	_, err = ParsePlaceOrder(fields(`,"symbol":"EURUSD","side":"BUY","amount":1000000000`))
	require.NoError(t, err)
	p, err = ParsePlaceOrder(fields(`,"symbol":"KRMUSD","side":"SELL","amount":` + strconv.Itoa(MaxAmount)))
	require.NoError(t, err)
	require.Equal(t, int64(MaxAmount), p.Amount)
}

func TestPlaceOrderPayloadRoundTripsThroughItsOwnMarshal(t *testing.T) {
	want := PlaceOrderPayload{
		UserID: uuid.NewV7(), AccountID: uuid.NewV7(), OrderID: uuid.NewV7(),
		Symbol: "GBPUSD", Side: SideSell, Amount: 42,
	}
	raw, err := want.Marshal()
	require.NoError(t, err)

	back, err := ParsePlaceOrder(raw)
	require.NoError(t, err, "the tags a producer writes are the tags a consumer reads")
	require.Equal(t, want, back)

	// The six keys are the whole payload: an extra field would be a field nobody
	// stores, and a missing one is a command the executor cannot apply.
	var shaped map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &shaped))
	require.Len(t, shaped, 6)
	for _, f := range []string{"user_id", "account_id", "order_id", "symbol", "side", "amount"} {
		require.Contains(t, shaped, f)
	}
}

func TestValidSymbolIsTheShapeTheCacheKeysOn(t *testing.T) {
	for _, s := range []string{"EURUSD", "GBPUSD", "USDJPY", "KRMUSD", "AUDNZD", "EURUSDXXX"} {
		require.True(t, ValidSymbol(s), s)
	}
	for _, s := range []string{"", "eurusd", "EU", "EURUSD2", "EUR_USD", "EURUSDXTOO"} {
		require.False(t, ValidSymbol(s), s)
	}
}

// margin = price × amount / Leverage, exactly. Both the executor that locks it and
// the reader that checks it compute it from these three numbers, so a float here
// would let the two disagree by a fraction of a pip.
func TestOpenPriceAndMargin(t *testing.T) {
	q := Quote{
		Symbol:    "EURUSD",
		Ask:       NewAmount(decimal.RequireFromString("1.08512")),
		Bid:       NewAmount(decimal.RequireFromString("1.08500")),
		AskText:   "1.08512",
		BidText:   "1.08500",
		Timestamp: time.Now().UnixNano(),
	}
	buy := PlaceOrderPayload{Side: SideBuy, Amount: 100}
	sell := PlaceOrderPayload{Side: SideSell, Amount: 100}

	require.Equal(t, "1.08512", buy.OpenPrice(q).String())
	require.Equal(t, "1.085", sell.OpenPrice(q).String(),
		"a SELL position is opened at the bid, which is the price the sender transacted against")

	require.Equal(t, "10.8512", buy.Margin(q.Ask.Money).String())
	require.Equal(t, "10.85", sell.Margin(q.Bid.Money).String())

	// The margin an order of the cap size locks is still inside numeric(38,10), which
	// is what MaxAmount exists to guarantee: 1.08512 × 1e9 / 10, exactly.
	require.Equal(t, "108512000", PlaceOrderPayload{Side: SideBuy, Amount: MaxAmount}.
		Margin(q.Ask.Money).String())
}

func TestCloseOrderPayloadIsShared(t *testing.T) {
	raw := json.RawMessage(`{"user_id":"` + uuid.NewV7().String() +
		`","account_id":"` + uuid.NewV7().String() +
		`","close_id":"` + uuid.NewV7().String() +
		`","order_id":"` + uuid.NewV7().String() + `"}`)
	p, err := ParseCloseOrder(raw)
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil(), p.CloseID,
		"close_id is what the executor deduplicates on, so a redelivered close changes nothing twice")

	back, err := p.Marshal()
	require.NoError(t, err)
	again, err := ParseCloseOrder(back)
	require.NoError(t, err)
	require.Equal(t, p, again)

	for _, tc := range []struct{ name, body string }{
		{"order_id missing", `{"user_id":"` + uuid.NewV7().String() +
			`","account_id":"` + uuid.NewV7().String() + `","close_id":"` + uuid.NewV7().String() + `"}`},
		{"close_id missing", `{"user_id":"` + uuid.NewV7().String() +
			`","account_id":"` + uuid.NewV7().String() + `","order_id":"` + uuid.NewV7().String() + `"}`},
		{"account_id missing", `{"user_id":"` + uuid.NewV7().String() +
			`","close_id":"` + uuid.NewV7().String() + `","order_id":"` + uuid.NewV7().String() + `"}`},
		{"user_id missing", `{"account_id":"` + uuid.NewV7().String() +
			`","close_id":"` + uuid.NewV7().String() + `","order_id":"` + uuid.NewV7().String() + `"}`},
		{"not json", `{`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseCloseOrder(json.RawMessage(tc.body))
			require.Equal(t, CodeValidation, codeOf(t, err))
		})
	}

	// A close that knows no user is well-formed: closes has no user_id column, and a
	// service that decides a liquidation does not know who owns the account. The
	// name is the contract's, so the spelling a publisher uses and the value this
	// parser accepts are the same constant rather than a coincidence.
	noUser, err := ParseCloseOrder(json.RawMessage(`{"user_id":"` + UserUnknown.String() +
		`","account_id":"` + uuid.NewV7().String() +
		`","close_id":"` + uuid.NewV7().String() +
		`","order_id":"` + uuid.NewV7().String() + `"}`))
	require.NoError(t, err)
	require.Equal(t, UserUnknown, noUser.UserID)
	require.Equal(t, uuid.Nil(), UserUnknown,
		"the all-zeroes UUID, which is the family's spelling of no owner; a fabricated id would claim a binding nobody read")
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
	require.Equal(t, "1000.2500000000", Text(p.Balance.Money),
		"a created account seeds quota as well, and both leave at the contract's scale")

	p, err = ParseCreateAccount(json.RawMessage(ids() + `,"balance":1000}`))
	require.NoError(t, err, "a bare number is a shape a producer in this family sends")
	require.True(t, p.Balance.Equal(FromInt(1000)))

	p, err = ParseCreateAccount(json.RawMessage(ids() + `,"balance":0}`))
	require.NoError(t, err, "zero is a value, not an absent balance")
	require.True(t, p.Balance.IsZero())

	_, err = ParseCreateAccount(json.RawMessage(ids() + `,"balance":"abc"}`))
	require.Equal(t, CodeValidation, codeOf(t, err))
	_, err = ParseCreateAccount(json.RawMessage(ids() + `}`))
	require.Equal(t, CodeValidation, codeOf(t, err), "balance is required")
	_, err = ParseCreateAccount(json.RawMessage(ids() + `,"balance":null}`))
	require.Equal(t, CodeValidation, codeOf(t, err), "null is not a starting balance")

	// A withdrawal is a deposit-shaped command with a negative delta, and it is
	// allowed to take balance and quota negative.
	u, err := ParseUpdateBalance(json.RawMessage(ids() + `,"delta":-500.5}`))
	require.NoError(t, err)
	require.Equal(t, "-500.5", u.Delta.String())

	u, err = ParseUpdateBalance(json.RawMessage(ids() + `,"delta":"-0.0000000001"}`))
	require.NoError(t, err)
	require.Equal(t, "-0.0000000001", u.Delta.String(), "the smallest change the column can hold")

	_, err = ParseUpdateBalance(json.RawMessage(ids() + `,"delta":"x"}`))
	require.Equal(t, CodeValidation, codeOf(t, err))

	d, err := ParseDeleteAccount(json.RawMessage(ids() + `}`))
	require.NoError(t, err)
	require.NotEqual(t, uuid.Nil(), d.UserID,
		"a delete carries no reason, only the two ids — and both are named")

	// An account event's payload is answerable only against a named account.
	_, err = ParseDeleteAccount(json.RawMessage(`{"user_id":"` + uuid.NewV7().String() + `"}`))
	require.Equal(t, CodeValidation, codeOf(t, err))

	// user_id is required even though it is never validated against a users table: it
	// is the attribution the gateway's audit trail and the closes CHECK both name.
	for _, parse := range []func(json.RawMessage) (any, error){
		func(raw json.RawMessage) (any, error) { return ParseCreateAccount(raw) },
		func(raw json.RawMessage) (any, error) { return ParseUpdateBalance(raw) },
		func(raw json.RawMessage) (any, error) { return ParseDeleteAccount(raw) },
		func(raw json.RawMessage) (any, error) { return ParsePlaceOrder(raw) },
		func(raw json.RawMessage) (any, error) { return ParseCloseOrder(raw) },
	} {
		_, err := parse(json.RawMessage(`{"account_id":"` + uuid.NewV7().String() + `"}`))
		require.Equal(t, CodeValidation, codeOf(t, err),
			"user_id is required on every payload, even where nothing validates it")
	}
}

func TestUpdateBalanceAndCreateAccountRoundTrip(t *testing.T) {
	accountID, userID := uuid.NewV7(), uuid.NewV7()

	created := CreateAccountPayload{UserID: userID, AccountID: accountID,
		Balance: NewAmount(decimal.RequireFromString("1000.25"))}
	raw, err := created.Marshal()
	require.NoError(t, err)
	back, err := ParseCreateAccount(raw)
	require.NoError(t, err)
	require.Equal(t, created, back)

	var shaped map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &shaped))
	require.JSONEq(t, `"1000.2500000000"`, string(shaped["balance"]),
		"money leaves as the fixed-scale string: a JSON float would re-round it on the consumer")
	require.Len(t, shaped, 3)

	updated := UpdateBalancePayload{UserID: userID, AccountID: accountID,
		Delta: NewAmount(decimal.RequireFromString("-500.5"))}
	raw, err = updated.Marshal()
	require.NoError(t, err)
	backBalance, err := ParseUpdateBalance(raw)
	require.NoError(t, err)
	require.Equal(t, updated, backBalance)
	require.JSONEq(t, `"-500.5000000000"`, string(mustField(t, raw, "delta")))

	deleted := DeleteAccountPayload{UserID: userID, AccountID: accountID}
	raw, err = deleted.Marshal()
	require.NoError(t, err)
	require.JSONEq(t, `{"user_id":"`+userID.String()+`","account_id":"`+accountID.String()+`"}`,
		string(raw), "an account command carries nothing besides the two ids it names")
	again, err := ParseDeleteAccount(raw)
	require.NoError(t, err)
	require.Equal(t, deleted, again)
}

func mustField(t *testing.T, raw json.RawMessage, field string) json.RawMessage {
	t.Helper()
	var shaped map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(raw, &shaped))
	value, ok := shaped[field]
	require.True(t, ok, field+" is required")
	return value
}

// ParsePayload is the dispatch a consumer that reads envelopes needs before it can
// apply anything, and refusing an unknown type here is what keeps a version skew from
// being applied as data.
func TestParsePayloadDispatchesOnCommandType(t *testing.T) {
	accountID, userID := uuid.NewV7(), uuid.NewV7()

	cases := []struct {
		commandType CommandType
		payload     any
		target      any
	}{
		{PlaceOrder, PlaceOrderPayload{UserID: userID, AccountID: accountID, OrderID: uuid.NewV7(),
			Symbol: "EURUSD", Side: SideBuy, Amount: 10}, PlaceOrderPayload{}},
		{CloseOrder, CloseOrderPayload{UserID: userID, AccountID: accountID,
			CloseID: uuid.NewV7(), OrderID: uuid.NewV7()}, CloseOrderPayload{}},
		{ForceClose, CloseOrderPayload{AccountID: accountID,
			CloseID: uuid.NewV7(), OrderID: uuid.NewV7()}, CloseOrderPayload{}},
		{CreateAccount, CreateAccountPayload{UserID: userID, AccountID: accountID,
			Balance: NewAmount(FromInt(1000))}, CreateAccountPayload{}},
		{UpdateBalance, UpdateBalancePayload{UserID: userID, AccountID: accountID,
			Delta: NewAmount(FromInt(-500))}, UpdateBalancePayload{}},
		{DeleteAccount, DeleteAccountPayload{UserID: userID, AccountID: accountID},
			DeleteAccountPayload{}},
	}

	for _, tc := range cases {
		c, err := NewCommand(tc.commandType, SourceGatewayAdmin, tc.payload)
		require.NoError(t, err, tc.commandType)

		got, err := ParsePayload(c)
		require.NoError(t, err, tc.commandType)
		require.IsType(t, tc.target, got, tc.commandType)
		require.Equal(t, tc.payload, got, tc.commandType)
	}

	// A command whose type the parser does not know is refused rather than applied as
	// a payload guessed from its shape.
	c := Command{CommandType: CommandType("MIGRATE_ACCOUNT"), Payload: json.RawMessage(`{}`)}
	_, err := ParsePayload(c)
	require.Equal(t, CodeUnknownCommand, codeOf(t, err))
}

// A close on fx.accounts and an account command on fx.orders are both producers
// publishing somewhere they do not own; this is the question an executor asks before
// it decides whether it owes the sender an answer.
func TestCommandTopicsAreWhereEachCommandBelongs(t *testing.T) {
	for ct, topic := range CommandTopics {
		require.Contains(t, AllTopics, topic, ct)
		require.True(t, KnownCommandTypes[ct], ct)
	}
	require.Len(t, CommandTopics, len(CommandTypeNames))
}
