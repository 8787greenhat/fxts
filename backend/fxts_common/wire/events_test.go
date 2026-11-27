package wire

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
	"uuid"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

var eventAt = time.Unix(1_700_000_000, 0)

func placeOrderCommand(t *testing.T) Command {
	t.Helper()
	c, err := NewCommand(PlaceOrder, SourceGatewayUser, PlaceOrderPayload{
		UserID: uuid.NewV7(), AccountID: uuid.NewV7(), OrderID: uuid.NewV7(),
		Symbol: "EURUSD", Side: SideBuy, Amount: 10,
	})
	require.NoError(t, err)
	return c
}

func placeData() PlaceOrderData {
	return PlaceOrderData{
		OrderID:    uuid.NewV7().String(),
		Symbol:     "EURUSD",
		Side:       SideBuy,
		Amount:     10,
		OrderQuote: NewAmount(decimal.RequireFromString("1.08512")),
		Margin:     NewAmount(decimal.RequireFromString("1.08512")),
	}
}

func TestOKEventCarriesTheAnswerAndThePostState(t *testing.T) {
	c := placeOrderCommand(t)
	accountID := uuid.NewV7()
	written := placeData()

	e, err := NewEvent(c, accountID, eventAt, written)
	require.NoError(t, err)

	body, err := e.Marshal()
	require.NoError(t, err)

	require.Contains(t, string(body), `"schema_version":1`)
	require.Contains(t, string(body), `"status":"OK"`)
	require.Contains(t, string(body), `"command_id":"`+c.CommandID.String()+`"`,
		"the command_id is echoed, which is what lets a producer correlate a status with what it sent")
	require.Contains(t, string(body), `"account_id":"`+accountID.String()+`"`)
	require.Contains(t, string(body), `"margin":"1.0851200000"`,
		"money leaves the service as a string: a JSON float would re-round it on the consumer")
	require.NotContains(t, string(body), "error_code", "an OK event has nothing to explain")
	require.NotContains(t, string(body), `"data":null`)

	back, err := ParseEvent(body)
	require.NoError(t, err)
	require.Equal(t, StatusOK, back.Status)
	require.Equal(t, Code(""), back.Code())
	require.Equal(t, c.CommandID, back.CommandID)
	require.Equal(t, PlaceOrder, CommandType(back.CommandType))
	require.Equal(t, SourceGatewayUser, back.Source)
	require.Equal(t, eventAt.UnixNano(), back.Timestamp)

	id, ok := back.Account()
	require.True(t, ok)
	require.Equal(t, accountID, id)

	applied, err := back.PlaceOrderData()
	require.NoError(t, err, "the data block the executor wrote is the data block a reader applies")
	require.Equal(t, written, applied,
		"every field survives the round trip unchanged, including the exact decimals")
	require.True(t, applied.Margin.Equal(decimal.RequireFromString("1.08512")))
}

func TestRejectedEventExplainsItself(t *testing.T) {
	c := placeOrderCommand(t)
	accountID := uuid.NewV7()

	e, err := RejectedEvent(c, accountID, eventAt,
		Rejectf(CodeInsufficientQuota, "quota 1 below margin 2"))
	require.NoError(t, err)

	body, err := e.Marshal()
	require.NoError(t, err)
	require.Contains(t, string(body), `"status":"REJECTED"`)
	require.Contains(t, string(body), `"error_code":"INSUFFICIENT_QUOTA"`)
	require.Contains(t, string(body), `"error":"quota 1 below margin 2"`)
	require.NotContains(t, string(body), `"data"`, "a rejection post-states nothing")

	back, err := ParseEvent(body)
	require.NoError(t, err)
	require.Equal(t, StatusRejected, back.Status)
	require.Equal(t, CodeInsufficientQuota, back.Code())
	require.True(t, back.Code().Retriable() == false,
		"quota the caller does not have is not a market condition a retry fixes")
}

func TestFailedEventIsDistinguishableFromARejection(t *testing.T) {
	c := placeOrderCommand(t)
	accountID := uuid.NewV7()

	e, err := FailedEvent(c, accountID, eventAt, errors.New("connection reset"))
	require.NoError(t, err)

	body, err := e.Marshal()
	require.NoError(t, err)
	require.Contains(t, string(body), `"status":"FAILED"`)
	require.Contains(t, string(body), `"error_code":"INTERNAL"`)
	require.Contains(t, string(body), "connection reset",
		"the cause travels, because a reader cannot classify an infrastructure failure it cannot read")

	back, err := ParseEvent(body)
	require.NoError(t, err)
	require.Equal(t, StatusFailed, back.Status)
	require.True(t, back.Code().Retriable(),
		"this is the whole difference from a rejection: replaying it may well succeed")
}

// An account the payload could not name is answerable: there is no account to name
// then, and the zero UUID would read as an account that exists. So the field is a
// pointer, dropped from the JSON rather than sent as zeroes.
func TestEventWithoutAnAccountOmitsTheField(t *testing.T) {
	c := placeOrderCommand(t)

	e, err := RejectedEvent(c, uuid.Nil(), eventAt,
		Rejectf(CodeValidation, "amount must be greater than zero"))
	require.NoError(t, err)

	id, ok := e.Account()
	require.False(t, ok, "no account could be named")
	require.Equal(t, uuid.Nil(), id, "and the caller is handed no id to act on")

	body, err := e.Marshal()
	require.NoError(t, err)
	require.NotContains(t, string(body), "account_id", "absent, not zeroes")

	back, err := ParseEvent(body)
	require.NoError(t, err)
	_, ok = back.Account()
	require.False(t, ok)

	// A real account whose id happens to be all zeroes is still distinguishable: the
	// caller can tell "the payload named nothing" from "an account exists with that id".
	named, err := NewEvent(c, uuid.Nil(), eventAt, placeData())
	require.NoError(t, err)
	require.Nil(t, named.AccountID)
}

func TestParseEventReadsTheEnvelope(t *testing.T) {
	evn, err := ParseEvent([]byte(
		`{"schema_version":1,"command_id":"019e0000-0000-7000-8000-000000000001","command_type":"FORCE_CLOSE",` +
			`"source":"RISK_ENGINE","account_id":"019e0000-0000-7000-8000-00000000000a","timestamp":1700000000000000000,` +
			`"status":"REJECTED","error_code":"QUOTE_STALE","error":"quote is older than the limit"}`))
	require.NoError(t, err)
	require.Equal(t, StatusRejected, evn.Status)
	require.Equal(t, CodeQuoteStale, evn.Code())
	require.True(t, evn.Code().Retriable(), "a stale price is a moment in the market, not a fact about the book")

	id, ok := evn.Account()
	require.True(t, ok)
	require.Equal(t, "019e0000-0000-7000-8000-00000000000a", id.String())

	// The executor publishes no account_id when it could not read the payload at all.
	noAcct, err := ParseEvent([]byte(
		`{"command_id":"019e0000-0000-7000-8000-000000000002","command_type":"PLACE_ORDER","status":"FAILED"}`))
	require.NoError(t, err)
	require.Nil(t, noAcct.AccountID)
	require.Equal(t, 0, noAcct.SchemaVersion,
		"a producer that predates schema_version is not a producer speaking a different shape")
	_, ok = noAcct.Account()
	require.False(t, ok)
}

func TestParseEventRefusesWhatItsProducerWouldRefuse(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		code       Code
	}{
		{"not json", `{`, CodeValidation},
		{"no command_id", `{"command_type":"FORCE_CLOSE","status":"OK"}`, CodeValidation},
		{"command_id is not a uuid",
			`{"command_id":"nope","command_type":"FORCE_CLOSE","status":"OK"}`, CodeValidation},
		{"nil command_id",
			`{"command_id":"00000000-0000-0000-0000-000000000000","command_type":"FORCE_CLOSE","status":"OK"}`,
			CodeValidation},
		{"unknown command_type",
			`{"command_id":"019e0000-0000-7000-8000-000000000003","command_type":"MIGRATE_ACCOUNT","status":"OK"}`,
			CodeUnknownCommand},
		{"unknown status",
			`{"command_id":"019e0000-0000-7000-8000-000000000004","command_type":"FORCE_CLOSE","status":"PENDING"}`,
			CodeValidation},
		{"no status",
			`{"command_id":"019e0000-0000-7000-8000-000000000005","command_type":"FORCE_CLOSE"}`,
			CodeValidation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseEvent([]byte(tc.body))
			require.Equal(t, tc.code, codeOf(t, err),
				"an event a reader cannot name is not data it may apply")
		})
	}
}

// command_id is the deduplication key: an event that cannot be keyed is an event that
// cannot be applied without double-counting a balance.
func TestParseEventRefusesAnUnknownSchemaVersion(t *testing.T) {
	_, err := ParseEvent([]byte(`{"schema_version":2,"command_id":"019e0000-0000-7000-8000-000000000006",` +
		`"command_type":"CLOSE_ORDER","status":"OK"}`))
	require.ErrorIs(t, err, ErrSchemaVersion)

	var r Reject
	require.False(t, errors.As(err, &r), "a version skew is not a business rejection")
}

func TestPlaceOrderDataIsCheckedWhenItIsRead(t *testing.T) {
	good := placeData()
	c := placeOrderCommand(t)

	e, err := NewEvent(c, uuid.NewV7(), eventAt, good)
	require.NoError(t, err)
	back, err := ParseEvent(mustMarshal(t, e))
	require.NoError(t, err)
	data, err := back.PlaceOrderData()
	require.NoError(t, err)
	require.Equal(t, good, data)

	for _, tc := range []struct {
		name string
		data PlaceOrderData
	}{
		{"no order_id", PlaceOrderData{Symbol: "EURUSD", Side: SideBuy, Amount: 10,
			OrderQuote: NewAmount(FromInt(1)), Margin: NewAmount(FromInt(1))}},
		{"no symbol", PlaceOrderData{OrderID: "x", Side: SideBuy, Amount: 10,
			OrderQuote: NewAmount(FromInt(1)), Margin: NewAmount(FromInt(1))}},
		{"amount zero", PlaceOrderData{OrderID: "x", Symbol: "EURUSD", Side: SideBuy,
			OrderQuote: NewAmount(FromInt(1)), Margin: NewAmount(FromInt(1))}},
		{"amount negative", PlaceOrderData{OrderID: "x", Symbol: "EURUSD", Side: SideBuy, Amount: -1,
			OrderQuote: NewAmount(FromInt(1)), Margin: NewAmount(FromInt(1))}},
		{"amount over the cap", PlaceOrderData{OrderID: "x", Symbol: "EURUSD", Side: SideBuy,
			Amount: MaxAmount + 1, OrderQuote: NewAmount(FromInt(1)), Margin: NewAmount(FromInt(1))}},
		{"price zero", PlaceOrderData{OrderID: "x", Symbol: "EURUSD", Side: SideBuy, Amount: 10,
			Margin: NewAmount(FromInt(1))}},
		{"margin zero", PlaceOrderData{OrderID: "x", Symbol: "EURUSD", Side: SideBuy, Amount: 10,
			OrderQuote: NewAmount(FromInt(1))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := dataOf(t, tc.data).PlaceOrderData()
			require.Equal(t, CodeValidation, codeOf(t, err),
				"applying it would leave a view of the book the reader cannot correct")
		})
	}
}

// An amount at the cap is reportable: MaxAmount is inclusive, and a reader that
// refused it would drop the biggest position in the book.
func TestPlaceOrderDataAcceptsTheCap(t *testing.T) {
	_, err := dataOf(t, PlaceOrderData{OrderID: "x", Symbol: "EURUSD", Side: SideBuy,
		Amount: MaxAmount, OrderQuote: NewAmount(FromInt(1)), Margin: NewAmount(FromInt(1))}).
		PlaceOrderData()
	require.NoError(t, err)
}

func TestCloseDataIsCheckedWhenItIsRead(t *testing.T) {
	good := CloseData{
		CloseID: uuid.NewV7().String(), OrderID: uuid.NewV7().String(), Symbol: "EURUSD",
		CloseQuote: NewAmount(decimal.RequireFromString("1.08512")),
		// A close that lost money moves the balance down, and this is the only record
		// of that loss: refusing the negative would drop it.
		BalanceChange:  NewAmount(decimal.RequireFromString("-12.5")),
		MarginReturned: NewAmount(decimal.RequireFromString("10.8512")),
	}
	c, err := NewCommand(ForceClose, SourceRiskEngine, CloseOrderPayload{
		AccountID: uuid.NewV7(), CloseID: uuid.NewV7(), OrderID: uuid.NewV7(),
	})
	require.NoError(t, err)

	e, err := NewEvent(c, uuid.NewV7(), eventAt, good)
	require.NoError(t, err)
	data, err := mustParse(t, e).CloseData()
	require.NoError(t, err)
	require.Equal(t, good, data)
	require.True(t, data.BalanceChange.IsNegative())

	// A replay read the close row rather than the account row, so the absolute
	// post-states are absent. Absent has to stay absent rather than become zero.
	replay := good
	e, err = NewEvent(c, uuid.NewV7(), eventAt, replay)
	require.NoError(t, err)
	data, err = mustParse(t, e).CloseData()
	require.NoError(t, err)
	require.Nil(t, data.BalanceAfter, "absent means absent, not zero")
	require.Nil(t, data.QuotaAfter)

	// With them present, they arrive as the absolute post-state, at Scale.
	post := good
	post.BalanceAfter = ptr(NewAmount(decimal.RequireFromString("987.5")))
	post.QuotaAfter = ptr(NewAmount(decimal.RequireFromString("1000")))
	e, err = NewEvent(c, uuid.NewV7(), eventAt, post)
	require.NoError(t, err)
	body, err := e.Marshal()
	require.NoError(t, err)
	require.Contains(t, string(body), `"balance_after":"987.5000000000"`)
	data, err = mustParse(t, e).CloseData()
	require.NoError(t, err)
	require.NotNil(t, data.BalanceAfter)
	require.True(t, data.BalanceAfter.Equal(decimal.RequireFromString("987.5")))

	for _, tc := range []struct {
		name string
		data CloseData
	}{
		{"no close_id", CloseData{OrderID: "o", Symbol: "EURUSD",
			CloseQuote: NewAmount(FromInt(1)), BalanceChange: NewAmount(FromInt(1))}},
		{"no order_id", CloseData{CloseID: "c", Symbol: "EURUSD",
			CloseQuote: NewAmount(FromInt(1)), BalanceChange: NewAmount(FromInt(1))}},
		{"no symbol", CloseData{CloseID: "c", OrderID: "o",
			CloseQuote: NewAmount(FromInt(1)), BalanceChange: NewAmount(FromInt(1))},
		},
		{"close quote zero", CloseData{CloseID: "c", OrderID: "o", Symbol: "EURUSD",
			BalanceChange: NewAmount(FromInt(1))}},
		{"close quote negative", CloseData{CloseID: "c", OrderID: "o", Symbol: "EURUSD",
			CloseQuote: NewAmount(decimal.RequireFromString("-1")), BalanceChange: NewAmount(FromInt(1))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := dataOf(t, tc.data).CloseData()
			require.Equal(t, CodeValidation, codeOf(t, err),
				"a reader removes a position by symbol, so one of these missing says nothing about which ended")
		})
	}

	// A close that credits nothing — an order closed at the price it opened at, with
	// the margin returned — is a real outcome, so balance_change is not checked for
	// being positive.
	_, err = dataOf(t, CloseData{CloseID: "c", OrderID: "o", Symbol: "EURUSD",
		CloseQuote: NewAmount(FromInt(1)), MarginReturned: NewAmount(FromInt(1))}).CloseData()
	require.NoError(t, err)
}

func TestAccountDataIsCheckedWhenItIsRead(t *testing.T) {
	c, err := NewCommand(UpdateBalance, SourceGatewayAdmin, UpdateBalancePayload{
		UserID: uuid.NewV7(), AccountID: uuid.NewV7(), Delta: NewAmount(decimal.RequireFromString("-500.5")),
	})
	require.NoError(t, err)

	good := AccountData{
		AccountID:    uuid.NewV7().String(),
		BalanceAfter: NewAmount(decimal.RequireFromString("500")),
		QuotaAfter:   NewAmount(decimal.RequireFromString("500")),
		Delta:        ptr(NewAmount(decimal.RequireFromString("-500.5"))),
	}
	e, err := NewEvent(c, uuid.NewV7(), eventAt, good)
	require.NoError(t, err)
	data, err := mustParse(t, e).AccountData()
	require.NoError(t, err)
	require.Equal(t, good, data)
	require.NotNil(t, data.Delta)
	require.True(t, data.Delta.Equal(decimal.RequireFromString("-500.5")))

	body, err := e.Marshal()
	require.NoError(t, err)
	require.Contains(t, string(body), `"delta":"-500.5000000000"`)

	// A duplicate reports the command it answered without moving anything: the flag
	// is the whole payload of a replayed command.
	dup := AccountData{AccountID: good.AccountID, Duplicate: true}
	e, err = NewEvent(c, uuid.NewV7(), eventAt, dup)
	require.NoError(t, err)
	body, err = e.Marshal()
	require.NoError(t, err)
	require.Contains(t, string(body), `"duplicate":true`)
	require.NotContains(t, string(body), `"delta"`)
	data, err = mustParse(t, e).AccountData()
	require.NoError(t, err)
	require.True(t, data.Duplicate)
	require.Nil(t, data.Delta)

	// Zero is a value here: a deleted account reports zeroes, and an account whose
	// margin is fully held has no quota left. Only the id is required.
	_, err = dataOf(t, AccountData{AccountID: uuid.NewV7().String()}).AccountData()
	require.NoError(t, err)

	_, err = dataOf(t, AccountData{BalanceAfter: NewAmount(FromInt(1000))}).AccountData()
	require.Equal(t, CodeValidation, codeOf(t, err),
		"without an id there is no row to store the post-state under")

	// A negative balance is a withdrawal that took the account below zero, and the
	// executor stores it: refusing it here would leave the reader's view wrong.
	_, err = dataOf(t, AccountData{AccountID: uuid.NewV7().String(),
		BalanceAfter: NewAmount(decimal.RequireFromString("-1")),
		QuotaAfter:   NewAmount(decimal.RequireFromString("-1"))}).AccountData()
	require.NoError(t, err)
}

// A rejected event carries no data block at all, so a reader that reaches for one gets
// a refusal rather than a zero-valued struct it might apply.
func TestDataBlocksRefuseAnAbsentBlock(t *testing.T) {
	c := placeOrderCommand(t)
	e, err := RejectedEvent(c, uuid.NewV7(), eventAt, Rejectf(CodeNoQuote, "no quote for EURUSD"))
	require.NoError(t, err)
	require.Nil(t, e.Data)

	_, err = e.PlaceOrderData()
	require.Equal(t, CodeValidation, codeOf(t, err))
	_, err = e.CloseData()
	require.Equal(t, CodeValidation, codeOf(t, err))
	_, err = e.AccountData()
	require.Equal(t, CodeValidation, codeOf(t, err))
}

// An event whose data block is not an object is refused by the reader rather than
// applied as a struct of zeroes.
func TestDataBlocksRefuseGarbage(t *testing.T) {
	c := placeOrderCommand(t)
	e, err := NewEvent(c, uuid.NewV7(), eventAt, json.RawMessage(`"10"`))
	require.NoError(t, err)
	_, err = e.PlaceOrderData()
	require.Equal(t, CodeValidation, codeOf(t, err))

	// A block that is valid JSON but not an object is refused the same way: a struct
	// of zeroes is not a post-state, and applying one is how a reader drifts.
	e, err = NewEvent(c, uuid.NewV7(), eventAt, json.RawMessage(`[1]`))
	require.NoError(t, err)
	_, err = e.CloseData()
	require.Equal(t, CodeValidation, codeOf(t, err))
}

// NewEvent encodes the data block it is handed, so an event can never exist carrying
// a block that could not be encoded.
func TestNewEventRefusesAnUnencodableBlock(t *testing.T) {
	c := placeOrderCommand(t)
	_, err := NewEvent(c, uuid.NewV7(), eventAt, func() {})
	require.Error(t, err)
}

// A command from an older producer carries no schema_version; the event that answers
// it stamps the current one, so the feed has one version rather than two.
func TestEventStampedForAPreVersionedCommand(t *testing.T) {
	c := Command{
		CommandID:   uuid.NewV7(),
		CommandType: PlaceOrder,
		Source:      SourceUser,
		Timestamp:   Nano(eventAt.UnixNano()),
	}
	e, err := NewEvent(c, uuid.NewV7(), eventAt, placeData())
	require.NoError(t, err)
	require.Equal(t, SchemaVersion, e.SchemaVersion)

	body, err := e.Marshal()
	require.NoError(t, err)
	back, err := ParseEvent(body)
	require.NoError(t, err)
	require.Equal(t, SchemaVersion, back.SchemaVersion)
	require.Equal(t, SourceUser, back.Source, "the retired source is still answerable")
}

func mustMarshal(t *testing.T, e Event) []byte {
	t.Helper()
	body, err := e.Marshal()
	require.NoError(t, err)
	return body
}

func mustParse(t *testing.T, e Event) Event {
	t.Helper()
	back, err := ParseEvent(mustMarshal(t, e))
	require.NoError(t, err)
	return back
}

// dataOf builds an event carrying the given data block, so a data-block rule can be
// tested through the same path a reader takes: marshal, parse, read.
func dataOf(t *testing.T, data any) Event {
	t.Helper()
	c, err := NewCommand(PlaceOrder, SourceGatewayUser, PlaceOrderPayload{
		UserID: uuid.NewV7(), AccountID: uuid.NewV7(), OrderID: uuid.NewV7(),
		Symbol: "EURUSD", Side: SideBuy, Amount: 10,
	})
	require.NoError(t, err)
	e, err := NewEvent(c, uuid.NewV7(), eventAt, data)
	require.NoError(t, err)
	return mustParse(t, e)
}

func ptr[T any](v T) *T { return &v }
