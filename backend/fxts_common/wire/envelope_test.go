package wire

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
)

// envelope builds a command message with the given type and payload, as a producer
// that mints its own command_id would write it.
func envelope(commandType, source string, payload string) []byte {
	return []byte(`{"command_id":"` + uuid.NewV7().String() +
		`","command_type":"` + commandType +
		`","source":"` + source +
		`","timestamp":` + strconv.FormatInt(time.Now().UnixNano(), 10) +
		`,"payload":` + payload + `}`)
}

// codeOf reads the business rejection out of a parse error. Every refusal a consumer
// can answer has to carry a code, because that code is what tells a producer whether
// to retry, to answer the caller, or to park the message.
func codeOf(t *testing.T, err error) Code {
	t.Helper()
	require.Error(t, err)
	var r Reject
	require.True(t, errors.As(err, &r), "every parse error carries a code, got %v", err)
	return r.Code
}

// The envelope spec says UNIX_NANO without pinning the JSON type, and producers in
// this family do both. Either form has to read to the same instant.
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
		require.NoError(t, err, raw)
		require.Equal(t, id, c.CommandID)
		require.Equal(t, Nano(at), c.Timestamp)
		require.Equal(t, at, c.Timestamp.Time().UnixNano())
	}
}

func TestEnvelopeRejects(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       Code
	}{
		{"not json", `{`, CodeValidation},
		{"command_id is not a uuid",
			`{"command_id":"nope","command_type":"PLACE_ORDER","source":"USER","timestamp":1,"payload":{}}`,
			CodeValidation},
		{"command_id missing",
			`{"command_type":"PLACE_ORDER","source":"USER","timestamp":1,"payload":{}}`,
			CodeValidation},
		{"timestamp missing",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"USER","payload":{}}`,
			CodeValidation},
		{"timestamp not a number",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"USER","timestamp":"now","payload":{}}`,
			CodeValidation},
		{"timestamp zero",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"USER","timestamp":0,"payload":{}}`,
			CodeValidation},
		{"timestamp negative",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"USER","timestamp":-1,"payload":{}}`,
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
		{"command_type missing",
			`{"command_id":"` + uuid.NewV7().String() + `","source":"USER","timestamp":1,"payload":{}}`,
			CodeUnknownCommand},
		{"payload missing",
			`{"command_id":"` + uuid.NewV7().String() + `","command_type":"PLACE_ORDER","source":"USER","timestamp":1}`,
			CodeValidation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseEnvelope([]byte(tc.body))
			require.Equal(t, tc.want, codeOf(t, err))
		})
	}
}

// A sender newer than the reader is not evidence of a bad client, so the code must
// not be VALIDATION: dead-lettering an unknown command type is what lets a human
// notice the version skew, and calling it a client error teaches the wrong lesson
// downstream.
func TestUnknownCommandIsNotAClientError(t *testing.T) {
	_, err := ParseEnvelope(envelope("MELT_MARKET", SourceUser, `{}`))
	require.Equal(t, CodeUnknownCommand, codeOf(t, err))
}

func TestEnvelopeAcceptsEveryKnownSource(t *testing.T) {
	// The gateway publishes as GATEWAY_USER or GATEWAY_ADMIN and its provisioning
	// script as ACCOUNTCTL. USER is retired but still accepted, because commands
	// already on the wire carry it.
	for _, source := range SourceNames {
		require.True(t, KnownSources[source], source)
		c, err := ParseEnvelope(envelope(string(PlaceOrder), source, `{}`))
		require.NoError(t, err, source)
		require.Equal(t, source, c.Source)
	}

	// The rejection names the whole vocabulary: a caller who guessed a source needs
	// to see the set, not one example.
	_, err := ParseEnvelope(envelope(string(PlaceOrder), "GATEWAY_BOT", `{}`))
	require.Contains(t, err.Error(), strings.Join(SourceNames, " | "))
	require.Equal(t, CodeValidation, codeOf(t, err))
}

func TestEnvelopeAcceptsEveryKnownCommandType(t *testing.T) {
	for _, ct := range CommandTypeNames {
		require.True(t, KnownCommandTypes[ct], ct)
		require.True(t, CommandTypes[string(ct)], ct)
		c, err := ParseEnvelope(envelope(string(ct), SourceUser, `{}`))
		require.NoError(t, err, ct)
		require.Equal(t, ct, c.CommandType)
	}
	require.Len(t, KnownCommandTypes, len(CommandTypeNames))
	require.Len(t, CommandTypes, len(CommandTypeNames))
	require.Len(t, KnownSources, len(SourceNames))
}

// Trades are the commands a reader of fx.trades forwards; account commands are not,
// and this is the question the trade stream asks.
func TestIsTradeSeparatesOrdersFromAccountCommands(t *testing.T) {
	for _, ct := range []CommandType{PlaceOrder, CloseOrder, ForceClose} {
		require.True(t, ct.IsTrade(), ct)
		require.Equal(t, TopicOrders, CommandTopics[ct], ct)
	}
	for _, ct := range []CommandType{CreateAccount, UpdateBalance, DeleteAccount} {
		require.False(t, ct.IsTrade(), ct)
		require.Equal(t, TopicAccounts, CommandTopics[ct], ct)
	}
	require.Equal(t, AllTopics, []string{TopicOrders, TopicAccounts, TopicQuotes, TopicTrades})
}

// The topics are identity rather than configuration, and only fxts_trading
// dead-letters — the spelling of the parking topic belongs to the contract so no
// handler invents its own.
func TestTopicNamesAndDeadLetterSpelling(t *testing.T) {
	require.Equal(t, "fx.orders", TopicOrders)
	require.Equal(t, "fx.accounts", TopicAccounts)
	require.Equal(t, "fx.quotes", TopicQuotes)
	require.Equal(t, "fx.trades", TopicTrades)
	require.Equal(t, "fx.orders.dlq", DLQTopic(TopicOrders))
	require.Equal(t, "fx.quotes.dlq", DLQTopic(TopicQuotes))
	require.Equal(t, ".dlq", DLQSuffix)
}

// A producer that predates schema_version is not a producer speaking a different
// shape, so 0 is accepted. A version nobody has heard of is: its fields mean
// something else, and applying it as data is how a version skew becomes bad state.
func TestSchemaVersionAcceptsZeroAndRejectsUnknown(t *testing.T) {
	c, err := ParseEnvelope([]byte(`{"command_id":"` + uuid.NewV7().String() +
		`","command_type":"PLACE_ORDER","source":"USER","timestamp":1,"payload":{}}`))
	require.NoError(t, err, "absent is 0, and 0 is a producer that predates the field")
	require.Equal(t, 0, c.SchemaVersion)

	c, err = ParseEnvelope([]byte(`{"schema_version":1,"command_id":"` + uuid.NewV7().String() +
		`","command_type":"PLACE_ORDER","source":"USER","timestamp":1,"payload":{}}`))
	require.NoError(t, err)
	require.Equal(t, SchemaVersion, c.SchemaVersion)

	for _, version := range []int{2, 7, -1} {
		_, err := ParseEnvelope([]byte(`{"schema_version":` + strconv.Itoa(version) +
			`,"command_id":"` + uuid.NewV7().String() +
			`","command_type":"PLACE_ORDER","source":"USER","timestamp":1,"payload":{}}`))
		require.ErrorIs(t, err, ErrSchemaVersion, "version %d", version)

		// A version skew is not a business rejection: it must not be answered to the
		// producer as one, and it is what gets a message parked for a human.
		var r Reject
		require.False(t, errors.As(err, &r), "a version skew carries no business code")
		require.Contains(t, err.Error(), strconv.Itoa(version))
		require.Contains(t, err.Error(), strconv.Itoa(SchemaVersion))
	}
}

// NewCommand stamps what a hand-rolled envelope gets wrong: the id, the clock and the
// version. The ids that make a redelivered command idempotent belong in the payload,
// minted by whoever owns the order.
func TestNewCommandStampsTheEnvelope(t *testing.T) {
	before := time.Now()
	c, err := NewCommand(PlaceOrder, SourceGatewayUser, PlaceOrderPayload{
		UserID: uuid.NewV7(), AccountID: uuid.NewV7(), OrderID: uuid.NewV7(),
		Symbol: "EURUSD", Side: SideBuy, Amount: 10,
	})
	require.NoError(t, err)
	require.Equal(t, SchemaVersion, c.SchemaVersion)
	require.Equal(t, PlaceOrder, c.CommandType)
	require.Equal(t, SourceGatewayUser, c.Source)
	require.NotEqual(t, uuid.Nil(), c.CommandID, "the publisher mints its own correlation id")
	require.NotZero(t, c.Timestamp)
	require.WithinDuration(t, before, c.Timestamp.Time(), time.Minute)
	require.NotEmpty(t, c.Payload)

	// What it stamps is what ParseEnvelope reads back — the producer and the consumer
	// cannot drift apart, because they go through the same two functions.
	value, err := c.Marshal()
	require.NoError(t, err)
	back, err := ParseEnvelope(value)
	require.NoError(t, err)
	require.Equal(t, c.CommandID, back.CommandID)
	require.Equal(t, c.CommandType, back.CommandType)
	require.Equal(t, c.Source, back.Source)
	require.Equal(t, c.Timestamp, back.Timestamp)
	require.Equal(t, SchemaVersion, back.SchemaVersion)
	require.Equal(t, c.Payload, back.Payload)
}

func TestNewCommandRefusesAnUndefinedEnvelope(t *testing.T) {
	_, err := NewCommand("MELT_MARKET", SourceUser, struct{}{})
	require.Equal(t, CodeUnknownCommand, codeOf(t, err))

	_, err = NewCommand(PlaceOrder, "BOT", struct{}{})
	require.Equal(t, CodeValidation, codeOf(t, err))
	require.Contains(t, err.Error(), strings.Join(SourceNames, " | "))

	// A payload that cannot be encoded is refused here rather than at Produce time,
	// so no command exists whose payload could not be written.
	_, err = NewCommand(PlaceOrder, SourceUser, func() {})
	require.Equal(t, CodeValidation, codeOf(t, err))
}

// The bytes on the wire are the contract in the only form that matters. This is the
// shape pin rather than a description: five keys plus the payload, the ids as strings,
// the timestamp as a number.
func TestMarshalIsWhatAConsumerParses(t *testing.T) {
	c, err := NewCommand(ForceClose, SourceRiskEngine, CloseOrderPayload{
		AccountID: uuid.NewV7(), CloseID: uuid.NewV7(), OrderID: uuid.NewV7(),
	})
	require.NoError(t, err)

	value, err := c.Marshal()
	require.NoError(t, err)

	var shaped struct {
		SchemaVersion int                        `json:"schema_version"`
		CommandID     string                     `json:"command_id"`
		CommandType   string                     `json:"command_type"`
		Source        string                     `json:"source"`
		Timestamp     int64                      `json:"timestamp"`
		Payload       map[string]json.RawMessage `json:"payload"`
	}
	require.NoError(t, json.Unmarshal(value, &shaped))

	require.Equal(t, SchemaVersion, shaped.SchemaVersion)
	require.Equal(t, string(ForceClose), shaped.CommandType)
	require.Equal(t, SourceRiskEngine, shaped.Source, "an executor honors FORCE_CLOSE only from this source")
	require.Equal(t, c.CommandID.String(), shaped.CommandID)
	require.Positive(t, shaped.Timestamp, "a consumer ages the command against its own max age from this")

	// A close carries no money and no symbol: it names the position it ends. user_id
	// is present even when nothing is known, because the field is required to parse,
	// and the zero value of the struct is what the contract calls UserUnknown.
	require.Len(t, shaped.Payload, 4)
	for _, f := range []string{"user_id", "account_id", "close_id", "order_id"} {
		raw, ok := shaped.Payload[f]
		require.True(t, ok, f+" is required")
		var s string
		require.NoError(t, json.Unmarshal(raw, &s), f+" must be a string, not a nested object")
		_, err := uuid.Parse(s)
		require.NoError(t, err, f+" must parse as a UUID")
	}

	var userField string
	require.NoError(t, json.Unmarshal(shaped.Payload["user_id"], &userField))
	require.Equal(t, UserUnknown.String(), userField,
		"no user is known, and none is claimed")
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

	// The limits are inclusive at the boundary: a command exactly at max age is the
	// one the sender was told it could send.
	require.NoError(t, at(-30*time.Second).CheckAge(30*time.Second, 5*time.Second, now))
	require.NoError(t, at(5*time.Second).CheckAge(30*time.Second, 5*time.Second, now))

	// A rejection says how far off the clocks are, which is the only way a clock
	// disagreement gets found without someone reading logs.
	err := at(-90*time.Second).CheckAge(30*time.Second, 5*time.Second, now)
	require.Contains(t, err.Error(), "1m30s old")
	err = at(20*time.Second).CheckAge(30*time.Second, 5*time.Second, now)
	require.Contains(t, err.Error(), "20s in the future")
}

func TestRejectErrorNamesItsCode(t *testing.T) {
	err := Rejectf(CodeNoQuote, "no quote for %s", "EURUSD")
	require.Equal(t, "NO_QUOTE: no quote for EURUSD", err.Error())
	require.True(t, strings.HasPrefix(err.Error(), string(CodeNoQuote)))

	var r Reject
	require.ErrorAs(t, err, &r)
	require.Equal(t, CodeNoQuote, r.Code)
	require.Equal(t, "no quote for EURUSD", r.Message)
}

// Which refusals leave a position closeable is the difference between retrying a
// stop-out and abandoning it. A stale price is a moment in the market; a code about
// the order is a fact about the book.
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
	require.Len(t, retriable, 5)
	require.Len(t, permanent, 8)
	require.Equal(t, len(allCodes), len(retriable)+len(permanent),
		"every code in the vocabulary is classified one way, deliberately")

	// The two lists together are the vocabulary, with no code in both: a code added
	// here without being classified fails this rather than defaulting quietly.
	seen := map[Code]bool{}
	for _, c := range append(append([]Code{}, retriable...), permanent...) {
		require.False(t, seen[c], "%s classified twice", c)
		seen[c] = true
	}
	for _, c := range allCodes {
		require.True(t, seen[c], "%s is unclassified", c)
	}

	// A code from a newer producer is permanent-by-default, which is the safe
	// direction: it stops a close rather than looping one.
	require.False(t, Code("SOMETHING_NEW").Retriable())
}

// allCodes is the vocabulary the classification test checks against. It is written
// out rather than derived so a code added here without being classified fails.
var allCodes = []Code{
	CodeValidation, CodeUnknownCommand, CodeStaleCommand, CodeFutureTimestamp,
	CodeNoQuote, CodeQuoteStale, CodeInsufficientQuota, CodeAccountNotFound,
	CodeAccountDeleted, CodeAccountHasOrders, CodeOrderNotOpen, CodeOrderConflict,
	CodeInternal,
}

func TestKnownStatuses(t *testing.T) {
	require.True(t, KnownStatuses[StatusOK])
	require.True(t, KnownStatuses[StatusRejected])
	require.True(t, KnownStatuses[StatusFailed])
	require.False(t, KnownStatuses[Status("PENDING")])
	require.False(t, KnownStatuses[""])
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
