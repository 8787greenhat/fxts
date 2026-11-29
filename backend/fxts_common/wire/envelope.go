package wire

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"uuid"
)

// The topics this family publishes to and consumes from. They are identity, not
// configuration: the names say who owns what, and a one-shot in the deploy stack
// creates them (docs/adr/fxts_common/0003).
//
// A service still takes its topic names from its own environment. The constants are
// the defaults it falls back to, and for a service that only consumes —
// fxts_gateway reads fx.trades and fx.quotes — the environment is what names them,
// because a gateway pointed at another service's namespace streams a book that is
// silently partial.
const (
	TopicOrders   = "fx.orders"
	TopicAccounts = "fx.accounts"
	TopicQuotes   = "fx.quotes"
	TopicTrades   = "fx.trades"
)

// AllTopics is every topic in the contract, in the order docs/fxts_common/MESSAGES.md lists
// them: two command topics trading executes, one price feed, one event feed.
var AllTopics = []string{TopicOrders, TopicAccounts, TopicQuotes, TopicTrades}

// DLQSuffix names the topic a poison message is parked on: the dead-letter topic
// for fx.orders is fx.orders.dlq. Only fxts_trading dead-letters, so only its
// compose creates these, and a service that published to one would be creating a
// topic it does not own.
const DLQSuffix = ".dlq"

// DLQTopic returns the dead-letter topic for a command or feed topic. It is here so
// the spelling is one place rather than wherever a handler decides to park garbage.
func DLQTopic(topic string) string { return topic + DLQSuffix }

// CommandType is the command_type field of a Command Envelope.
type CommandType string

// The commands the contract defines. The two order commands arrive on fx.orders,
// the three account commands on fx.accounts, and trading publishes an event for
// every one of them on fx.trades.
//
// FORCE_CLOSE is the one a risk service publishes: it is a close with the same
// payload and the same semantics as CLOSE_ORDER, and only the source is allowed to
// differ.
const (
	PlaceOrder    CommandType = "PLACE_ORDER"
	CloseOrder    CommandType = "CLOSE_ORDER"
	ForceClose    CommandType = "FORCE_CLOSE"
	CreateAccount CommandType = "CREATE_ACCOUNT"
	UpdateBalance CommandType = "UPDATE_BALANCE"
	DeleteAccount CommandType = "DELETE_ACCOUNT"
)

// CommandTopics is where each command type belongs. A command on the wrong topic is
// not a command the executor owes anyone an answer to: it is a producer that
// published somewhere it does not own.
var CommandTopics = map[CommandType]string{
	PlaceOrder:    TopicOrders,
	CloseOrder:    TopicOrders,
	ForceClose:    TopicOrders,
	CreateAccount: TopicAccounts,
	UpdateBalance: TopicAccounts,
	DeleteAccount: TopicAccounts,
}

// IsTrade reports whether a command type moves an order rather than an account.
// The trade stream forwards trades and not account commands, and this is the
// question it is asking.
func (t CommandType) IsTrade() bool { return t == PlaceOrder || t == CloseOrder || t == ForceClose }

// KnownCommandTypes is every command_type the contract defines. Anything else is a
// version skew or a typo, and its payload is not something a consumer can apply:
// trading dead-letters it rather than broadcasting a rejection, and a reader of
// fx.trades refuses the event rather than applying data it cannot name.
var KnownCommandTypes = map[CommandType]bool{
	PlaceOrder:    true,
	CloseOrder:    true,
	ForceClose:    true,
	CreateAccount: true,
	UpdateBalance: true,
	DeleteAccount: true,
}

// CommandTypes is the same set keyed by the raw string, which is what a consumer
// that read command_type out of a message needs before it can name a CommandType.
var CommandTypes = map[string]bool{
	string(PlaceOrder):    true,
	string(CloseOrder):    true,
	string(ForceClose):    true,
	string(CreateAccount): true,
	string(UpdateBalance): true,
	string(DeleteAccount): true,
}

// CommandTypeNames is KnownCommandTypes in the order docs/fxts_common/MESSAGES.md documents it,
// so a refusal can name the whole vocabulary rather than the two values the caller
// might have meant.
var CommandTypeNames = []CommandType{PlaceOrder, CloseOrder, ForceClose, CreateAccount, UpdateBalance, DeleteAccount}

// Source identifies who published a command. It is attribution: it records who sent
// the message and grants nothing by itself (docs/adr/fxts_trading/0011).
// FORCE_CLOSE is honored only from SourceRiskEngine, and that authorization lives in
// the executor, not here.
//
// The GATEWAY_* names are fxts_gateway's two roles, stamped from the user row at
// publish time so a demotion takes effect on the next command rather than on the
// next token. SourceUser is retired — the gateway publishes as GATEWAY_USER now —
// but it stays accepted because commands already on the wire carry it.
const (
	SourceUser         = "USER" // retired, still accepted
	SourceGatewayUser  = "GATEWAY_USER"
	SourceGatewayAdmin = "GATEWAY_ADMIN"
	SourceAccountCtl   = "ACCOUNTCTL"
	SourceRiskEngine   = "RISK_ENGINE"
)

// KnownSources is every source a command may carry. The database CHECK on
// closes.source mirrors this list; keep the two in step.
var KnownSources = map[string]bool{
	SourceUser:         true,
	SourceGatewayUser:  true,
	SourceGatewayAdmin: true,
	SourceAccountCtl:   true,
	SourceRiskEngine:   true,
}

// SourceNames is KnownSources in the order docs/fxts_common/MESSAGES.md documents it.
var SourceNames = []string{SourceUser, SourceGatewayUser, SourceGatewayAdmin, SourceAccountCtl, SourceRiskEngine}

// UserUnknown is the user_id a publisher sends when it has no owner to name. A
// risk service acts on `account_id` alone and never reads the gateway's binding,
// so naming an owner would claim a lookup it did not do; the all-zeroes UUID reads
// as *no owner was considered* rather than as a plausible one. The field is still
// required — trading parses it and records nothing from it
// (docs/adr/fxts_risk/0002).
var UserUnknown = uuid.Nil()

// SchemaVersion is the shape version of the Command Envelope and of an Event. Bump
// it when a field is removed or changes meaning; adding a field is backward
// compatible, and does not need a bump.
//
// A zero version is accepted when reading, and stamped as this value when writing:
// a producer that predates the field is not a producer speaking a different shape,
// while a version this service has never heard of is one whose data it cannot
// apply.
const SchemaVersion = 1

// Nano is a Unix timestamp in nanoseconds. Producers send it either as a JSON
// number or as a quoted decimal string, and both are accepted because the envelope
// spec says "UNIX_NANO" without pinning the JSON type.
type Nano int64

func (n *Nano) UnmarshalJSON(data []byte) error {
	s := string(data)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("wire: timestamp must be Unix nanoseconds, got %s", data)
	}
	*n = Nano(v)
	return nil
}

// Time converts to a wall clock time.
func (n Nano) Time() time.Time { return time.Unix(0, int64(n)) }

// Status is the outcome of a command, as published to fx.trades.
type Status string

const (
	// StatusOK means the command is durable in Postgres.
	StatusOK Status = "OK"
	// StatusRejected means the market or the caller was wrong: bad payload, no
	// quote, insufficient quota, order already closed. Replaying it cannot succeed.
	StatusRejected Status = "REJECTED"
	// StatusFailed means the executor's own infrastructure refused it after
	// retries. Replaying it may well succeed.
	StatusFailed Status = "FAILED"
)

// KnownStatuses is every status a producer may publish.
var KnownStatuses = map[Status]bool{StatusOK: true, StatusRejected: true, StatusFailed: true}

// Code is the machine-readable reason attached to a non-OK event. It is the whole
// vocabulary, shared by the service that answers and the services that read the
// answer: a code a consumer has never seen gets classified as permanent, and for a
// risk service that means dropping a position that could still be closed.
type Code string

const (
	CodeValidation        Code = "VALIDATION"
	CodeUnknownCommand    Code = "UNKNOWN_COMMAND"
	CodeStaleCommand      Code = "STALE_COMMAND"
	CodeFutureTimestamp   Code = "FUTURE_TIMESTAMP"
	CodeNoQuote           Code = "NO_QUOTE"
	CodeQuoteStale        Code = "QUOTE_STALE"
	CodeInsufficientQuota Code = "INSUFFICIENT_QUOTA"
	CodeAccountNotFound   Code = "ACCOUNT_NOT_FOUND"
	CodeAccountDeleted    Code = "ACCOUNT_DELETED"
	CodeAccountHasOrders  Code = "ACCOUNT_HAS_OPEN_ORDERS"
	CodeOrderNotOpen      Code = "ORDER_NOT_OPEN"
	CodeOrderConflict     Code = "ORDER_CONFLICT"
	CodeInternal          Code = "INTERNAL"
)

// Retriable reports whether a refusal leaves the thing it refused retryable.
//
// A stale or missing price is a momentary market condition, and so is a timestamp
// this process or the executor got wrong — treating either as final would silently
// stop every stop-out. Everything else says something about the order or the
// account that replaying cannot change.
//
// CodeUnknownCommand and CodeInsufficientQuota cannot answer a FORCE_CLOSE: a close
// takes no price from the caller and locks no quota. They are permanent for the same
// reason as the rest — if the executor answers one, the reader's view of the book is
// wrong about something, and retrying the same close will not fix it.
func (c Code) Retriable() bool {
	switch c {
	case CodeQuoteStale, CodeNoQuote, CodeInternal, CodeStaleCommand, CodeFutureTimestamp:
		return true
	default:
		return false
	}
}

// ClockFault reports a refusal caused by a clock disagreement between two services.
// Both are worth shouting about: a process running ahead of the executor has every
// command it sends refused, while nothing in its metrics looks broken.
func (c Code) ClockFault() bool { return c == CodeFutureTimestamp || c == CodeStaleCommand }

// ErrSchemaVersion says a message carries a schema_version this service does not
// speak. It is not a Reject: a version skew is not a business rejection, and it
// should not be answered as one.
var ErrSchemaVersion = errors.New("wire: unsupported schema_version")

// Reject is a business rejection: a well-formed command the market, the account or
// the caller's own data refused. It is acked, never retried, and never
// dead-lettered.
type Reject struct {
	Code    Code
	Message string
}

func (r Reject) Error() string { return string(r.Code) + ": " + r.Message }

// Rejectf builds a business rejection.
func Rejectf(code Code, format string, args ...any) Reject {
	return Reject{Code: code, Message: fmt.Sprintf(format, args...)}
}

// Command is the Command Envelope: a transport-independent wrapper around a typed
// payload. command_id is echoed in the resulting fx.trades event, which is what lets
// a producer correlate a status with the command it sent.
type Command struct {
	SchemaVersion int
	CommandID     uuid.UUID
	CommandType   CommandType
	Source        string
	Timestamp     Nano
	Payload       []byte
}

type wireEnvelope struct {
	SchemaVersion int             `json:"schema_version,omitempty"`
	CommandID     string          `json:"command_id"`
	CommandType   string          `json:"command_type"`
	Source        string          `json:"source"`
	Timestamp     Nano            `json:"timestamp"`
	Payload       json.RawMessage `json:"payload"`
}

// NewCommand builds a command from the publisher's own clock and a freshly minted
// command_id, and encodes payload as JSON. It is what every producer in this family
// uses rather than hand-rolling an envelope: a producer that stamps a timestamp
// differently is a producer whose commands get refused as stale.
//
// command_id is the publisher's, and nothing here is caller-supplied — the ids that
// make a redelivered command idempotent (order_id, close_id) belong in the payload,
// minted by whoever owns the order.
func NewCommand(commandType CommandType, source string, payload any) (Command, error) {
	if !KnownCommandTypes[commandType] {
		return Command{}, Rejectf(CodeUnknownCommand, "unknown command_type %q", string(commandType))
	}
	if !KnownSources[source] {
		return Command{}, Rejectf(CodeValidation,
			"source must be one of %s, got %q", strings.Join(SourceNames, " | "), source)
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return Command{}, Rejectf(CodeValidation, "payload is not encodable: %v", err)
	}
	return Command{
		SchemaVersion: SchemaVersion,
		CommandID:     uuid.NewV7(),
		CommandType:   commandType,
		Source:        source,
		Timestamp:     Nano(time.Now().UnixNano()),
		Payload:       raw,
	}, nil
}

// Marshal renders the envelope as the JSON trading parses.
func (c Command) Marshal() ([]byte, error) {
	return json.Marshal(wireEnvelope{
		SchemaVersion: c.SchemaVersion,
		CommandID:     c.CommandID.String(),
		CommandType:   string(c.CommandType),
		Source:        c.Source,
		Timestamp:     c.Timestamp,
		Payload:       c.Payload,
	})
}

// ParseEnvelope decodes and structurally validates an envelope. Payload validation
// happens per command type, in the Parse* functions of this package.
func ParseEnvelope(data []byte) (Command, error) {
	var w wireEnvelope
	if err := json.Unmarshal(data, &w); err != nil {
		return Command{}, Rejectf(CodeValidation, "envelope is not valid JSON: %v", err)
	}
	if w.SchemaVersion != 0 && w.SchemaVersion != SchemaVersion {
		return Command{}, fmt.Errorf("%w: %d, this service speaks %d", ErrSchemaVersion, w.SchemaVersion, SchemaVersion)
	}
	id, err := uuid.Parse(w.CommandID)
	if err != nil {
		return Command{}, Rejectf(CodeValidation, "command_id is not a uuid")
	}
	if w.Timestamp <= 0 {
		return Command{}, Rejectf(CodeValidation, "timestamp must be positive Unix nanoseconds")
	}
	if w.Source == "" {
		return Command{}, Rejectf(CodeValidation, "source is required")
	}
	if !KnownSources[w.Source] {
		// Anything else would fail a database CHECK constraint, which reads as an
		// internal error. Catching it here keeps the answer honest.
		return Command{}, Rejectf(CodeValidation,
			"source must be one of %s, got %q", strings.Join(SourceNames, " | "), w.Source)
	}
	ct := CommandType(w.CommandType)
	if !KnownCommandTypes[ct] {
		return Command{}, Rejectf(CodeUnknownCommand, "unknown command_type %q", w.CommandType)
	}
	if len(w.Payload) == 0 {
		return Command{}, Rejectf(CodeValidation, "payload is required")
	}
	return Command{
		SchemaVersion: w.SchemaVersion,
		CommandID:     id,
		CommandType:   ct,
		Source:        w.Source,
		Timestamp:     w.Timestamp,
		Payload:       w.Payload,
	}, nil
}

// CheckAge rejects a command the sender stamped too long ago, or too far ahead.
// Replaying a minute-old order against today's price would trade at a market the
// sender never saw, so a rejection is the correct outcome rather than a failure.
func (c Command) CheckAge(maxAge, maxSkew time.Duration, now time.Time) error {
	at := c.Timestamp.Time()
	if skew := at.Sub(now); skew > maxSkew {
		return Rejectf(CodeFutureTimestamp, "timestamp is %s in the future", skew.Round(time.Millisecond))
	}
	if age := now.Sub(at); age > maxAge {
		return Rejectf(CodeStaleCommand, "timestamp is %s old", age.Round(time.Millisecond))
	}
	return nil
}
