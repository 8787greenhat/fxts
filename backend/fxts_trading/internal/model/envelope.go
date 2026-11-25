// Package model defines the wire contract: the Command Envelope and its
// payloads, quote messages, and the status events published to fx.trades. It also
// owns the Item a command becomes when it is handed to the database and the
// Outcome that answers it, which the engine and the repository share so that
// neither has to import the other. It also holds the Money type every value is
// measured in; see docs/adr/0006-fixed-point-money.md.
//
// docs/MESSAGES.md is the human-readable version of this file; keep the two in
// step, because fxts_gateway codes against that document.
package model

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"uuid"
)

// CommandType is the command_type field of a Command Envelope.
type CommandType string

const (
	PlaceOrder    CommandType = "PLACE_ORDER"
	CloseOrder    CommandType = "CLOSE_ORDER"
	ForceClose    CommandType = "FORCE_CLOSE"
	CreateAccount CommandType = "CREATE_ACCOUNT"
	UpdateBalance CommandType = "UPDATE_BALANCE"
	DeleteAccount CommandType = "DELETE_ACCOUNT"
)

// KnownCommandTypes is every command_type this service will execute. Anything
// else is a version skew or a typo, and goes to the DLQ rather than to a
// rejection we would broadcast downstream.
var KnownCommandTypes = map[CommandType]bool{
	PlaceOrder:    true,
	CloseOrder:    true,
	ForceClose:    true,
	CreateAccount: true,
	UpdateBalance: true,
	DeleteAccount: true,
}

// Nano is a Unix timestamp in nanoseconds. Producers send it either as a JSON
// number or as a quoted decimal string, and both are accepted because the
// envelope spec says "UNIX_NANO" without pinning the JSON type.
type Nano int64

func (n *Nano) UnmarshalJSON(data []byte) error {
	s := string(data)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("model: timestamp must be Unix nanoseconds, got %s", string(data))
	}
	*n = Nano(v)
	return nil
}

// Time converts to a wall clock time.
func (n Nano) Time() time.Time { return time.Unix(0, int64(n)) }

// Source identifies who published a command. FORCE_CLOSE is only honored from
// the risk engine; see the authorization rule in internal/exec. Every other
// value is attribution: it records who published, and grants nothing.
//
// The GATEWAY_* names are the gateway's two roles, stamped from the user row at
// publish time, and ACCOUNTCTL is the gateway's provisioning script. SourceUser
// is retired — the gateway publishes as GATEWAY_USER now — but it stays accepted
// because commands already on the wire carry it and cmd/loadgen still publishes
// it. See docs/adr/0011-source-names-the-publisher-and-grants-nothing.md.
const (
	SourceUser         = "USER" // retired, still accepted
	SourceGatewayUser  = "GATEWAY_USER"
	SourceGatewayAdmin = "GATEWAY_ADMIN"
	SourceAccountCtl   = "ACCOUNTCTL"
	SourceRiskEngine   = "RISK_ENGINE"
)

// KnownSources is every source a command may carry. The closes.source CHECK in
// internal/repo/schema.sql mirrors this list; keep the two in step.
var KnownSources = map[string]bool{
	SourceUser:         true,
	SourceGatewayUser:  true,
	SourceGatewayAdmin: true,
	SourceAccountCtl:   true,
	SourceRiskEngine:   true,
}

// SourceNames is KnownSources in the order docs/MESSAGES.md documents it, so a
// rejection names the whole vocabulary rather than two values.
var SourceNames = []string{
	SourceUser,
	SourceGatewayUser,
	SourceGatewayAdmin,
	SourceAccountCtl,
	SourceRiskEngine,
}

// Command is the Command Envelope: a transport-independent wrapper around a
// typed payload. command_id is echoed in the resulting fx.trades event, which
// is what lets a producer correlate a status with the command it sent.
type Command struct {
	CommandID   uuid.UUID
	CommandType CommandType
	Source      string
	Timestamp   Nano
	Payload     json.RawMessage
}

type wireEnvelope struct {
	CommandID   string          `json:"command_id"`
	CommandType string          `json:"command_type"`
	Source      string          `json:"source"`
	Timestamp   Nano            `json:"timestamp"`
	Payload     json.RawMessage `json:"payload"`
}

// ParseEnvelope decodes and structurally validates an envelope. Payload
// validation happens per command type, in ParsePayload.
func ParseEnvelope(data []byte) (Command, error) {
	var w wireEnvelope
	if err := json.Unmarshal(data, &w); err != nil {
		return Command{}, Rejectf(CodeValidation, "envelope is not valid JSON: %v", err)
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
		// Anything else would fail a database CHECK constraint, which looks like
		// an internal error. Catching it here keeps the answer honest.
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
		CommandID:   id,
		CommandType: ct,
		Source:      w.Source,
		Timestamp:   w.Timestamp,
		Payload:     w.Payload,
	}, nil
}

// CheckAge rejects a command the sender stamped too long ago. Replaying a
// minute-old order against today's price would trade at a market the sender
// never saw, so a rejection is the correct outcome, not a failure.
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
