package model

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"
)

// Nano is a Unix timestamp in nanoseconds. Producers in this family send it
// either as a JSON number or as a quoted decimal string, and both are accepted
// because the envelope spec says "UNIX_NANO" without pinning the JSON type.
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

// ParseJSON reads a decimal from a JSON token that may be either a quoted string
// or a bare number. Producers in this family do both.
func ParseJSON(raw json.RawMessage) (Money, error) {
	if len(raw) == 0 {
		return decimal.Zero, ErrInvalid
	}
	s := string(raw)
	if s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	d, err := decimal.NewFromString(s)
	if err != nil {
		return decimal.Zero, ErrInvalid
	}
	// NewFromString already refuses NaN, ±Inf and malformed input, so there is
	// nothing further to check here.
	return d, nil
}

// FromNumeric decodes a Postgres numeric into a decimal. Every money column this
// service reads is NOT NULL, so a NULL is a wrong query shape rather than a zero.
func FromNumeric(n pgtype.Numeric) (Money, error) {
	if !n.Valid {
		return decimal.Zero, ErrInvalid
	}
	if n.NaN || n.InfinityModifier != pgtype.Finite {
		return decimal.Zero, ErrInvalid
	}
	return decimal.NewFromBigInt(n.Int, n.Exp), nil
}

// SourceRiskEngine is what this service stamps on every command it publishes.
// Trading honors FORCE_CLOSE only from this value, and closes.source records it
// as the reason a position was closed. See fxts_trading's
// docs/adr/0011-source-names-the-publisher-and-grants-nothing.md.
const SourceRiskEngine = "RISK_ENGINE"

// SchemaVersion is the shape version of a published command. Adding a field is
// backward compatible; removing one or changing a meaning bumps it.
const SchemaVersion = 1

// NoUser is the user_id a FORCE_CLOSE carries. Trading requires the field to
// parse as a UUID and records nothing from it: closes has no user_id column, and
// this service has no idea who owns an account. See docs/adr/0002.
var NoUser = uuid.Nil()

// ClosePayload is the FORCE_CLOSE payload, shaped exactly as trading's
// ParseCloseOrder expects: four UUIDs, no money, no symbol.
type ClosePayload struct {
	CommandID uuid.UUID
	AccountID uuid.UUID
	CloseID   uuid.UUID
	OrderID   uuid.UUID
}

type wireEnvelope struct {
	SchemaVersion int             `json:"schema_version"`
	CommandID     string          `json:"command_id"`
	CommandType   string          `json:"command_type"`
	Source        string          `json:"source"`
	Timestamp     int64           `json:"timestamp"`
	Payload       wireCloseFields `json:"payload"`
}

type wireCloseFields struct {
	UserID    string `json:"user_id"`
	AccountID string `json:"account_id"`
	CloseID   string `json:"close_id"`
	OrderID   string `json:"order_id"`
}

// Marshal renders a close as one fx.orders message, keyed by the caller.
//
// The timestamp is stamped at marshal time rather than carried, because a
// retried close is a new attempt: trading ages commands against CMD_MAX_AGE, so
// reusing the original stamp would get every retry refused STALE_COMMAND.
func (p ClosePayload) Marshal() []byte {
	b, err := json.Marshal(wireEnvelope{
		SchemaVersion: SchemaVersion,
		CommandID:     p.CommandID.String(),
		CommandType:   "FORCE_CLOSE",
		Source:        SourceRiskEngine,
		Timestamp:     time.Now().UnixNano(),
		Payload: wireCloseFields{
			UserID:    NoUser.String(),
			AccountID: p.AccountID.String(),
			CloseID:   p.CloseID.String(),
			OrderID:   p.OrderID.String(),
		},
	})
	if err != nil {
		// Every field is a string or an int64, so this cannot fail in practice;
		// a panic is better than publishing a half-written command.
		panic("model: close marshal: " + err.Error())
	}
	return b
}
