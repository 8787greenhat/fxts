// Package model is this service's reading of the wire contract. It is copied
// from fxts_trading's internal/model rather than written fresh, because two
// parsers that disagree about what a valid quote or a valid event is means this
// service prices something trading would refuse.
//
// docs/MESSAGES.md in fxts_trading is the human-readable version of that
// contract, and it is the source of truth: this package reads it, never writes
// commands except FORCE_CLOSE, and never redefines a field.
package model

import (
	"errors"

	"github.com/shopspring/decimal"
)

// Money is the exact decimal type every value is measured in. Nothing here is a
// float: the comparison that decides a liquidation must not depend on binary
// rounding. See fxts_trading's docs/adr/0006-fixed-point-money.md.
type Money = decimal.Decimal

// Leverage is the margin divisor trading applies when an order opens:
// margin = price × amount / Leverage. Margin comes from the database already
// divided, so this service only uses the constant when checking the invariant
// quota = balance − Σ margin against a position it learned from an event.
const Leverage = 10

// MaxAmount caps an order's unit count, mirroring the database CHECK. An amount
// above it cannot exist, and accepting one would size a margin the database
// rejects.
const MaxAmount = 1_000_000_000

// ErrInvalid reports a value that is not a finite decimal.
var ErrInvalid = errors.New("model: not a finite decimal")

// Zero is the additive identity, used for totals that start empty.
var Zero = decimal.Zero

// FromInt lifts a whole number into the money type. Order amounts are integers,
// and the arithmetic that turns them into a PnL has to stay decimal.
func FromInt(n int64) Money { return decimal.NewFromInt(n) }

// Text renders a decimal as a JSON-safe string, which is how every money value
// leaves the service: a bare JSON float would re-round on the consumer.
func Text(d Money) string { return d.StringFixed(10) }
