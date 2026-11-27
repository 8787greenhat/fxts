package wire

import (
	"encoding/json"
	"errors"
	"math/big"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"
)

// Money is the exact decimal type every value in this family is measured in:
// balance, quota, margin, order amounts and prices. Nothing on the wire or in a
// comparison is a float, because the arithmetic that decides an order or a
// stop-out must not depend on binary rounding (fxts_common/docs/adr/0005).
//
// It is an alias rather than a defined type so a value from any decimal API — a
// repository read, a computation in a service — is a Money without a conversion.
type Money = decimal.Decimal

// Scale is the number of decimal places Postgres' numeric(38,10) stores and the
// number every money value is published with. A value with more places cannot be
// written to the database, and one with fewer reads back at a different scale than
// it was sent, so a service rounds to this before it publishes.
const Scale = 10

// Leverage is the margin divisor: margin = price × amount / Leverage. It is a
// constant of the contract rather than a setting because it is what makes a margin
// one service computed equal to the margin another one checks.
const Leverage = 10

// MaxAmount caps an order's unit count, mirroring the database CHECK. Without a
// bound, price × amount / Leverage can produce a margin only numeric(38,10)
// catches, and that rejection rolls back a whole batch rather than one order.
const MaxAmount = 1_000_000_000

// ErrInvalid reports a value that is not a finite decimal.
var ErrInvalid = errors.New("wire: not a finite decimal")

// Zero is the additive identity, for totals that start empty.
var Zero = decimal.Zero

// FromInt lifts a whole number into the money type. Order amounts are integers,
// and the arithmetic that turns one into a money change stays decimal.
func FromInt(n int64) Money { return decimal.NewFromInt(n) }

// Scale10 rounds a value to Scale decimal places, half away from zero, which is
// what both the database and Text expect. It is the only rounding this family
// does, and it happens at the edge: a service rounds what it publishes, never what
// it computed mid-calculation.
func Scale10(d Money) Money { return d.Round(Scale) }

// Text renders a money value as the fixed-scale string every money field is
// published as. A bare JSON float would re-round on the consumer, and shopspring's
// own String drops trailing zeros, so "1.5" and "1.5000000000" would be two
// spellings of one value on the wire.
func Text(d Money) string { return d.StringFixed(Scale) }

// Amount is a money value as it appears on the wire. It carries a Money, so it
// answers every decimal method, and it owns the JSON shape: fixed Scale decimals
// as a quoted string when written, and either a quoted decimal string or a bare
// JSON number when read, because producers in this family do both.
//
// One type for both directions is deliberate. A producer that renders "1.5" and a
// consumer that expects the fixed-scale spelling are the same disagreement
// Text exists to prevent, and the type cannot be constructed in the wrong shape.
type Amount struct {
	Money
}

// NewAmount wraps a money value, rounded to Scale so what a consumer reads back is
// what the producer meant to say.
func NewAmount(d Money) Amount { return Amount{Scale10(d)} }

// AmountOf builds an amount from the exact text a producer sent. The text is
// parsed, not rounded, because a value already at Scale stays exactly as it was
// written.
func AmountOf(text string) (Amount, error) {
	d, err := decimal.NewFromString(text)
	if err != nil {
		return Amount{}, ErrInvalid
	}
	return Amount{d}, nil
}

// MarshalJSON writes the fixed-scale string.
func (a Amount) MarshalJSON() ([]byte, error) {
	return []byte(`"` + Text(a.Money) + `"`), nil
}

// UnmarshalJSON accepts a quoted decimal string or a bare JSON number, and refuses
// anything else — including null, which says the producer had no value to send.
func (a *Amount) UnmarshalJSON(raw []byte) error {
	d, err := ParseJSON(raw)
	if err != nil {
		return err
	}
	a.Money = d
	return nil
}

// ParseJSON reads a decimal from a JSON token that may be either a quoted string or
// a bare number. Producers in this family do both, and refusing one of the two
// would make a valid message invalid depending on which service wrote it.
//
// null is refused rather than read as zero: a money field that is null says the
// producer had no value to send, and a balance of zero is a value — the two read
// differently downstream, and only one of them is what the producer meant.
func ParseJSON(raw json.RawMessage) (Money, error) {
	if len(raw) == 0 {
		return Zero, ErrInvalid
	}
	s := string(raw)
	if s == "null" {
		return Zero, ErrInvalid
	}
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		s = s[1 : len(s)-1]
	}
	if s == "" {
		return Zero, ErrInvalid
	}
	d, err := decimal.NewFromString(s)
	if err != nil {
		return Zero, ErrInvalid
	}
	// NewFromString already refuses NaN, ±Inf and malformed input.
	return d, nil
}

// ToNumeric encodes a money value as a Postgres numeric parameter. numeric stores
// value = Int × 10^Exp, which is exactly shopspring's coefficient and exponent, so
// nothing is rounded on the way in.
func ToNumeric(d Money) pgtype.Numeric {
	coeff := new(big.Int).Set(d.Coefficient())
	if d.IsNegative() && coeff.Sign() > 0 {
		coeff.Neg(coeff)
	}
	return pgtype.Numeric{Int: coeff, Exp: d.Exponent(), Valid: true}
}

// FromNumeric decodes a Postgres numeric into a money value. A NULL and a NaN or
// ±Inf are both ErrInvalid: neither is a balance, and reading one as zero would
// price an account that has no balance at all.
func FromNumeric(n pgtype.Numeric) (Money, error) {
	if !n.Valid {
		return Zero, ErrInvalid
	}
	if n.NaN || n.InfinityModifier != pgtype.Finite {
		return Zero, ErrInvalid
	}
	return decimal.NewFromBigInt(n.Int, n.Exp), nil
}
