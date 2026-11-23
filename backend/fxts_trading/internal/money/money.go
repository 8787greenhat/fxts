// Package money holds the fixed-point money type used everywhere in the
// service, plus the conversions to and from Postgres `numeric`.
//
// float64 is deliberately absent: batched `quota -= margin` over thousands of
// orders drifts on a binary float, and an exact value is what makes idempotent
// replay checkable. See docs/adr/0006-fixed-point-money.md.
package money

import (
	"encoding/json"
	"errors"
	"math/big"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"
)

// Money is the exact decimal type used for balance, quota, margin and quotes.
type Money = decimal.Decimal

// MaxAmount caps an order's unit count. Without a bound, `ask × amount / 10`
// can produce a margin that only Postgres' numeric(38,10) catches — and that
// rejection rolls back a whole batch instead of one row.
const MaxAmount = 1_000_000_000

// ErrInvalid reports a value that is not a finite decimal.
var ErrInvalid = errors.New("money: not a finite decimal")

// Zero is the additive identity, used for totals that start empty.
var Zero = decimal.Zero

// ParseJSON reads a decimal from a JSON token that may be either a quoted
// string or a bare number. Producers in this family do both.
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

// ToNumeric encodes a decimal as a Postgres numeric parameter. numeric stores
// value = Int × 10^Exp, which is exactly shopspring's coefficient and exponent,
// so no rounding happens on the way in.
func ToNumeric(d Money) pgtype.Numeric {
	coeff := new(big.Int).Set(d.Coefficient())
	if d.IsNegative() && coeff.Sign() > 0 {
		coeff.Neg(coeff)
	}
	return pgtype.Numeric{Int: coeff, Exp: d.Exponent(), Valid: true}
}

// FromNumeric decodes a Postgres numeric into a decimal.
func FromNumeric(n pgtype.Numeric) (Money, error) {
	if !n.Valid {
		return decimal.Zero, ErrInvalid
	}
	if n.NaN || n.InfinityModifier != pgtype.Finite {
		return decimal.Zero, ErrInvalid
	}
	return decimal.NewFromBigInt(n.Int, n.Exp), nil
}

// FromInt lifts a whole number into the money type. Order amounts are integers,
// and the arithmetic that turns them into a money change has to stay decimal.
func FromInt(n int64) Money { return decimal.NewFromInt(n) }

// Text renders a decimal as a JSON-safe string, which is how every money value
// leaves the service: a bare JSON float would re-round on the consumer.
func Text(d Money) string { return d.StringFixed(10) }
