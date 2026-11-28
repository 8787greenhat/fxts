package wire

import (
	"encoding/json"
	"math/big"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// Both shapes a producer in this family sends have to read to the same exact value,
// not to two roundings of it: a consumer that turns "1.08500" into a float64 and a
// consumer that parses the string disagree by a fraction of a pip, and that
// difference decides an order.
func TestParseJSONReadsMoneyFromEitherForm(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{`1.08500`, "1.085"},
		{`"1.08500"`, "1.085"},
		{`1.1`, "1.1"},
		{`"1.1000000000"`, "1.1"},
		{`"-500.5"`, "-500.5"},
		{`-500.5`, "-500.5"},
		{`"0.0000000001"`, "0.0000000001"},
		{`1000`, "1000"},
	} {
		got, err := ParseJSON(json.RawMessage(tc.raw))
		require.NoError(t, err, tc.raw)
		require.Equal(t, tc.want, got.String(), tc.raw)
	}

	// The two spellings of one value decode to the same exact decimal, not to two
	// roundings of it: a consumer that turns a bare number into a float64 and a
	// consumer that parses the string disagree by a fraction of a pip, and that
	// difference decides an order.
	for _, raw := range []json.RawMessage{json.RawMessage(`1.08500`), json.RawMessage(`"1.08500"`)} {
		got, err := ParseJSON(raw)
		require.NoError(t, err, string(raw))
		require.True(t, got.Equal(decimal.RequireFromString("1.08500")), string(raw))
		require.Equal(t, int32(-5), got.Exponent(), "the producer's scale is kept, not padded to 10")
	}
}

// Everything here is either not a number or a number no numeric(38,10) column can
// hold. Reading any of them as zero would price an account that has no balance.
//
// null is in this list deliberately: it says the producer had no value to send, and
// a balance of zero is a value. The two read differently downstream, and only one of
// them is what the producer meant.
func TestParseJSONRejectsWhatItCannotStore(t *testing.T) {
	for _, raw := range []json.RawMessage{
		json.RawMessage(``),
		json.RawMessage(`null`),
		json.RawMessage(`"EURUSD"`),
		json.RawMessage(`"x"`),
		json.RawMessage(`"NaN"`),
		json.RawMessage(`"Infinity"`),
		json.RawMessage(`NaN`),
		json.RawMessage(`Infinity`),
		json.RawMessage(`1e999999`),
		json.RawMessage(`"1.2.3"`),
		json.RawMessage(`{}`),
	} {
		_, err := ParseJSON(raw)
		require.ErrorIs(t, err, ErrInvalid, "raw %s", string(raw))
	}
}

// The database column is numeric, and reading it as a float would re-round the exact
// decimal the executor just wrote. A NULL, a NaN or a ±Inf is a wrong query shape
// rather than a value of zero.
func TestFromNumericKeepsTheExactDecimal(t *testing.T) {
	d, err := FromNumeric(pgtype.Numeric{Int: big.NewInt(123456), Exp: -4, Valid: true})
	require.NoError(t, err)
	require.Equal(t, "12.3456", d.String())

	_, err = FromNumeric(pgtype.Numeric{Valid: false})
	require.ErrorIs(t, err, ErrInvalid, "a NULL is not a zero")

	_, err = FromNumeric(pgtype.Numeric{Int: big.NewInt(1), NaN: true, Valid: true})
	require.ErrorIs(t, err, ErrInvalid)

	_, err = FromNumeric(pgtype.Numeric{Int: big.NewInt(1), InfinityModifier: pgtype.Infinity, Valid: true})
	require.ErrorIs(t, err, ErrInvalid)
}

// numeric stores value = Int × 10^Exp, which is exactly shopspring's coefficient and
// exponent, so a value that survives this round trip is the same value on both sides
// of the driver. The negatives and the 10^-10 values are the cases a hand-rolled
// conversion gets wrong: the sign lives in the coefficient, not the exponent.
func TestNumericRoundTripIsExact(t *testing.T) {
	for _, s := range []string{
		"0",
		"1",
		"1.08500",
		"-1.08500",
		"-0.0000000001",
		"0.0000000001",
		"1000000000",
		"12345678901234567890.1234567890",
		"-9999999999999999999999999999.9999999999",
	} {
		want := decimal.RequireFromString(s)
		back, err := FromNumeric(ToNumeric(want))
		require.NoError(t, err, s)
		require.Equal(t, want.String(), back.String(), s)
	}
}

func TestToNumericMarksItsValueValid(t *testing.T) {
	n := ToNumeric(decimal.RequireFromString("-1.085"))
	require.True(t, n.Valid)
	require.False(t, n.NaN)
	require.Equal(t, pgtype.Finite, n.InfinityModifier)
	require.Equal(t, "-1085", n.Int.String(), "numeric stores coefficient × 10^exponent")
	require.Equal(t, int32(-3), n.Exp)
	require.Equal(t, "-1.085", decimal.NewFromBigInt(n.Int, n.Exp).String())
}

func TestTextIsFixedAtTenDecimals(t *testing.T) {
	require.Equal(t, "1.0850000000", Text(decimal.RequireFromString("1.085")))
	require.Equal(t, "-1.0850000000", Text(decimal.RequireFromString("-1.085")))
	require.Equal(t, "1000000000.0000000000", Text(FromInt(MaxAmount)))

	// numeric(38,10) cannot hold anything finer than this, so a consumer cannot be
	// surprised by a value we never had.
	require.Equal(t, "0.0000000000", Text(decimal.RequireFromString("0.00000000004")))
	require.Equal(t, "0.0000000001", Text(decimal.RequireFromString("0.00000000005")),
		"half away from zero, which is what PostgreSQL's numeric rounds to as well")
}

func TestScale10MatchesWhatTheDatabaseStores(t *testing.T) {
	require.Equal(t, "1.0850000000", Scale10(decimal.RequireFromString("1.085")).StringFixed(Scale))
	require.Equal(t, "1.2345678901", Scale10(decimal.RequireFromString("1.23456789012345")).String())
	require.Equal(t, "-1.2345678902", Scale10(decimal.RequireFromString("-1.23456789015")).String(),
		"half away from zero, not half to even")
}

// Amount is one type for both directions: it leaves as the fixed-scale quoted string
// and reads back from either spelling. A producer that renders "1.5" and a consumer
// that expects the fixed-scale spelling are the same disagreement Text exists to
// prevent, and this type cannot be constructed in the wrong shape.
func TestAmountWritesTheFixedScaleString(t *testing.T) {
	body, err := json.Marshal(struct {
		Balance Amount `json:"balance"`
		Margin  Amount `json:"margin"`
	}{
		Balance: NewAmount(decimal.RequireFromString("1.5")),
		Margin:  NewAmount(decimal.RequireFromString("0.00000000004")),
	})
	require.NoError(t, err)
	require.JSONEq(t, `{"balance":"1.5000000000","margin":"0.0000000000"}`, string(body))
}

func TestAmountReadsEitherSpelling(t *testing.T) {
	for _, raw := range []string{
		`{"balance":"1.08500"}`,
		`{"balance":1.085}`,
		`{"balance":"1.085"}`,
		`{"balance":1.08500}`,
	} {
		var got struct {
			Balance Amount `json:"balance"`
		}
		require.NoError(t, json.Unmarshal([]byte(raw), &got), raw)
		require.True(t, got.Balance.Equal(decimal.RequireFromString("1.085")), raw)
		require.Equal(t, "1.085", got.Balance.String(), raw,
			"the producer's scale is kept rather than padded")
	}
}

func TestAmountRoundTripThroughJSON(t *testing.T) {
	for _, s := range []string{"1.0850000000", "-500.5000000000", "0.0000000001", "1000000000.0000000000"} {
		body, err := json.Marshal(NewAmount(decimal.RequireFromString(s)))
		require.NoError(t, err, s)
		require.JSONEq(t, `"`+s+`"`, string(body), s)

		var back Amount
		require.NoError(t, json.Unmarshal(body, &back), s)
		require.Equal(t, s, back.StringFixed(Scale), s)
		require.True(t, back.Equal(decimal.RequireFromString(s)), s)
	}
}

// A money field that is null is not a zero, so the pointer fields are how "absent"
// is spelled: encoding/json leaves a nil pointer untouched for null without calling
// this type's unmarshaler, which is what makes `balance_after: null` mean absent.
func TestAmountNullLeavesAPointerNil(t *testing.T) {
	var got struct {
		BalanceAfter *Amount `json:"balance_after,omitempty"`
	}
	require.NoError(t, json.Unmarshal([]byte(`{"balance_after":null}`), &got))
	require.Nil(t, got.BalanceAfter, "absent, not zero — the distinction readers depend on")

	// A nil pointer is dropped rather than sent as null, so an absent post-state
	// never arrives looking like a zero one.
	body, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, `{}`, string(body))

	body, err = json.Marshal(struct {
		Balance Amount `json:"balance"`
	}{})
	require.NoError(t, err, "the zero Amount is a real value and renders at Scale")
	require.JSONEq(t, `{"balance":"0.0000000000"}`, string(body))
}

func TestNewAmountRoundsToTheContractScale(t *testing.T) {
	a := NewAmount(decimal.RequireFromString("1.23456789012345"))
	require.Equal(t, "1.2345678901", a.String(),
		"what a producer publishes is already at Scale, so what a consumer reads back is what it meant")
	require.Equal(t, "1.23456789012345", decimal.RequireFromString("1.23456789012345").String(),
		"the rounding happens at the edge, not inside a calculation")
}

func TestAmountOfKeepsTheProducerTextExactly(t *testing.T) {
	a, err := AmountOf("1.0550000000")
	require.NoError(t, err)
	require.Equal(t, int32(-Scale), a.Exponent(), "a value already at Scale stays exactly as written")
	require.Equal(t, "1.0550000000", a.StringFixed(Scale))
	require.True(t, a.Equal(decimal.RequireFromString("1.0550000000")))

	a, err = AmountOf("1.3")
	require.NoError(t, err)
	require.Equal(t, int32(-1), a.Exponent(),
		"and a coarser one is not padded into a precision the producer did not send")
	require.Equal(t, "1.3000000000", Text(a.Money), "and it still renders at Scale when published")

	_, err = AmountOf("abc")
	require.ErrorIs(t, err, ErrInvalid)

	_, err = AmountOf("")
	require.ErrorIs(t, err, ErrInvalid)
}

// Amount embeds Money, so it answers every decimal method: a consumer can compare,
// add and classify what it parsed without converting anything. Arithmetic takes and
// returns Money, because Amount owns the wire shape rather than the arithmetic.
func TestAmountAnswersTheDecimalMethods(t *testing.T) {
	a := NewAmount(decimal.RequireFromString("1.055"))
	require.True(t, a.IsPositive())
	require.False(t, a.IsNegative())
	require.False(t, a.IsZero())
	require.Equal(t, "2.11", a.Add(NewAmount(decimal.RequireFromString("1.055")).Money).String())
	require.True(t, a.GreaterThan(NewAmount(decimal.RequireFromString("1.0549")).Money))
	require.Equal(t, int32(-Scale), a.Exponent(),
		"NewAmount is the only rounding this family does, and it happens at the edge")
	require.Equal(t, "1.055", decimal.RequireFromString("1.055").String(),
		"a value mid-calculation is untouched")
}

func TestLeverageAndScaleAreTheContractConstants(t *testing.T) {
	require.Equal(t, 10, Scale)
	require.Equal(t, 10, Leverage)
	require.Equal(t, int64(1_000_000_000), int64(MaxAmount))
	require.Equal(t, "0", Zero.String())
	require.Equal(t, "7", FromInt(7).String())
}

// The reason this type exists at all: 0.1 is not representable in binary floating
// point, so a float quota would be wrong by the end of a busy batch.
func TestRepeatedArithmeticDoesNotDrift(t *testing.T) {
	total := Zero
	for i := 0; i < 10_000; i++ {
		total = total.Add(decimal.RequireFromString("0.1"))
	}
	require.Equal(t, "1000", total.String())
}
