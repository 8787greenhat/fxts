package model

import (
	"encoding/json"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

func TestParseJSONAcceptsBothWireShapes(t *testing.T) {
	for _, raw := range []json.RawMessage{
		json.RawMessage(`1.08500`),
		json.RawMessage(`"1.08500"`),
	} {
		got, err := ParseJSON(raw)
		require.NoError(t, err)
		require.True(t, got.Equal(decimal.RequireFromString("1.08500")),
			"both shapes must decode to the same exact value, not to two roundings of it")
	}
}

func TestParseJSONRejectsWhatItCannotStore(t *testing.T) {
	for _, raw := range []json.RawMessage{
		json.RawMessage(``),
		json.RawMessage(`null`),
		json.RawMessage(`"EURUSD"`),
		json.RawMessage(`1e999999`),
		json.RawMessage(`NaN`),
		json.RawMessage(`Infinity`),
	} {
		_, err := ParseJSON(raw)
		require.ErrorIs(t, err, ErrInvalid, "raw %s", string(raw))
	}
}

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
		require.Equal(t, want.String(), back.String(),
			"numeric is coefficient×10^exponent, the same shape decimal holds, so nothing rounds")
	}
}

func TestFromNumericRefusesNonFiniteValues(t *testing.T) {
	_, err := FromNumeric(pgtype.Numeric{})
	require.ErrorIs(t, err, ErrInvalid, "a NULL numeric is not a balance")

	_, err = FromNumeric(pgtype.Numeric{NaN: true, Valid: true})
	require.ErrorIs(t, err, ErrInvalid)

	_, err = FromNumeric(pgtype.Numeric{
		InfinityModifier: pgtype.Infinity,
		Int:              decimal.RequireFromString("1").Coefficient(),
		Valid:            true,
	})
	require.ErrorIs(t, err, ErrInvalid,
		"±Inf in a balance column would make every later comparison a lie")
}

func TestTextIsFixedAtTenDecimals(t *testing.T) {
	require.Equal(t, "1.0850000000", Text(decimal.RequireFromString("1.085")))
	require.Equal(t, "-1.0850000000", Text(decimal.RequireFromString("-1.085")))
	require.Equal(t, "1000000000.0000000000", Text(FromInt(MaxAmount)))

	// numeric(38,10) cannot hold anything finer than this, so a consumer cannot be
	// surprised by a value we never had.
	require.Equal(t, "0.0000000000", Text(decimal.RequireFromString("0.00000000004")))
}

func TestBatchedArithmeticDoesNotDrift(t *testing.T) {
	// The reason this type exists: 0.1 is not representable in binary floating
	// point, so a float quota would be wrong by the end of a busy batch.
	total := Zero
	for i := 0; i < 10_000; i++ {
		total = total.Add(decimal.RequireFromString("0.1"))
	}
	require.Equal(t, "1000", total.String())
}
