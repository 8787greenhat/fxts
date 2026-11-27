package pguuid

import (
	"testing"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"
)

// uuid.UUID is the id type everywhere in this family, and pgtype.UUID is only the
// encoding a query sends. The round trip has to be exact, because an id that arrives
// changed is a row nobody can find.
func TestToAndFromRoundTrip(t *testing.T) {
	for _, raw := range []string{
		"00000000-0000-0000-0000-000000000000",
		"11111111-2222-3333-4444-555555555555",
		"ffffffff-ffff-ffff-ffff-ffffffffffff",
		"00112233-4455-6677-8899-aabbccddeeff",
	} {
		id := uuid.MustParse(raw)
		v := To(id)
		require.True(t, v.Valid, "an id always arrives as an id")
		require.Equal(t, [16]byte(id), v.Bytes, "the bytes are the id, in the order the column holds them")

		back, err := From(v)
		require.NoError(t, err)
		require.Equal(t, id, back)
		require.Equal(t, raw, back.String(), "and the canonical string is the same one that went in")
	}

	// Ids generated here round trip too, which is what a repository's insert-then-read
	// test asserts.
	for range 50 {
		id := uuid.NewV7()
		back, err := From(To(id))
		require.NoError(t, err)
		require.Equal(t, id, back)
	}
}

// A NULL says no row had an id at all. The zero UUID is a value a caller could look
// up, so reading a NULL as zeroes would answer a query about an account that does not
// exist.
func TestFromRefusesANull(t *testing.T) {
	id, err := From(pgtype.UUID{})
	require.ErrorIs(t, err, ErrNull)
	require.Equal(t, uuid.Nil(), id, "and no id is handed back to apply")

	// Valid false with bytes in it is still a NULL: validity is the flag, not the
	// contents.
	id, err = From(pgtype.UUID{Bytes: [16]byte{1, 2, 3}})
	require.ErrorIs(t, err, ErrNull)
	require.Equal(t, uuid.Nil(), id)

	// The error is one error, so a repository's wrapping still answers errors.Is.
	require.ErrorContains(t, err, "NULL")
}

// MustFrom is for the columns whose schema says are not NULL: a NULL there is a row
// that contradicts the schema, and a zero id that matches nothing is a quieter failure
// than a process that says which column lied.
func TestMustFromFailsLoudlyOnANull(t *testing.T) {
	require.Equal(t, uuid.MustParse("7f3b1c2d-0000-4000-8000-000000000000"),
		MustFrom(To(uuid.MustParse("7f3b1c2d-0000-4000-8000-000000000000"))))

	require.PanicsWithValue(t, "pguuid: NULL where a uuid was required: "+ErrNull.Error(), func() {
		MustFrom(pgtype.UUID{})
	})
}

// An id that may not exist becomes NULL, so a row without something to point at
// stores nothing rather than an id of zeroes a caller could look up.
func TestNullableTurnsTheZeroIDIntoNULL(t *testing.T) {
	v := Nullable(uuid.Nil())
	require.False(t, v.Valid, "an id of zeroes is a row that points at nothing")
	require.Zero(t, v.Bytes)

	id := uuid.NewV7()
	v = Nullable(id)
	require.True(t, v.Valid)
	require.Equal(t, [16]byte(id), v.Bytes)

	// Reading it back is the same asymmetry a repository has to know about: NULL is an
	// error to From, which is how a caller is told the pointer was empty.
	_, err := From(Nullable(uuid.Nil()))
	require.ErrorIs(t, err, ErrNull)
	back, err := From(Nullable(id))
	require.NoError(t, err)
	require.Equal(t, id, back)
}

// A slice of parameters is what an IN list needs: pgx passes a slice of uuid
// parameters rather than one array, and the cast is what keeps the plan using the
// index.
func TestToSliceKeepsOrderAndTypes(t *testing.T) {
	ids := []uuid.UUID{uuid.NewV7(), uuid.NewV7(), uuid.NewV7()}
	got := ToSlice(ids)
	require.Len(t, got, len(ids))
	for i, v := range got {
		require.True(t, v.Valid, "an IN list of ids has no NULLs in it")
		require.Equal(t, [16]byte(ids[i]), v.Bytes, "and the order is the order the caller wrote")
	}

	require.Equal(t, []pgtype.UUID{}, ToSlice(nil), "no ids is an empty list, not nil, which is what an IN () needs to be")

	// One id is still a slice, because the query shape is the same.
	one := []uuid.UUID{uuid.NewV7()}
	require.Equal(t, []pgtype.UUID{To(one[0])}, ToSlice(one))
}

// Text is what an optional API field needs: a string a caller can put straight into
// JSON, and "" where the column was NULL, rather than a string of zeroes that looks
// like an id.
func TestTextRendersTheCanonicalString(t *testing.T) {
	raw := "0e8a6b1c-4d2f-4a55-9c77-1b3f0a2d8e41"
	require.Equal(t, raw, Text(To(uuid.MustParse(raw))))

	require.Equal(t, "", Text(pgtype.UUID{}), "a NULL renders as nothing, not as zeroes")
	require.Equal(t, "00000000-0000-0000-0000-000000000000", Text(pgtype.UUID{Bytes: [16]byte{}, Valid: true}),
		"an id of zeroes that is present renders as itself: Nullable wrote it as NULL, and a column that holds zeroes is a different thing")

	// Uppercase input arrives lowercase, which is the form a caller's parser expects.
	require.Equal(t, "abcdef01-2345-6789-abcd-ef0123456789",
		Text(To(uuid.MustParse("ABCDEF01-2345-6789-ABCD-EF0123456789"))))
}

// The conversions are the whole family's answer to "what is a NULL uuid", so no
// service keeps a private helper with its own idea.
func TestErrIsNullNamed(t *testing.T) {
	require.Error(t, ErrNull)
	require.Contains(t, ErrNull.Error(), "NULL")
}
