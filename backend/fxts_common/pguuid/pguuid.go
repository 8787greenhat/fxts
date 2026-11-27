// Package pguuid converts between uuid.UUID and Postgres' uuid column type.
//
// uuid.UUID is the id type everywhere in this family — in a command payload, in an
// event, in a service's own structs — and pgtype.UUID is only ever the encoding a
// query sends or receives. The conversions live here so no service keeps a private
// helper with its own idea of what a NULL uuid means.
package pguuid

import (
	"errors"
	"uuid"

	"github.com/jackc/pgx/v5/pgtype"
)

// ErrNull says a column that should carry an id was NULL. It is an error rather
// than the zero UUID: an id of all zeroes is a value a caller could look up, and a
// NULL says no row had one at all.
var ErrNull = errors.New("pguuid: value is NULL")

// To encodes an id as a query parameter.
func To(id uuid.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: [16]byte(id), Valid: true}
}

// ToSlice encodes a run of ids, which is what an IN list needs: pgx passes a slice
// of uuid parameters rather than one array, and the cast is what keeps the plan
// using the index.
func ToSlice(ids []uuid.UUID) []pgtype.UUID {
	out := make([]pgtype.UUID, len(ids))
	for i, id := range ids {
		out[i] = To(id)
	}
	return out
}

// Nullable encodes an id that may not exist: the zero UUID becomes NULL, so a row
// without something to point at stores nothing rather than an id of zeroes.
func Nullable(id uuid.UUID) pgtype.UUID {
	if id == (uuid.UUID{}) {
		return pgtype.UUID{}
	}
	return To(id)
}

// From decodes a column. A NULL is ErrNull.
func From(v pgtype.UUID) (uuid.UUID, error) {
	if !v.Valid {
		return uuid.UUID{}, ErrNull
	}
	return uuid.UUID(v.Bytes), nil
}

// MustFrom decodes a column that cannot be NULL. It is for the columns a query
// asked for by name and whose schema says are not NULL: a NULL there is a row that
// contradicts the schema, which is worth a loud failure rather than a zero id that
// matches nothing.
func MustFrom(v pgtype.UUID) uuid.UUID {
	id, err := From(v)
	if err != nil {
		panic("pguuid: NULL where a uuid was required: " + err.Error())
	}
	return id
}

// Text renders a column as the canonical UUID string, and "" when it is NULL,
// which is what an API field that is optional needs rather than a string of zeroes.
func Text(v pgtype.UUID) string {
	if !v.Valid {
		return ""
	}
	return uuid.UUID(v.Bytes).String()
}
