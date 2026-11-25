package service

import (
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"
	"uuid"
)

// The page cursor is trading's keyset — (created_at, order_id) of the last row a
// client was given — encoded so nobody reads it as a number to reason about. It is
// opaque on purpose: an offset would repeat or skip rows while trading keeps
// writing, and a timestamp a client can invent is a filter nobody asked for.
//
// The format is internal. Nothing outside this file parses a cursor, and no
// document promises its contents; only the string's opacity is part of the API.
const cursorSeparator = ":"

func encodeCursor(nanos int64, orderID uuid.UUID) string {
	raw := fmt.Sprintf("%d%s%s", nanos, cursorSeparator, orderID.String())
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// decodeCursor reads a cursor, or returns zero when no cursor was given: the first
// page is the newest page, so an absent cursor is not a special case to document.
func decodeCursor(raw string) (int64, uuid.UUID, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, uuid.UUID{}, nil
	}

	buf, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return 0, uuid.UUID{}, invalid("cursor", "is not a valid cursor")
	}
	nanosText, orderText, ok := strings.Cut(string(buf), cursorSeparator)
	if !ok {
		return 0, uuid.UUID{}, invalid("cursor", "is not a valid cursor")
	}
	nanos, err := strconv.ParseInt(nanosText, 10, 64)
	if err != nil || nanos <= 0 {
		return 0, uuid.UUID{}, invalid("cursor", "is not a valid cursor")
	}
	orderID, err := uuid.Parse(orderText)
	if err != nil {
		return 0, uuid.UUID{}, invalid("cursor", "is not a valid cursor")
	}
	return nanos, orderID, nil
}
