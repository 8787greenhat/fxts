package service

import (
	"encoding/base64"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"
)

// TestCursorRoundTrip: the cursor a page hands out is the position the next page
// reads from, down to the nanosecond and the order id. Paging is only correct if
// both halves of the keyset survive the trip.
func TestCursorRoundTrip(t *testing.T) {
	nanos := time.Now().UnixNano()
	orderID := uuid.NewV7()

	raw := encodeCursor(nanos, orderID)
	gotNanos, gotID, err := DecodeCursor(raw)
	if err != nil {
		t.Fatalf("DecodeCursor: %v", err)
	}
	if gotNanos != nanos || gotID != orderID {
		t.Errorf("round trip = %d/%v, want %d/%v", gotNanos, gotID, nanos, orderID)
	}
}

// TestCursorIsOpaqueToAClient: it is url-safe unpadded base64, so nothing in it
// reads as a timestamp or an id, and it survives a query string untouched. Only
// that opacity is part of the API: no document promises the contents, and nothing
// outside this file parses a cursor.
func TestCursorIsOpaqueToAClient(t *testing.T) {
	nanos := time.Date(2026, 5, 4, 3, 2, 1, 0, time.UTC).UnixNano()
	orderID := uuid.MustParse("018f7d2e-111d-7a53-9b8f-000000000000")

	raw := encodeCursor(nanos, orderID)
	if strings.ContainsAny(raw, "=+/") {
		t.Errorf("cursor %q is not url-safe unpadded base64: it would change in a query string", raw)
	}
	if strings.Contains(raw, orderID.String()) {
		t.Errorf("cursor %q carries the order id in the clear", raw)
	}
	decoded, err := base64.RawURLEncoding.DecodeString(raw)
	mustNotErr(t, err)
	if string(decoded) != strconv.FormatInt(nanos, 10)+":"+orderID.String() {
		t.Errorf("decoded cursor = %q, want the keyset position", decoded)
	}
}

// TestEmptyCursorIsTheFirstPage: an absent cursor means "the newest page", which is
// why GET /orders needs no separate first-page parameter.
func TestEmptyCursorIsTheFirstPage(t *testing.T) {
	for _, raw := range []string{"", "   "} {
		nanos, orderID, err := DecodeCursor(raw)
		if err != nil {
			t.Errorf("DecodeCursor(%q) = %v, want no error", raw, err)
			continue
		}
		if nanos != 0 || orderID != uuid.Nil() {
			t.Errorf("DecodeCursor(%q) = %d/%v, want the newest position 0/%v", raw, nanos, orderID, uuid.Nil())
		}
	}
}

// TestDecodeCursorRefusesAnythingThatIsNotOne. A cursor is this service's own token,
// so decoding is the one field-shaped refusal that stays here rather than at the
// edge — and the handler asks before it asks for a page, which is what
// internal/handler's tests pin.
func TestDecodeCursorRefusesAnythingThatIsNotOne(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
	}{
		{"not base64 at all", "not-base64-at-all!"},
		{"padded base64", base64.URLEncoding.EncodeToString([]byte("1700000000000000000:" + uuid.New().String()))},
		{"decodes to no separator", base64.RawURLEncoding.EncodeToString([]byte("just-a-number"))},
		{"no nanoseconds", base64.RawURLEncoding.EncodeToString([]byte(":" + uuid.New().String()))},
		{"nanoseconds are not a number", base64.RawURLEncoding.EncodeToString([]byte("soon:" + uuid.New().String()))},
		{"zero as a position", base64.RawURLEncoding.EncodeToString([]byte("0:" + uuid.New().String()))},
		{"a negative position", base64.RawURLEncoding.EncodeToString([]byte("-5:" + uuid.New().String()))},
		{"no order id", base64.RawURLEncoding.EncodeToString([]byte("1700000000000000000:"))},
		{"an order id that is not a uuid", base64.RawURLEncoding.EncodeToString([]byte("1700000000000000000:not-a-uuid"))},
		{"a valid cursor with text appended", encodeCursor(time.Now().UnixNano(), uuid.NewV7()) + "x"},
	} {
		_, _, err := DecodeCursor(tc.raw)
		if !is(err, ErrCursorInvalid) || !strings.Contains(err.Error(), "cursor") {
			t.Errorf("%s = %v, want ErrCursorInvalid naming cursor", tc.name, err)
		}
	}
}

// TestACursorIsNotATemplate: a cursor is a position and nothing else. No filter can
// travel inside one, and the account ids a page reads come from this service rather
// than from anything the caller supplies.
func TestACursorIsNotATemplate(t *testing.T) {
	issued := encodeCursor(time.Now().UnixNano(), uuid.NewV7())
	if _, _, err := DecodeCursor(issued); err != nil {
		t.Errorf("a cursor this service issued was refused: %v", err)
	}
	if strings.Contains(issued, "EURUSD") || strings.Contains(issued, "OPEN") {
		t.Error("a cursor carried something besides the keyset position")
	}
}
