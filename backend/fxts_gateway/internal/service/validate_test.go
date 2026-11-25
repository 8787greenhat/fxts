package service

import (
	"strings"
	"testing"

	"fxts_gateway/internal/model"
)

func TestValidateUsername(t *testing.T) {
	valid := map[string]string{
		"alice":                            "alice",
		"ALICE":                            "alice", // normalized to lowercase
		"a_b":                              "a_b",
		"d.1":                              "d.1",
		"x-y":                              "x-y",
		"abc":                              "abc",
		"abcdefghijklmnopqrstuvwxyzabcdef": "abcdefghijklmnopqrstuvwxyzabcdef", // 32 chars
	}
	for in, want := range valid {
		got, err := validateUsername(in)
		if err != nil {
			t.Errorf("validateUsername(%q) = error %v, want %q", in, err, want)
			continue
		}
		if got != want {
			t.Errorf("validateUsername(%q) = %q, want %q", in, got, want)
		}
	}

	for _, in := range []string{"", "ab", "abcdefghijklmnopqrstuvwxyzabcdefghi", "a b", "a@b", "a/b", "a!b", "abé", "a b c"} {
		got, err := validateUsername(in)
		if err == nil {
			t.Errorf("validateUsername(%q) = %q, want an error", in, got)
		}
	}
}

func TestValidateUsernameErrorNamesField(t *testing.T) {
	_, err := validateUsername("a b")
	validation, ok := err.(*ValidationError)
	if !ok {
		t.Fatalf("want *ValidationError, got %T (%v)", err, err)
	}
	if validation.Field != "username" {
		t.Errorf("Field = %q, want username", validation.Field)
	}
}

func TestValidateEmail(t *testing.T) {
	for _, in := range []string{"a@b.co", "Alice@Example.com", "first.last+tag@sub.example.co.uk", "x@y.z"} {
		if _, err := validateEmail(in); err != nil {
			t.Errorf("validateEmail(%q) = %v, want accepted", in, err)
		}
	}

	// The stored form is kept as given; uniqueness is enforced elsewhere.
	got, err := validateEmail("Alice@Example.com")
	if err != nil {
		t.Fatalf("validateEmail: %v", err)
	}
	if got != "Alice@Example.com" {
		t.Errorf("validateEmail = %q, want the address as given", got)
	}

	for _, in := range []string{"", "nope", "@example.com", "alice@", "a@b", "a@@b.com", "a..b@example.com", "a@b.", "a@.com"} {
		if _, err := validateEmail(in); err == nil {
			t.Errorf("validateEmail(%q) accepted, want an error", in)
		}
	}

	// RFC 5321's practical limit is 254 characters, inclusive.
	if _, err := validateEmail(repeat('x', 248) + "@e.com"); err != nil { // 254 chars
		t.Errorf("254-char email rejected (%v), want accepted", err)
	}
	if _, err := validateEmail(repeat('x', 249) + "@e.com"); err == nil { // 255 chars
		t.Error("255-char email accepted, want rejected")
	}
}

func TestValidatePassword(t *testing.T) {
	if err := validatePassword("eightchar"); err != nil {
		t.Errorf("validatePassword(8 chars) = %v, want accepted", err)
	}
	if err := validatePassword(repeat('x', 72)); err != nil {
		t.Errorf("validatePassword(72 chars) = %v, want accepted", err)
	}
	for _, in := range []string{"", "sevench", repeat('x', 73), repeat('x', 5000)} {
		if err := validatePassword(in); err == nil {
			t.Errorf("validatePassword(len %d) accepted, want an error", len(in))
		}
	}
}

func repeat(b byte, n int) string {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return string(out)
}

// The validators below are fxts_trading's rules, copied rather than negotiated: a
// value refused here never reaches a topic, so the client learns it from a 422 that
// names the field instead of from a dead-letter queue nobody reads. The one place
// they may not drift is the wire contract — see docs/API.md.

func TestValidateAlias(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"Main", "Main"},
		{"  Main  ", "Main"}, // trimmed, and the case the user typed is kept
		{"main", "main"},
		{"Ünïcode ✓", "Ünïcode ✓"},
		{"M", "M"}, // the floor is one character
		{repeat('x', maxAliasLen), repeat('x', maxAliasLen)}, // the ceiling
		{"\tMain\n", "Main"}, // surrounding whitespace is not part of the name
	} {
		got, err := validateAlias(tc.in)
		if err != nil {
			t.Errorf("validateAlias(%q) = %v, want %q", tc.in, err, tc.want)
			continue
		}
		if got != tc.want {
			t.Errorf("validateAlias(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	for _, in := range []string{
		"", "   ", "\t\n",
		repeat('x', maxAliasLen+1),
		"bad\x00name", "bad\nname", "bad\x1fname", // control characters split a list apart
	} {
		_, err := validateAlias(in)
		if !isValidation(err) || !strings.Contains(err.Error(), "alias") {
			t.Errorf("validateAlias(%q) = %v, want a failure naming alias", in, err)
		}
	}
}

func TestValidateSymbol(t *testing.T) {
	for _, in := range []string{"EURUSD", "GBPJPY", "USDCAD", "AUDNZD", "XYZABCD", "ABCDEFGHI"} {
		if got, err := validateSymbol(in); err != nil || got != in {
			t.Errorf("validateSymbol(%q) = %q %v, want accepted", in, got, err)
		}
	}

	// fxts_trading's CHECK is ^[A-Z]{6,9}$: no lowercase, no digits, no padding, and
	// nothing shorter than a six-letter instrument code.
	for _, in := range []string{"", "eurusd", "EurUsd", "EUR", "EURU", "EURUSD1", "EUR USD", "EURUSD.", "ABCDEFGHIJ"} {
		_, err := validateSymbol(in)
		if !isValidation(err) || !strings.Contains(err.Error(), "symbol") {
			t.Errorf("validateSymbol(%q) = %v, want a failure naming symbol", in, err)
		}
	}
}

func TestValidateSide(t *testing.T) {
	// The API accepts either case and answers trading's uppercase spelling.
	for _, tc := range []struct{ in, want string }{
		{"buy", "BUY"}, {"BUY", "BUY"}, {"Buy", "BUY"},
		{"sell", "SELL"}, {"SELL", "SELL"},
	} {
		got, err := validateSide(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("validateSide(%q) = %q %v, want %q", tc.in, got, err, tc.want)
		}
	}
	for _, in := range []string{"", "long", "short", "b", "buy sell"} {
		_, err := validateSide(in)
		if !isValidation(err) || !strings.Contains(err.Error(), "side") {
			t.Errorf("validateSide(%q) = %v, want a failure naming side", in, err)
		}
	}
}

func TestValidateAmount(t *testing.T) {
	for _, in := range []int64{1, 1000, model.MaxOrderAmount} {
		if got, err := validateAmount(in); err != nil || got != in {
			t.Errorf("validateAmount(%d) = %d %v, want accepted", in, got, err)
		}
	}
	// Zero and negative amounts are not "no order": a command with an amount trading
	// cannot fill is a rejected order nobody sees.
	for _, in := range []int64{0, -1, -1000, model.MaxOrderAmount + 1} {
		_, err := validateAmount(in)
		if !isValidation(err) || !strings.Contains(err.Error(), "amount") {
			t.Errorf("validateAmount(%d) = %v, want a failure naming amount", in, err)
		}
	}
}

func TestValidateAction(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"place", model.ActionPlace}, {"PLACE", model.ActionPlace},
		{"close", model.ActionClose}, {"Close", model.ActionClose},
	} {
		got, err := validateAction(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("validateAction(%q) = %q %v, want %q", tc.in, got, err, tc.want)
		}
	}
	// An absent action is refused rather than defaulted: guessing "place" would turn
	// a client's typo into an order.
	for _, in := range []string{"", "amend", "cancel", "place_order", "close position"} {
		_, err := validateAction(in)
		if !isValidation(err) || !strings.Contains(err.Error(), "action") {
			t.Errorf("validateAction(%q) = %v, want a failure naming action", in, err)
		}
	}
}

func TestTradingStatus(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"open", "OPEN"}, {"OPEN", "OPEN"}, {"closed", "CLOSED"}, {"Closed", "CLOSED"},
	} {
		got, err := tradingStatus(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("tradingStatus(%q) = %q %v, want %q", tc.in, got, err, tc.want)
		}
	}
	// "pending" is this service's answer for a command that has not landed yet. It is
	// never a row in gateway_orders, so filtering on it could only ever answer empty.
	for _, in := range []string{"", "pending", "cancelled", "rejected", "filled"} {
		_, err := tradingStatus(in)
		if !isValidation(err) || !strings.Contains(err.Error(), "status") {
			t.Errorf("tradingStatus(%q) = %v, want a failure naming status", in, err)
		}
	}
}

func TestValidateLimit(t *testing.T) {
	// An absent ?limit is the default page, not zero rows.
	if got, err := validateLimit(0); err != nil || got != defaultOrderLimit {
		t.Errorf("validateLimit(0) = %d %v, want the default %d", got, err, defaultOrderLimit)
	}
	for _, in := range []int{1, 25, defaultOrderLimit, maxOrderLimit} {
		if got, err := validateLimit(in); err != nil || got != in {
			t.Errorf("validateLimit(%d) = %d %v, want %d", in, got, err, in)
		}
	}
	// A page a client asked for and could not tell apart from the default would make
	// paging depend on a value nobody chose.
	for _, in := range []int{-1, -100, maxOrderLimit + 1, 1_000_000} {
		_, err := validateLimit(in)
		if !isValidation(err) || !strings.Contains(err.Error(), "limit") {
			t.Errorf("validateLimit(%d) = %v, want a failure naming limit", in, err)
		}
	}
}

func TestValidateBalance(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"1000", "1000"},
		{"  1000  ", "1000"},
		{"1000.0000000000", "1000.0000000000"}, // trading's 10 fixed decimals
		{"0", "0"},                             // a zero seed is a real account with nothing in it
		{"0.5", "0.5"},
	} {
		got, err := validateBalance(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("validateBalance(%q) = %q %v, want %q", tc.in, got, err, tc.want)
		}
	}
	// The seed becomes quota as well as balance, so a malformed one is a broken
	// account rather than a typo: this is cmd/accountctl's only chance to catch it.
	for _, in := range []string{"", "   ", "-1", "-0.5", "1.", ".5", "1e3", "1,000", "abc", "1.00000000000", repeat('9', 29)} {
		_, err := validateBalance(in)
		if !isValidation(err) || !strings.Contains(err.Error(), "balance") {
			t.Errorf("validateBalance(%q) = %v, want a failure naming balance", in, err)
		}
	}
}
