package handler

import (
	"errors"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
	"net/url"
	"strings"
	"testing"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// Every rule here is a request's shape, decided without reading anything, which is
// why it lives at the edge. Each case pins both halves of the answer a client gets:
// which field, and why (see docs/fxts_gateway/API.md).

// repeat builds a value of an exact length, so a boundary is a boundary rather than
// a count someone has to work out from a literal.
func repeat(b byte, n int) string {
	out := make([]byte, n)
	for i := range out {
		out[i] = b
	}
	return string(out)
}

// validationOf fails unless err names the field and reason the case expects.
func validationOf(t *testing.T, err error, wantField, wantReason string) {
	t.Helper()
	var validation *ValidationError
	if !errors.As(err, &validation) {
		t.Fatalf("err = %v (%T), want a *ValidationError", err, err)
	}
	if validation.Field != wantField {
		t.Errorf("Field = %q, want %q", validation.Field, wantField)
	}
	if validation.Reason != wantReason {
		t.Errorf("Reason = %q, want %q", validation.Reason, wantReason)
	}
	// The message is what the response body carries, so it says both.
	if validation.Error() != wantField+" "+wantReason {
		t.Errorf("Error() = %q, want %q", validation.Error(), wantField+" "+wantReason)
	}
}

func TestValidateUsername(t *testing.T) {
	for in, want := range map[string]string{
		"alice":                            "alice",
		"ALICE":                            "alice", // normalized to lowercase
		"a_b":                              "a_b",
		"d.1":                              "d.1",
		"x-y":                              "x-y",
		"abc":                              "abc",
		"abcdefghijklmnopqrstuvwxyzabcdef": "abcdefghijklmnopqrstuvwxyzabcdef", // 32 chars
	} {
		got, err := ValidateUsername(in)
		if err != nil {
			t.Errorf("ValidateUsername(%q) = error %v, want %q", in, err, want)
			continue
		}
		if got != want {
			t.Errorf("ValidateUsername(%q) = %q, want %q", in, got, want)
		}
	}

	for _, in := range []string{"", "ab", "abcdefghijklmnopqrstuvwxyzabcdefghi", "a b", "a@b", "a/b", "a!b", "abé"} {
		if got, err := ValidateUsername(in); err == nil {
			t.Errorf("ValidateUsername(%q) = %q, want an error", in, got)
		}
	}

	validationOf(t, errOf(t, func() error { _, err := ValidateUsername("a b"); return err }),
		"username", "may only contain letters, digits, '.', '_' and '-'")
	validationOf(t, errOf(t, func() error { _, err := ValidateUsername("ab"); return err }),
		"username", "must be 3-32 characters")
}

func TestValidateEmail(t *testing.T) {
	for _, in := range []string{"a@b.co", "Alice@Example.com", "first.last+tag@sub.example.co.uk", "x@y.z"} {
		if _, err := ValidateEmail(in); err != nil {
			t.Errorf("ValidateEmail(%q) = %v, want accepted", in, err)
		}
	}

	// The stored form is kept as given; uniqueness is the index's answer, so casing
	// is free to vary in what is stored.
	got, err := ValidateEmail("Alice@Example.com")
	if err != nil {
		t.Fatalf("ValidateEmail: %v", err)
	}
	if got != "Alice@Example.com" {
		t.Errorf("ValidateEmail = %q, want the address as given", got)
	}

	for _, in := range []string{"", "nope", "@example.com", "alice@", "a@b", "a@@b.com", "a..b@example.com", "a@b.", "a@.com"} {
		if _, err := ValidateEmail(in); err == nil {
			t.Errorf("ValidateEmail(%q) accepted, want an error", in)
		}
	}

	// RFC 5321's practical limit is 254 characters, inclusive.
	if _, err := ValidateEmail(repeat('x', 248) + "@e.com"); err != nil { // 254 chars
		t.Errorf("254-char email rejected (%v), want accepted", err)
	}
	if _, err := ValidateEmail(repeat('x', 249) + "@e.com"); err == nil { // 255 chars
		t.Error("255-char email accepted, want rejected")
	}
}

// TestValidatePassword: bcrypt truncates at 72 bytes, so length is the only strength
// a rule here can enforce, and the ceiling refuses rather than shortening what the
// caller typed (see docs/fxts_gateway/AUTH.md).
func TestValidatePassword(t *testing.T) {
	if err := ValidatePassword("eightchar"); err != nil {
		t.Errorf("ValidatePassword(8 chars) = %v, want accepted", err)
	}
	if err := ValidatePassword(repeat('x', 72)); err != nil {
		t.Errorf("ValidatePassword(72 chars) = %v, want accepted", err)
	}
	for _, in := range []string{"", "sevench", repeat('x', 73), repeat('x', 5000)} {
		if err := ValidatePassword(in); err == nil {
			t.Errorf("ValidatePassword(len %d) accepted, want an error", len(in))
		}
	}
}

// TestValidateCredentialRefusesOnlyWhatLoginCannotWorkWithout. Nothing else is
// checked here: an unknown username still costs a bcrypt comparison, so a login body
// is only refused when it names nothing to compare.
func TestValidateCredentialRefusesOnlyWhatLoginCannotWorkWithout(t *testing.T) {
	cred := model.Credential{Username: "someone", Password: "longenough"}
	if got, err := ValidateCredential(cred); err != nil || got != cred {
		t.Errorf("ValidateCredential = %+v, %v, want the pair unchanged and no error", got, err)
	}
	// A password of any length is compared: the answer for a wrong one is the same
	// whatever its length, so checking length here would tell a caller more about
	// the account than the endpoint is allowed to.
	if _, err := ValidateCredential(model.Credential{Username: "someone", Password: "short"}); err != nil {
		t.Errorf("ValidateCredential with a short password = %v, want accepted", err)
	}

	validationOf(t, errOf(t, func() error {
		_, err := ValidateCredential(model.Credential{Password: "longenough"})
		return err
	}), "username", "is required")
	validationOf(t, errOf(t, func() error {
		_, err := ValidateCredential(model.Credential{Username: "someone"})
		return err
	}), "password", "is required")
}

// TestValidateAdminSeed: cmd/server's ADMIN_* pair is held to the same rules a
// signup is, and the username arrives normalized for the row it seeds.
func TestValidateAdminSeed(t *testing.T) {
	got, err := ValidateAdminSeed("Root", "longenough")
	if err != nil || got != "root" {
		t.Errorf("ValidateAdminSeed = %q, %v, want \"root\" and no error", got, err)
	}
	if _, err := ValidateAdminSeed("ro", "longenough"); !isValidation(err) {
		t.Errorf("ValidateAdminSeed(\"ro\") = %v, want a failure naming username", err)
	}
	if _, err := ValidateAdminSeed("root", "short"); !isValidation(err) {
		t.Errorf("ValidateAdminSeed(short password) = %v, want a failure naming password", err)
	}
}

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
		got, err := ValidateAlias(tc.in)
		if err != nil {
			t.Errorf("ValidateAlias(%q) = %v, want %q", tc.in, err, tc.want)
			continue
		}
		if got != tc.want {
			t.Errorf("ValidateAlias(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	for _, in := range []string{
		"", "   ", "\t\n",
		repeat('x', maxAliasLen+1),
		"bad\x00name", "bad\nname", "bad\x1fname", // control characters split a list apart
	} {
		if _, err := ValidateAlias(in); !isValidation(err) || !strings.Contains(err.Error(), "alias") {
			t.Errorf("ValidateAlias(%q) = %v, want a failure naming alias", in, err)
		}
	}
}

// TestValidateAliasLengthCountsCharactersNotBytes: the ceiling is a count of the
// characters a user sees in the list, not of the bytes their editor wrote.
func TestValidateAliasLengthCountsCharactersNotBytes(t *testing.T) {
	cjk := strings.Repeat("账", maxAliasLen)
	if _, err := ValidateAlias(cjk); err != nil {
		t.Errorf("%d CJK characters refused (%v), want accepted", maxAliasLen, err)
	}
	if _, err := ValidateAlias(cjk + "账"); err == nil {
		t.Errorf("%d CJK characters accepted, want refused", maxAliasLen+1)
	}
}

// TestTradingValidationMatchesTradingContract. The validators below are
// fxts_trading's rules, copied rather than negotiated: a value refused here never
// reaches a topic, so the client learns it from a 422 that names the field instead
// of from a dead-letter queue nobody reads. The one place they may not drift is the
// wire contract — see docs/fxts_gateway/API.md.

func TestValidateSymbol(t *testing.T) {
	for _, in := range []string{"EURUSD", "GBPJPY", "USDCAD", "AUDNZD", "XYZABCD", "ABCDEFGHI"} {
		if got, err := ValidateSymbol(in); err != nil || got != in {
			t.Errorf("ValidateSymbol(%q) = %q %v, want accepted", in, got, err)
		}
	}

	// fxts_trading's CHECK is ^[A-Z]{6,9}$: no lowercase, no digits, no padding, and
	// nothing shorter than a six-letter instrument code.
	for _, in := range []string{"", "eurusd", "EurUsd", "EUR", "EURU", "EURUSD1", "EUR USD", "EURUSD.", "ABCDEFGHIJ"} {
		if _, err := ValidateSymbol(in); !isValidation(err) || !strings.Contains(err.Error(), "symbol") {
			t.Errorf("ValidateSymbol(%q) = %v, want a failure naming symbol", in, err)
		}
	}
}

// TestValidateSideAnswersTheAPIsWord: the handler hands down the lowercase side the
// API documents; fxts_trading's BUY and SELL are the service's translation at the
// topic, not this package's business.
func TestValidateSideAnswersTheAPIsWord(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"buy", model.SideBuy},
		{"BUY", model.SideBuy},
		{"Buy", model.SideBuy},
		{"sell", model.SideSell},
		{"SELL", model.SideSell},
	} {
		got, err := ValidateSide(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("ValidateSide(%q) = %q %v, want %q", tc.in, got, err, tc.want)
		}
	}
	for _, in := range []string{"", "long", "short", "b", "buy sell"} {
		if _, err := ValidateSide(in); !isValidation(err) || !strings.Contains(err.Error(), "side") {
			t.Errorf("ValidateSide(%q) = %v, want a failure naming side", in, err)
		}
	}
}

func TestValidateAmount(t *testing.T) {
	for _, in := range []int64{1, 1000, wire.MaxAmount} {
		if got, err := ValidateAmount(in); err != nil || got != in {
			t.Errorf("ValidateAmount(%d) = %d %v, want accepted", in, got, err)
		}
	}
	// Zero and negative amounts are not "no order": a command with an amount trading
	// cannot fill is a rejected order nobody sees.
	for _, in := range []int64{0, -1, -1000, wire.MaxAmount + 1} {
		if _, err := ValidateAmount(in); !isValidation(err) || !strings.Contains(err.Error(), "amount") {
			t.Errorf("ValidateAmount(%d) = %v, want a failure naming amount", in, err)
		}
	}
}

func TestValidateAction(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"place", model.ActionPlace},
		{"PLACE", model.ActionPlace},
		{"close", model.ActionClose},
		{"Close", model.ActionClose},
	} {
		got, err := ValidateAction(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("ValidateAction(%q) = %q %v, want %q", tc.in, got, err, tc.want)
		}
	}
	// An absent action is refused rather than defaulted: guessing "place" would turn
	// a client's typo into an order.
	for _, in := range []string{"", "amend", "cancel", "place_order", "close position"} {
		if _, err := ValidateAction(in); !isValidation(err) || !strings.Contains(err.Error(), "action") {
			t.Errorf("ValidateAction(%q) = %v, want a failure naming action", in, err)
		}
	}
}

// TestValidateStatus: "pending" is this gateway's answer for a command trading has
// not applied yet. It is never a row in gateway_orders, so filtering on it could
// only ever answer empty — which is why it is refused rather than accepted quietly.
func TestValidateStatus(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"open", model.OrderOpen},
		{"OPEN", model.OrderOpen},
		{"closed", model.OrderClosed},
		{"Closed", model.OrderClosed},
	} {
		got, err := ValidateStatus(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("ValidateStatus(%q) = %q %v, want %q", tc.in, got, err, tc.want)
		}
	}
	for _, in := range []string{"", "pending", "cancelled", "rejected", "filled"} {
		if _, err := ValidateStatus(in); !isValidation(err) || !strings.Contains(err.Error(), "status") {
			t.Errorf("ValidateStatus(%q) = %v, want a failure naming status", in, err)
		}
	}
}

func TestValidateLimit(t *testing.T) {
	// An absent ?limit is the default page, not zero rows.
	if got, err := ValidateLimit(0); err != nil || got != model.DefaultOrderLimit {
		t.Errorf("ValidateLimit(0) = %d %v, want the default %d", got, err, model.DefaultOrderLimit)
	}
	for _, in := range []int{1, 25, model.DefaultOrderLimit, model.MaxOrderLimit} {
		if got, err := ValidateLimit(in); err != nil || got != in {
			t.Errorf("ValidateLimit(%d) = %d %v, want %d", in, got, err, in)
		}
	}
	// A page a client asked for and could not tell apart from the default would make
	// paging depend on a value nobody chose.
	for _, in := range []int{-1, -100, model.MaxOrderLimit + 1, 1_000_000} {
		if _, err := ValidateLimit(in); !isValidation(err) || !strings.Contains(err.Error(), "limit") {
			t.Errorf("ValidateLimit(%d) = %v, want a failure naming limit", in, err)
		}
	}
}

// The answers are the contract's rendering, not the text that was typed: a seed of
// "1000" and one of "1000.0000000000" are the same money, and what reaches the topic
// is the fixed-scale spelling fxts_trading's own producers use
// (docs/adr/fxts_common/0005).
func TestValidateBalance(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"1000", "1000.0000000000"},
		{"  1000  ", "1000.0000000000"},
		{"1000.0000000000", "1000.0000000000"}, // trading's 10 fixed decimals
		{"0", "0.0000000000"},                  // a zero seed is a real account with nothing in it
		{"0.5", "0.5000000000"},
		{"1000000000", "1000000000.0000000000"}, // the contract's ceiling is allowed
	} {
		got, err := ValidateBalance(tc.in)
		if err != nil || wire.Text(got.Money) != tc.want {
			t.Errorf("ValidateBalance(%q) = %q %v, want %q", tc.in, wire.Text(got.Money), err, tc.want)
		}
	}
	// The seed becomes quota as well as balance, so a malformed one is a broken
	// account rather than a typo: this is cmd/accountctl's only chance to catch it.
	for _, in := range []string{
		"", "   ", "-1", "-0.5", "1.", ".5", "1e3", "1,000", "abc", "1.00000000000",
		"1000000001", repeat('9', 29),
	} {
		if _, err := ValidateBalance(in); !isValidation(err) || !strings.Contains(err.Error(), "balance") {
			t.Errorf("ValidateBalance(%q) = %v, want a failure naming balance", in, err)
		}
	}
}

// TestOrderCommandShapes: POST /orders has two shapes, and the fields the other
// action needs are refused rather than ignored. Quietly dropping order_id from a
// place would leave the caller believing its order was tied to an existing one;
// quietly ignoring a symbol on a close would look like a request the gateway
// understood.
func TestOrderCommandShapes(t *testing.T) {
	accountID := uuid.New()
	orderID := uuid.New()

	place := func() model.OrderCommandRequest {
		return model.OrderCommandRequest{
			Action:    model.ActionPlace,
			AccountID: accountID,
			Symbol:    "EURUSD",
			Side:      "buy",
			Amount:    1000,
		}
	}
	close := func() model.OrderCommandRequest {
		return model.OrderCommandRequest{Action: model.ActionClose, AccountID: accountID, OrderID: orderID}
	}

	got, err := validateOrderCommand(place())
	if err != nil {
		t.Fatalf("a place with every field it needs = %v, want accepted", err)
	}
	if got.Side != model.SideBuy || got.Symbol != "EURUSD" || got.Amount != 1000 {
		t.Errorf("a place normalized to %+v, want the fields the service publishes", got)
	}
	if _, err := validateOrderCommand(close()); err != nil {
		t.Errorf("a close with every field it needs = %v, want accepted", err)
	}

	cases := []struct {
		name       string
		req        model.OrderCommandRequest
		field, why string
	}{
		{"no action", without(func(r *model.OrderCommandRequest) { r.Action = "" }, place()), "action", `must be "place" or "close"`},
		{"an action that is not one", without(func(r *model.OrderCommandRequest) { r.Action = "cancel" }, place()), "action", `must be "place" or "close"`},
		{"no account", without(func(r *model.OrderCommandRequest) { r.AccountID = uuid.Nil() }, place()), "account_id", "is required"},
		{"an order_id on a place", without(func(r *model.OrderCommandRequest) { r.OrderID = orderID }, place()), "order_id", "belongs to close only"},
		{"no symbol on a place", without(func(r *model.OrderCommandRequest) { r.Symbol = "" }, place()), "symbol", "must be 6-9 uppercase letters, such as EURUSD"},
		{"no side on a place", without(func(r *model.OrderCommandRequest) { r.Side = "" }, place()), "side", `must be "buy" or "sell"`},
		{"no amount on a place", without(func(r *model.OrderCommandRequest) { r.Amount = 0 }, place()), "amount", "must be greater than zero"},
		{"no order_id on a close", without(func(r *model.OrderCommandRequest) { r.OrderID = uuid.Nil() }, close()), "order_id", "is required when action is close"},
		{"a symbol on a close", without(func(r *model.OrderCommandRequest) { r.Symbol = "EURUSD" }, close()), "symbol", "belongs to place only"},
		{"a side on a close", without(func(r *model.OrderCommandRequest) { r.Side = "buy" }, close()), "side", "belongs to place only"},
		{"an amount on a close", without(func(r *model.OrderCommandRequest) { r.Amount = 1 }, close()), "amount", "belongs to place only"},
	}
	for _, tc := range cases {
		_, err := validateOrderCommand(tc.req)
		validationOf(t, err, tc.field, tc.why)
	}
}

// TestQueryParameters: each parameter is read into the value the endpoint asks the
// service for, and a parameter the client mangled is named rather than guessed at.
func TestQueryParameters(t *testing.T) {
	accountID := uuid.New()

	if got, err := queryLimit(queryOf("limit", "")); err != nil || got != model.DefaultOrderLimit {
		t.Errorf("queryLimit(absent) = %d %v, want the default %d", got, err, model.DefaultOrderLimit)
	}
	if got, err := queryLimit(queryOf("limit", "25")); err != nil || got != 25 {
		t.Errorf("queryLimit(25) = %d %v, want 25", got, err)
	}
	validationOf(t, errOf(t, func() error { _, err := queryLimit(queryOf("limit", "many")); return err }),
		"limit", "must be a whole number")
	validationOf(t, errOf(t, func() error { _, err := queryLimit(queryOf("limit", "201")); return err }),
		"limit", "must be 1-200")

	// Absent means false rather than an error to answer.
	if got, err := queryFlag("include_deleted", queryOf("include_deleted", "")); err != nil || got {
		t.Errorf("queryFlag(absent) = %v %v, want false and no error", got, err)
	}
	if got, err := queryFlag("include_deleted", queryOf("include_deleted", "true")); err != nil || !got {
		t.Errorf("queryFlag(true) = %v %v, want true", got, err)
	}
	validationOf(t, errOf(t, func() error {
		_, err := queryFlag("include_deleted", queryOf("include_deleted", "maybe"))
		return err
	}), "include_deleted", "must be true or false")

	if got, err := queryUUID("account_id", queryOf("account_id", "")); err != nil || got != uuid.Nil() {
		t.Errorf("queryUUID(absent) = %v %v, want the zero value and no error", got, err)
	}
	if got, err := queryUUID("account_id", queryOf("account_id", accountID.String())); err != nil || got != accountID {
		t.Errorf("queryUUID(%s) = %v %v, want it read back", accountID, got, err)
	}
	validationOf(t, errOf(t, func() error {
		_, err := queryUUID("account_id", queryOf("account_id", "not-a-uuid"))
		return err
	}), "account_id", "must be a uuid")

	// An absent filter means "not filtering on this", which is not a value to check.
	if got, err := queryText("symbol", queryOf("symbol", ""), ValidateSymbol); err != nil || got != "" {
		t.Errorf("queryText(absent) = %q %v, want empty and no error", got, err)
	}
	if got, err := queryText("status", queryOf("status", "OPEN"), ValidateStatus); err != nil || got != model.OrderOpen {
		t.Errorf("queryText(OPEN) = %q %v, want %q", got, err, model.OrderOpen)
	}
	validationOf(t, errOf(t, func() error {
		_, err := queryText("symbol", queryOf("symbol", "eurusd"), ValidateSymbol)
		return err
	}), "symbol", "must be 6-9 uppercase letters, such as EURUSD")
}

// TestCursorIsRefusedBeforeAnyPageIsRead. A cursor is the service's own opaque
// token, so only it can say whether one is real — the handler asks, and a request
// carrying something else never reaches Orders.List. It answers as a validation
// failure all the same, which is what respondServiceErr pins.
func TestCursorIsRefusedBeforeAnyPageIsRead(t *testing.T) {
	// Absent is the first page, not a cursor to decode.
	if _, _, err := service.DecodeCursor(""); err != nil {
		t.Errorf("DecodeCursor(\"\") = %v, want no error", err)
	}
	for _, in := range []string{"not-a-cursor", "!!!!", "bm90LWEtY3Vyc29y"} {
		if _, _, err := service.DecodeCursor(in); !errors.Is(err, service.ErrCursorInvalid) {
			t.Errorf("DecodeCursor(%q) = %v, want service.ErrCursorInvalid", in, err)
		}
	}
}

// errOf runs a call that has to fail, so a rule that stopped refusing is a test
// failure rather than a case that silently checks nothing.
func errOf(t *testing.T, call func() error) error {
	t.Helper()
	err := call()
	if err == nil {
		t.Fatal("accepted, want a refusal")
	}
	return err
}

// without returns req with one field unset, which is how the shapes are described:
// a body carrying one thing too little, or one thing too many.
func without(change func(*model.OrderCommandRequest), req model.OrderCommandRequest) model.OrderCommandRequest {
	change(&req)
	return req
}

// queryOf builds the query string of one request, absent meaning the parameter was
// not sent at all rather than sent empty.
func queryOf(field, value string) url.Values {
	if value == "" {
		return url.Values{}
	}
	return url.Values{field: {value}}
}

func isValidation(err error) bool {
	var validation *ValidationError
	return errors.As(err, &validation)
}
