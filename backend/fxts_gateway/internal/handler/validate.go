package handler

import (
	"fmt"
	"fxts_gateway/internal/model"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
	"github.com/shopspring/decimal"
)

// Every rule a request can be refused for without a database read lives here. None
// of them asks anything of a store: a value's shape is decided from the value alone,
// which is what lets this package answer before internal/service is called at all.
// What the service keeps is what only a read can decide — ownership, uniqueness, a
// live status, a role, a quota — so its first line is the read rather than a check on
// something the endpoint already settled.
//
// The names are exported because cmd/ is an edge too: cmd/server's ADMIN_* seed and
// cmd/accountctl's flags are held to these same rules rather than to a second copy of
// them, so what the API refuses and what an operator is refused is one list.
//
// Each validator also canonicalizes: it answers the spelling the endpoint then passes
// down. Lowercase usernames, trimmed aliases, the API's lowercase words for a side and
// a status. fxts_trading's own BUY and OPEN are the service's to spell — that is a
// wire translation, not a rule, and it belongs at the seam the topic is (see
// internal/service/orders.go).

// ValidationError names the offending field so the answer can carry something a
// client can act on: 422 with a message that says which field, and why.
type ValidationError struct {
	Field  string
	Reason string
}

func (e *ValidationError) Error() string {
	return e.Field + " " + e.Reason
}

func invalid(field, reason string) error {
	return &ValidationError{Field: field, Reason: reason}
}

// Accounts: the identity a public signup may choose.
const (
	minUsernameLen = 3
	maxUsernameLen = 32
	maxEmailLen    = 254 // RFC 5321's practical limit
	minPasswordLen = 8
	maxPasswordLen = 72 // bcrypt's input limit: longer passwords are rejected, not truncated
)

// usernamePattern is checked after lowercasing, so uppercase input is valid.
var usernamePattern = regexp.MustCompile(`^[a-z0-9._-]+$`)

// ValidateUsername normalizes to lowercase, which is how it is stored and matched.
// The service is handed the normalized form: nothing downstream decides casing.
func ValidateUsername(username string) (string, error) {
	normalized := strings.ToLower(username)
	if len(normalized) < minUsernameLen || len(normalized) > maxUsernameLen {
		return "", invalid("username", fmt.Sprintf("must be %d-%d characters", minUsernameLen, maxUsernameLen))
	}
	if !usernamePattern.MatchString(normalized) {
		return "", invalid("username", "may only contain letters, digits, '.', '_' and '-'")
	}
	return normalized, nil
}

// ValidateEmail checks the shape and returns the address as given. Uniqueness
// is enforced on lower(email) by the index in schema.sql, so casing is free to
// vary in the stored value.
func ValidateEmail(email string) (string, error) {
	if email == "" || len(email) > maxEmailLen {
		return "", invalid("email", fmt.Sprintf("must be 1-%d characters", maxEmailLen))
	}
	at := strings.IndexByte(email, '@')
	if at < 1 || at != strings.LastIndexByte(email, '@') || at == len(email)-1 {
		return "", invalid("email", "must look like local@domain")
	}
	local, domain := email[:at], email[at+1:]
	if strings.Contains(local, "..") {
		return "", invalid("email", "local part may not contain consecutive dots")
	}
	if !strings.Contains(domain, ".") || strings.HasPrefix(domain, ".") || strings.HasSuffix(domain, ".") {
		return "", invalid("email", "domain must contain a dot")
	}
	return email, nil
}

// ValidatePassword holds a password to its length and nothing else: bcrypt
// truncates at 72 bytes, so length is the only strength a rule here can enforce.
func ValidatePassword(password string) error {
	if len(password) < minPasswordLen {
		return invalid("password", fmt.Sprintf("must be at least %d characters", minPasswordLen))
	}
	if len(password) > maxPasswordLen {
		return invalid("password", fmt.Sprintf("must be at most %d characters", maxPasswordLen))
	}
	return nil
}

// ValidateCredential holds a login body to the two fields it cannot work without.
// Neither is checked any further: an unknown username must still cost a bcrypt
// comparison so a missing account is not distinguishable from a wrong password, and
// a password of any length is compared, since the answer for a wrong one is the same
// whatever its length (see docs/fxts_gateway/AUTH.md).
func ValidateCredential(cred model.Credential) (model.Credential, error) {
	if cred.Username == "" {
		return cred, invalid("username", "is required")
	}
	if cred.Password == "" {
		return cred, invalid("password", "is required")
	}
	return cred, nil
}

// ValidateAdminSeed checks and normalizes the ADMIN_* pair cmd/server seeds its first
// admin from. cmd/server applies it only when there is no admin yet: an environment
// that already has one is a no-op whatever its environment says, so a stale variable
// must not turn into a failed deploy.
func ValidateAdminSeed(username, password string) (string, error) {
	normalized, err := ValidateUsername(username)
	if err != nil {
		return "", err
	}
	if err := ValidatePassword(password); err != nil {
		return "", err
	}
	return normalized, nil
}

// Aliases: the label a user gives an account.
//
// aliasPattern is deliberately absent: an alias is a label, so it is allowed to be
// any text a human can read, including spaces, punctuation and non-Latin scripts.
// Only its length and the absence of control characters are checked, because a
// newline or an escape would break the log line and the list rendering the moment
// someone printed it.
const (
	minAliasLen = 1
	maxAliasLen = 40
)

// ValidateAlias trims, and keeps the case the caller typed: uniqueness compares
// lower(alias), while the stored value stays as written so the list looks like what
// the user chose.
func ValidateAlias(alias string) (string, error) {
	trimmed := strings.TrimSpace(alias)
	if n := utf8.RuneCountInString(trimmed); n < minAliasLen || n > maxAliasLen {
		return "", invalid("alias", fmt.Sprintf("must be %d-%d characters after trimming", minAliasLen, maxAliasLen))
	}
	for _, r := range trimmed {
		if unicode.IsControl(r) {
			return "", invalid("alias", "may not contain control characters")
		}
	}
	return trimmed, nil
}

// Trading values: the ones fxts_trading would refuse on its own CHECK, copied
// rather than negotiated. A value it would reject must fail here with something a
// client can read, instead of vanishing onto a topic and landing in a dead-letter
// queue. The one place they may not drift is the wire contract — see docs/fxts_gateway/API.md.

// ValidateSymbol is the contract's symbol rule (fxts_common/wire), which is
// fxts_trading's own: ^[A-Z]{6,9}$. It is case-sensitive on purpose — EURUSD and
// eurusd are not the same instrument to the service that prices them — and sharing
// the pattern is what means a symbol this edge accepts is one trading will fill
// rather than one that lands in a dead-letter queue (docs/adr/fxts_common/0004).
func ValidateSymbol(symbol string) (string, error) {
	if !wire.ValidSymbol(symbol) {
		return "", invalid("symbol", "must be 6-9 uppercase letters, such as EURUSD")
	}
	return symbol, nil
}

// ValidateSide accepts either casing and answers the API's lowercase spelling. What a
// command carries onto the topic is fxts_trading's own BUY and SELL, and that
// translation is the service's, not this one: the API keeps the shorter words a
// client would write (see internal/model/order.go).
func ValidateSide(side string) (string, error) {
	switch strings.ToLower(side) {
	case model.SideBuy:
		return model.SideBuy, nil
	case model.SideSell:
		return model.SideSell, nil
	default:
		return "", invalid("side", fmt.Sprintf("must be %q or %q", model.SideBuy, model.SideSell))
	}
}

// ValidateAmount bounds match fxts_trading's amount CHECK, which is the contract's
// ceiling: a positive integer no larger than wire.MaxAmount units of the base
// currency. Zero and negative amounts are not "no order": a command with an amount
// trading cannot fill is a rejected order nobody sees.
func ValidateAmount(amount int64) (int64, error) {
	if amount <= 0 {
		return 0, invalid("amount", "must be greater than zero")
	}
	if amount > wire.MaxAmount {
		return 0, invalid("amount", fmt.Sprintf("must be at most %d", wire.MaxAmount))
	}
	return amount, nil
}

// ValidateAction picks which of POST /orders' two shapes the body must have. An
// absent action is refused rather than defaulted: guessing "place" would turn a
// client's typo into an order.
func ValidateAction(action string) (string, error) {
	switch strings.ToLower(action) {
	case model.ActionPlace:
		return model.ActionPlace, nil
	case model.ActionClose:
		return model.ActionClose, nil
	default:
		return "", invalid("action", fmt.Sprintf("must be %q or %q", model.ActionPlace, model.ActionClose))
	}
}

// ValidateStatus accepts the two statuses a caller can filter GET /orders on and
// answers the API's lowercase spelling; the service spells them for the view.
// "pending" is refused because it is this service's answer for a command trading has
// not applied yet, never a row anything can filter on, so filtering on it could only
// ever answer empty.
func ValidateStatus(status string) (string, error) {
	switch strings.ToLower(status) {
	case model.OrderOpen:
		return model.OrderOpen, nil
	case model.OrderClosed:
		return model.OrderClosed, nil
	default:
		return "", invalid("status", fmt.Sprintf("must be %q or %q", model.OrderOpen, model.OrderClosed))
	}
}

// ValidateLimit bounds a page. An absent or zero limit is the default page, not zero
// rows, and a page outside the bounds is named rather than answered with a second
// page nobody asked for.
func ValidateLimit(limit int) (int, error) {
	if limit == 0 {
		return model.DefaultOrderLimit, nil
	}
	if limit < 1 || limit > model.MaxOrderLimit {
		return 0, invalid("limit", fmt.Sprintf("must be 1-%d", model.MaxOrderLimit))
	}
	return limit, nil
}

// balancePattern is fxts_trading's money shape: an optional sign, at most 28
// digits before the point — the numeric(38,10) column's practical limit — and at
// most 10 after it, which is the contract's scale (fxts_common/wire.Scale).
var balancePattern = regexp.MustCompile(`^-?\d{1,28}(\.\d{1,10})?$`)

// ValidateBalance checks the seed balance cmd/accountctl publishes and answers it as
// the contract's money, so the seed that reaches the topic is the exact decimal the
// operator typed rather than a string each reader parses its own way.
//
// The shape is checked before it is parsed, because a terminal should say which field
// is wrong and why rather than report what a decimal parser choked on. A negative
// seed is refused here rather than on the topic because fxts_trading rejects it too,
// and a message at the terminal is a better answer than a command nobody can see. The
// seed becomes quota as well as balance, so a malformed one is a broken account rather
// than a typo.
func ValidateBalance(balance string) (wire.Amount, error) {
	trimmed := strings.TrimSpace(balance)
	if !balancePattern.MatchString(trimmed) {
		return wire.Amount{}, invalid("balance", "must be a decimal number with at most 10 decimal places")
	}
	if strings.HasPrefix(trimmed, "-") {
		return wire.Amount{}, invalid("balance", "must not be negative")
	}
	amount, err := wire.AmountOf(trimmed)
	if err != nil {
		return wire.Amount{}, invalid("balance", err.Error())
	}
	if amount.Money.GreaterThan(decimal.NewFromInt(wire.MaxAmount)) {
		return wire.Amount{}, invalid("balance",
			fmt.Sprintf("must be at most %d", wire.MaxAmount))
	}
	return amount, nil
}

// validateOrderCommand decides which of POST /orders' two shapes the body has and
// normalizes the fields the service puts on the topic.
//
// The fields the other action needs are refused rather than ignored. A body that
// mixes them is a client mistake: quietly dropping order_id from a place would leave
// the caller believing its order was tied to an existing one, and quietly ignoring a
// symbol on a close would look like a request the gateway understood.
func validateOrderCommand(req model.OrderCommandRequest) (model.OrderCommandRequest, error) {
	action, err := ValidateAction(req.Action)
	if err != nil {
		return req, err
	}
	if req.AccountID == uuid.Nil() {
		return req, invalid("account_id", "is required")
	}
	req.Action = action

	if action == model.ActionPlace && req.OrderID != uuid.Nil() {
		return req, invalid("order_id", "belongs to "+model.ActionClose+" only")
	}
	if action == model.ActionClose {
		if req.Symbol != "" {
			return req, invalid("symbol", "belongs to "+model.ActionPlace+" only")
		}
		if req.Side != "" {
			return req, invalid("side", "belongs to "+model.ActionPlace+" only")
		}
		if req.Amount != 0 {
			return req, invalid("amount", "belongs to "+model.ActionPlace+" only")
		}
		if req.OrderID == uuid.Nil() {
			return req, invalid("order_id", "is required when action is "+model.ActionClose)
		}
		return req, nil
	}

	symbol, err := ValidateSymbol(req.Symbol)
	if err != nil {
		return req, err
	}
	side, err := ValidateSide(req.Side)
	if err != nil {
		return req, err
	}
	amount, err := ValidateAmount(req.Amount)
	if err != nil {
		return req, err
	}
	req.Symbol, req.Side, req.Amount = symbol, side, amount
	return req, nil
}

// Query parameters. Each is read into the value the endpoint asks the service for,
// and a parameter the client mangled is named rather than guessed at.

// queryLimit reads ?limit=, absent meaning the default page.
func queryLimit(values url.Values) (int, error) {
	raw := values.Get("limit")
	if raw == "" {
		return model.DefaultOrderLimit, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil {
		return 0, invalid("limit", "must be a whole number")
	}
	return ValidateLimit(limit)
}

// queryFlag reads a boolean parameter, absent meaning false rather than an error.
func queryFlag(field string, values url.Values) (bool, error) {
	raw := values.Get(field)
	if raw == "" {
		return false, nil
	}
	flag, err := strconv.ParseBool(raw)
	if err != nil {
		return false, invalid(field, "must be true or false")
	}
	return flag, nil
}

// queryUUID reads a uuid parameter, absent meaning the zero value the endpoint
// already treats as "not filtering on this".
func queryUUID(field string, values url.Values) (uuid.UUID, error) {
	raw := values.Get(field)
	if raw == "" {
		return uuid.UUID{}, nil
	}
	id, err := uuid.Parse(raw)
	if err != nil {
		return uuid.UUID{}, invalid(field, "must be a uuid")
	}
	return id, nil
}

// queryText reads a parameter and holds it to a rule, absent meaning "not filtering
// on this" rather than an empty value to check.
func queryText(field string, values url.Values, check func(string) (string, error)) (string, error) {
	raw := values.Get(field)
	if raw == "" {
		return "", nil
	}
	return check(raw)
}
