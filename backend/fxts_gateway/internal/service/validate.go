package service

import (
	"fmt"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"fxts_gateway/internal/model"
)

const (
	minUsernameLen = 3
	maxUsernameLen = 32
	maxEmailLen    = 254 // RFC 5321's practical limit
	minPasswordLen = 8
	maxPasswordLen = 72 // bcrypt's input limit: longer passwords are rejected, not truncated
)

// usernamePattern is checked after lowercasing, so uppercase input is valid.
var usernamePattern = regexp.MustCompile(`^[a-z0-9._-]+$`)

// ValidationError names the offending field so the handler can answer 422 with
// something a client can act on.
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

// validateUsername normalizes to lowercase, which is how it is stored and
// matched.
func validateUsername(username string) (string, error) {
	normalized := strings.ToLower(username)
	if len(normalized) < minUsernameLen || len(normalized) > maxUsernameLen {
		return "", invalid("username", fmt.Sprintf("must be %d-%d characters", minUsernameLen, maxUsernameLen))
	}
	if !usernamePattern.MatchString(normalized) {
		return "", invalid("username", "may only contain letters, digits, '.', '_' and '-'")
	}
	return normalized, nil
}

// validateEmail checks the shape and returns the address as given. Uniqueness
// is enforced on lower(email) by the index in schema.sql, so casing is free to
// vary in the stored value.
func validateEmail(email string) (string, error) {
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

func validatePassword(password string) error {
	if len(password) < minPasswordLen {
		return invalid("password", fmt.Sprintf("must be at least %d characters", minPasswordLen))
	}
	if len(password) > maxPasswordLen {
		return invalid("password", fmt.Sprintf("must be at most %d characters", maxPasswordLen))
	}
	return nil
}

// aliasPattern is deliberately absent: an alias is a label, so it is allowed to be
// any text a human can read, including spaces, punctuation and non-Latin scripts.
// Only its length and the absence of control characters are checked, because a
// newline or an escape would break the log line and the list rendering the moment
// someone printed it.
const (
	minAliasLen = 1
	maxAliasLen = 40
)

// validateAlias trims, and keeps the case the caller typed: uniqueness compares
// lower(alias), while the stored value stays as written so the list looks like what
// the user chose.
func validateAlias(alias string) (string, error) {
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

// tradingSymbolPattern is fxts_trading's rule, copied rather than negotiated: a
// symbol the trading service would reject must fail here with something a client
// can read, instead of vanishing onto a topic and landing in a dead-letter queue.
var tradingSymbolPattern = regexp.MustCompile(`^[A-Z]{6,9}$`)

// validateSymbol returns the symbol unchanged. It is case-sensitive on purpose:
// EURUSD and eurusd are not the same instrument to the service that prices them.
func validateSymbol(symbol string) (string, error) {
	if !tradingSymbolPattern.MatchString(symbol) {
		return "", invalid("symbol", "must be 6-9 uppercase letters, such as EURUSD")
	}
	return symbol, nil
}

// validateSide maps the API's lowercase side onto fxts_trading's wire name.
func validateSide(side string) (string, error) {
	switch strings.ToLower(side) {
	case model.SideBuy:
		return tradingSideBuy, nil
	case model.SideSell:
		return tradingSideSell, nil
	default:
		return "", invalid("side", fmt.Sprintf("must be %q or %q", model.SideBuy, model.SideSell))
	}
}

// fxts_trading's wire vocabulary for a side. These are the values its orders table
// CHECK accepts, so they are what goes on the topic and nowhere else.
const (
	tradingSideBuy  = "BUY"
	tradingSideSell = "SELL"
)

// validateAmount bounds match fxts_trading's amount CHECK: a positive integer no
// larger than a billion units of the base currency.
func validateAmount(amount int64) (int64, error) {
	if amount <= 0 {
		return 0, invalid("amount", "must be greater than zero")
	}
	if amount > model.MaxOrderAmount {
		return 0, invalid("amount", fmt.Sprintf("must be at most %d", model.MaxOrderAmount))
	}
	return amount, nil
}

// validateAction picks which of POST /orders' two shapes the body must have.
func validateAction(action string) (string, error) {
	switch strings.ToLower(action) {
	case model.ActionPlace:
		return model.ActionPlace, nil
	case model.ActionClose:
		return model.ActionClose, nil
	default:
		return "", invalid("action", fmt.Sprintf("must be %q or %q", model.ActionPlace, model.ActionClose))
	}
}

// tradingStatus translates the API's lowercase order status onto the value
// gateway_orders stores. Any other value is a client mistake: there is no status
// this service can report, so there is none it can filter on.
func tradingStatus(status string) (string, error) {
	switch strings.ToLower(status) {
	case model.OrderOpen:
		return "OPEN", nil
	case model.OrderClosed:
		return "CLOSED", nil
	default:
		return "", invalid("status", fmt.Sprintf("must be %q or %q", model.OrderOpen, model.OrderClosed))
	}
}

const (
	defaultOrderLimit = 50
	maxOrderLimit     = 200
)

// validateLimit bounds a page. The default is generous enough that a client rarely
// sees a second page, and the ceiling is what keeps one request from asking for
// every order a user has ever had.
func validateLimit(limit int) (int, error) {
	if limit == 0 {
		return defaultOrderLimit, nil
	}
	if limit < 1 || limit > maxOrderLimit {
		return 0, invalid("limit", fmt.Sprintf("must be 1-%d", maxOrderLimit))
	}
	return limit, nil
}

// balancePattern is fxts_trading's money shape: an optional sign, at most 28
// digits before the point — the numeric(38,10) column's practical limit — and at
// most 10 after it.
var balancePattern = regexp.MustCompile(`^-?\d{1,28}(\.\d{1,10})?$`)

// validateBalance checks the seed balance cmd/accountctl publishes. A negative
// seed is refused here rather than on the topic because fxts_trading rejects it
// too, and a command nobody can see is a worse answer than a message at the
// terminal.
func validateBalance(balance string) (string, error) {
	trimmed := strings.TrimSpace(balance)
	if !balancePattern.MatchString(trimmed) {
		return "", invalid("balance", "must be a decimal number with at most 10 decimal places")
	}
	if strings.HasPrefix(trimmed, "-") {
		return "", invalid("balance", "must not be negative")
	}
	return trimmed, nil
}
