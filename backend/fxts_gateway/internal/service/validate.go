package service

import (
	"fmt"
	"regexp"
	"strings"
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
