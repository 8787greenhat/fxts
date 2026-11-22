package service

import (
	"errors"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// jwtClaims builds the timing claims of a test token. An empty jti leaves the
// claim out entirely, which is how the tests probe a missing one.
func jwtClaims(iat, exp time.Time, jti string) jwt.RegisteredClaims {
	claims := jwt.RegisteredClaims{IssuedAt: jwt.NewNumericDate(iat), ExpiresAt: jwt.NewNumericDate(exp)}
	if jti != "" {
		claims.ID = jti
	}
	return claims
}

// is reports whether err wraps target.
func is(err, target error) bool { return errors.Is(err, target) }

// isValidation reports whether err is a field-validation failure.
func isValidation(err error) bool {
	var validation *ValidationError
	return errors.As(err, &validation)
}

// mustNotErr fails the test on any error.
func mustNotErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
