package service

import (
	"errors"
	"fmt"

	"fxts_gateway/internal/repo"
)

// Sentinel errors the HTTP layer maps to a status and a stable code.
var (
	ErrInvalidCredentials   = errors.New("invalid credentials")
	ErrAccountSuspended     = errors.New("account suspended")
	ErrUserNotFound         = errors.New("user not found")
	ErrDuplicateUsername    = errors.New("username already taken")
	ErrDuplicateEmail       = errors.New("email already taken")
	ErrMissingAuthorization = errors.New("missing bearer token")
	ErrTokenInvalid         = errors.New("token invalid")
	ErrTokenExpired         = errors.New("token expired")
	ErrRefreshTokenInvalid  = errors.New("refresh token invalid")
)

// storeErr translates persistence errors into service-level ones, so the HTTP
// layer never sees a Postgres concept.
func storeErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, repo.ErrNoUser):
		return fmt.Errorf("%w: %w", ErrUserNotFound, err)
	case errors.Is(err, repo.ErrDuplicateUsername):
		return fmt.Errorf("%w: %w", ErrDuplicateUsername, err)
	case errors.Is(err, repo.ErrDuplicateEmail):
		return fmt.Errorf("%w: %w", ErrDuplicateEmail, err)
	default:
		return err
	}
}
