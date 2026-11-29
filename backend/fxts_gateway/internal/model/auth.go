package model

import (
	"uuid"

	"github.com/golang-jwt/jwt/v5"
)

type Credential struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// TokenPair is the body returned by login and by refresh. TokenType is always
// "Bearer" here, unlike the token_type claim, which says "access" or "refresh".
type TokenPair struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	TokenType    string `json:"token_type"`
	ExpiresIn    int    `json:"expires_in"`
}

// RefreshRequest carries the refresh token for POST /auth/refresh. Logout uses
// the same body and answers 204 whether or not the token is still stored.
type RefreshRequest struct {
	RefreshToken string `json:"refresh_token"`
}

type Claims struct {
	UserID    uuid.UUID `json:"user_id"`    // immutable user id; survives username changes
	TokenType string    `json:"token_type"` // "access" or "refresh"

	// Scope is what this access token may do, derived from the user's role when
	// it was signed. It is not a promise about the present: a demotion or a
	// suspension is caught by the row the endpoint loads, not by this claim.
	// Refresh re-derives it, so a session picks up a role change within one
	// access-token lifetime. See docs/adr/fxts_gateway/0004.
	Scope []string `json:"scope,omitempty"`

	jwt.RegisteredClaims
}
