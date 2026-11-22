package model

import (
	"uuid"

	"github.com/golang-jwt/jwt/v5"
)

type Credential struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type Claims struct {
	UserID    uuid.UUID `json:"user_id"`    // immutable user id; survives username changes
	TokenType string    `json:"token_type"` // "access" or "refresh"
	jwt.RegisteredClaims
}
