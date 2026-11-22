package service

import (
	crand "crypto/rand"
	"encoding/hex"
	"time"
	"uuid"

	"fxts_gateway/internal/config"
	"fxts_gateway/internal/model"

	"github.com/golang-jwt/jwt/v5"
)

func signToken(claims *model.Claims, key []byte) (string, error) {
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return token.SignedString(key)
}

// newJTI returns a random 128-bit token identifier as 32 hex chars.
func newJTI() (string, error) {
	b := make([]byte, 16)
	if _, err := crand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func newAccessToken(userID uuid.UUID) (string, error) {
	t := time.Now()
	return signToken(&model.Claims{
		UserID:    userID,
		TokenType: "access",
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(t.Add(config.AccessTokenTTL)),
			IssuedAt:  jwt.NewNumericDate(t),
		},
	}, config.JwtKey)
}

func newRefreshToken(userID uuid.UUID) (token, jti string, err error) {
	jti, err = newJTI()
	if err != nil {
		return "", "", err
	}
	t := time.Now()
	token, err = signToken(&model.Claims{
		UserID:    userID,
		TokenType: "refresh",
		RegisteredClaims: jwt.RegisteredClaims{
			ID:        jti,
			ExpiresAt: jwt.NewNumericDate(t.Add(config.RefreshTokenTTL)),
			IssuedAt:  jwt.NewNumericDate(t),
		},
	}, config.RefreshKey)
	if err != nil {
		return "", "", err
	}
	return token, jti, nil
}
