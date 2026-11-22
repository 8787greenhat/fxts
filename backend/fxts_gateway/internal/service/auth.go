package service

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
	"uuid"

	"fxts_gateway/internal/config"
	"fxts_gateway/internal/logger"
	"fxts_gateway/internal/model"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"
)

// tokenLeeway absorbs clock drift between this service and its clients.
const tokenLeeway = time.Second

// bearerScheme is the only Authorization scheme this service accepts.
const bearerScheme = "Bearer"

// dummyHash lets a login for an unknown username spend the same time as one for
// a known user, so response timing does not reveal which accounts exist.
var dummyHash = func() []byte {
	hash, err := bcrypt.GenerateFromPassword([]byte("timing-equalizer-not-a-password"), bcrypt.DefaultCost)
	if err != nil {
		panic("service: bcrypt is unavailable: " + err.Error())
	}
	return hash
}()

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
		ExpiresAt: jwt.NewNumericDate(t.Add(config.AccessTokenTTL)),
		IssuedAt:  jwt.NewNumericDate(t),
	}, config.JwtKey)
}

// newRefreshToken signs a refresh token for an already-chosen jti. Rotation
// needs the signed token before it swaps the stored row.
func newRefreshToken(userID uuid.UUID, jti string) (token string, expiresAt time.Time, err error) {
	t := time.Now()
	expiresAt = t.Add(config.RefreshTokenTTL)
	token, err = signToken(&model.Claims{
		UserID:    userID,
		TokenType: "refresh",
		ID:        jti,
		ExpiresAt: jwt.NewNumericDate(expiresAt),
		IssuedAt:  jwt.NewNumericDate(t),
	}, config.RefreshKey)
	return token, expiresAt, err
}

// parseSignedToken verifies a signature and the required timing claims. Keys are
// per token type, so an access token can never verify as a refresh token.
func parseSignedToken(raw string, key []byte) (*model.Claims, error) {
	claims := &model.Claims{}
	token, err := jwt.ParseWithClaims(raw, claims, func(t *jwt.Token) (any, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Header["alg"])
		}
		return key, nil
	}, jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithLeeway(tokenLeeway))
	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return nil, ErrTokenExpired
		}
		return nil, ErrTokenInvalid
	}
	if !token.Valid || claims.ExpiresAt == nil || claims.IssuedAt == nil || claims.UserID == (uuid.UUID{}) {
		return nil, ErrTokenInvalid
	}
	return claims, nil
}

// bearerToken pulls the token out of an "Authorization: Bearer <token>" header.
func bearerToken(header string) (string, error) {
	scheme, rest, ok := strings.Cut(header, " ")
	if !ok || !strings.EqualFold(scheme, bearerScheme) || strings.TrimSpace(rest) == "" {
		return "", ErrMissingAuthorization
	}
	return strings.TrimSpace(rest), nil
}

// Auth issues and verifies the access/refresh pair, and owns login, refresh and
// logout. It never touches http.Request.
type Auth struct {
	users  userStore
	tokens tokenStore
}

func NewAuth(users userStore, tokens tokenStore) *Auth {
	return &Auth{users: users, tokens: tokens}
}

// VerifyAccessToken resolves an Authorization header to a user id. Verification
// is stateless: no database read. Handlers load the row afterwards, which is
// what actually catches a deleted or suspended account.
func (a *Auth) VerifyAccessToken(header string) (uuid.UUID, error) {
	raw, err := bearerToken(header)
	if err != nil {
		return uuid.UUID{}, err
	}
	claims, err := parseSignedToken(raw, config.JwtKey)
	if err != nil {
		return uuid.UUID{}, err
	}
	if claims.TokenType != "access" {
		return uuid.UUID{}, ErrTokenInvalid
	}
	return claims.UserID, nil
}

// Login checks the credentials and issues a fresh pair, evicting whatever
// refresh token the user held before.
func (a *Auth) Login(ctx context.Context, cred model.Credential) (model.TokenPair, error) {
	if cred.Username == "" {
		return model.TokenPair{}, invalid("username", "is required")
	}
	if cred.Password == "" {
		return model.TokenPair{}, invalid("password", "is required")
	}

	user, err := a.users.GetByUsername(ctx, strings.ToLower(cred.Username))
	if err != nil {
		err = storeErr(err)
		if errors.Is(err, ErrUserNotFound) {
			_ = bcrypt.CompareHashAndPassword(dummyHash, []byte(cred.Password))
			return model.TokenPair{}, ErrInvalidCredentials
		}
		return model.TokenPair{}, err
	}
	if bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(cred.Password)) != nil {
		return model.TokenPair{}, ErrInvalidCredentials
	}
	if user.Status != model.StatusActive {
		return model.TokenPair{}, ErrAccountSuspended
	}
	return a.issue(ctx, user.ID)
}

// Refresh rotates the pair. A presented jti that is not the user's current
// token fails without revoking anything: replay detection is deliberately out
// of scope (see docs/TODO.md), but the attempt is logged.
func (a *Auth) Refresh(ctx context.Context, refreshToken string) (model.TokenPair, error) {
	claims, err := parseSignedToken(refreshToken, config.RefreshKey)
	if err != nil {
		if errors.Is(err, ErrTokenExpired) {
			return model.TokenPair{}, ErrTokenExpired
		}
		return model.TokenPair{}, ErrRefreshTokenInvalid
	}
	if claims.TokenType != "refresh" || claims.ID == "" {
		return model.TokenPair{}, ErrRefreshTokenInvalid
	}

	nextJTI, err := newJTI()
	if err != nil {
		return model.TokenPair{}, err
	}
	refresh, expiresAt, err := newRefreshToken(claims.UserID, nextJTI)
	if err != nil {
		return model.TokenPair{}, err
	}

	ok, err := a.tokens.Rotate(ctx, claims.ID, nextJTI, claims.UserID, expiresAt)
	if err != nil {
		return model.TokenPair{}, err
	}
	if !ok {
		logger.L.Warn("auth: stale refresh token presented", "user_id", claims.UserID.String())
		return model.TokenPair{}, ErrRefreshTokenInvalid
	}

	access, err := newAccessToken(claims.UserID)
	if err != nil {
		return model.TokenPair{}, err
	}
	return tokenPair(access, refresh), nil
}

// Logout drops the presented refresh token. It answers successfully whether or
// not a stored row still matches, so a client can always clean up.
func (a *Auth) Logout(ctx context.Context, refreshToken string) error {
	claims, err := parseSignedToken(refreshToken, config.RefreshKey)
	if err != nil {
		if errors.Is(err, ErrTokenExpired) {
			return ErrTokenExpired
		}
		return ErrRefreshTokenInvalid
	}
	if claims.TokenType != "refresh" || claims.ID == "" {
		return ErrRefreshTokenInvalid
	}
	return a.tokens.DeleteByJTI(ctx, claims.ID)
}

// issue mints a pair and stores the refresh token's jti as the user's only one.
func (a *Auth) issue(ctx context.Context, userID uuid.UUID) (model.TokenPair, error) {
	access, err := newAccessToken(userID)
	if err != nil {
		return model.TokenPair{}, err
	}
	jti, err := newJTI()
	if err != nil {
		return model.TokenPair{}, err
	}
	refresh, expiresAt, err := newRefreshToken(userID, jti)
	if err != nil {
		return model.TokenPair{}, err
	}
	if err := a.tokens.Store(ctx, jti, userID, expiresAt); err != nil {
		return model.TokenPair{}, err
	}
	return tokenPair(access, refresh), nil
}

func tokenPair(access, refresh string) model.TokenPair {
	return model.TokenPair{
		AccessToken:  access,
		RefreshToken: refresh,
		TokenType:    bearerScheme,
		ExpiresIn:    int(config.AccessTokenTTL.Seconds()),
	}
}
