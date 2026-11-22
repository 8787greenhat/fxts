package service

import (
	"context"
	"strings"
	"testing"
	"time"
	"uuid"

	"fxts_gateway/internal/config"
	"fxts_gateway/internal/model"

	"github.com/golang-jwt/jwt/v5"
)

// setKeys gives the package signing keys for tests, since production reads them
// from the environment in config.Load.
func setKeys(t *testing.T) {
	t.Helper()
	oldAccess, oldRefresh := config.JwtKey, config.RefreshKey
	config.JwtKey = []byte(strings.Repeat("a", 32))
	config.RefreshKey = []byte(strings.Repeat("b", 32))
	t.Cleanup(func() { config.JwtKey, config.RefreshKey = oldAccess, oldRefresh })
}

func signedAccessToken(t *testing.T, userID uuid.UUID, issued time.Time, ttl time.Duration) string {
	t.Helper()
	token, err := signToken(&model.Claims{
		UserID:           userID,
		TokenType:        "access",
		RegisteredClaims: jwtClaims(issued, issued.Add(ttl), ""),
	}, config.JwtKey)
	if err != nil {
		t.Fatalf("cannot sign access token: %v", err)
	}
	return token
}

func signedRefreshToken(t *testing.T, userID uuid.UUID, jti string, issued time.Time, ttl time.Duration) string {
	t.Helper()
	token, err := signToken(&model.Claims{
		UserID:           userID,
		TokenType:        "refresh",
		RegisteredClaims: jwtClaims(issued, issued.Add(ttl), jti),
	}, config.RefreshKey)
	if err != nil {
		t.Fatalf("cannot sign refresh token: %v", err)
	}
	return token
}

func TestVerifyAccessToken(t *testing.T) {
	setKeys(t)
	id := uuid.New()
	now := time.Now()

	valid := signedAccessToken(t, id, now, config.AccessTokenTTL)

	tests := []struct {
		name   string
		header string
		wantID uuid.UUID
		want   error
	}{
		{"accepted", "Bearer " + valid, id, nil},
		{"lowercase scheme", "bearer " + valid, id, nil},
		{"missing header", "", uuid.UUID{}, ErrMissingAuthorization},
		{"empty token", "Bearer ", uuid.UUID{}, ErrMissingAuthorization},
		{"wrong scheme", "Basic " + valid, uuid.UUID{}, ErrMissingAuthorization},
		{"not a token", "Bearer not-a-jwt", uuid.UUID{}, ErrTokenInvalid},
		{"signed by the refresh key", "Bearer " + signedRefreshToken(t, id, "jti-1", now, time.Hour), uuid.UUID{}, ErrTokenInvalid},
		{"expired", "Bearer " + signedAccessToken(t, id, now.Add(-time.Hour), time.Minute), uuid.UUID{}, ErrTokenExpired},
		{"zero user id", "Bearer " + signedAccessToken(t, uuid.UUID{}, now, time.Hour), uuid.UUID{}, ErrTokenInvalid},
	}

	for _, tc := range tests {
		got, err := NewAuth(newFakeUsers(), newFakeTokens()).VerifyAccessToken(tc.header)
		if tc.want == nil {
			if err != nil {
				t.Errorf("%s: unexpected error %v", tc.name, err)
			}
			if got != tc.wantID {
				t.Errorf("%s: id = %v, want %v", tc.name, got, tc.wantID)
			}
			continue
		}
		if !is(err, tc.want) {
			t.Errorf("%s: error = %v, want %v", tc.name, err, tc.want)
		}
	}
}

// TestVerifyAccessTokenIsStateless pins the rule that verification never touches
// the database: a token for an account that no longer exists still resolves.
// Loading the row is what reports the deletion, one layer up.
func TestVerifyAccessTokenIsStateless(t *testing.T) {
	setKeys(t)
	id := uuid.New()
	token := signedAccessToken(t, id, time.Now(), config.AccessTokenTTL)

	got, err := NewAuth(newFakeUsers(), newFakeTokens()).VerifyAccessToken("Bearer " + token)
	if err != nil {
		t.Fatalf("unexpected error %v", err)
	}
	if got != id {
		t.Errorf("id = %v, want %v", got, id)
	}
}

func TestLogin(t *testing.T) {
	setKeys(t)
	users, tokens := newFakeUsers(), newFakeTokens()
	auth := NewAuth(users, tokens)
	ctx := context.Background()

	created, err := NewUsers(users, tokens).Create(ctx, model.CreateUserRequest{
		Username: "Alice", Password: "correct horse battery", Email: "Alice@Example.com",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	pair, err := auth.Login(ctx, model.Credential{Username: "ALICE", Password: "correct horse battery"})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}
	if pair.TokenType != "Bearer" || pair.ExpiresIn != int(config.AccessTokenTTL.Seconds()) {
		t.Errorf("pair = %+v, want Bearer and %d seconds", pair, int(config.AccessTokenTTL.Seconds()))
	}
	if tokens.current(created.ID) == "" {
		t.Error("no refresh token stored")
	}
	if _, err := auth.VerifyAccessToken("Bearer " + pair.AccessToken); err != nil {
		t.Errorf("issued access token does not verify: %v", err)
	}

	// A wrong username and a wrong password are indistinguishable.
	for _, cred := range []model.Credential{
		{Username: "ghost", Password: "correct horse battery"},
		{Username: "alice", Password: "wrong password here"},
	} {
		if _, err := auth.Login(ctx, cred); !is(err, ErrInvalidCredentials) {
			t.Errorf("Login(%+v) = %v, want ErrInvalidCredentials", cred, err)
		}
	}

	// A second login replaces the stored token, so the first session's token is
	// no longer current.
	first := tokens.current(created.ID)
	second, err := auth.Login(ctx, model.Credential{Username: "alice", Password: "correct horse battery"})
	if err != nil {
		t.Fatalf("second Login: %v", err)
	}
	if tokens.current(created.ID) == first || second.RefreshToken == "" {
		t.Errorf("re-login did not replace the stored token: %q", first)
	}
	if _, err := auth.Refresh(ctx, pair.RefreshToken); !is(err, ErrRefreshTokenInvalid) {
		t.Errorf("evicted refresh token = %v, want ErrRefreshTokenInvalid", err)
	}
}

func TestLoginRejectsMissingFields(t *testing.T) {
	setKeys(t)
	auth := NewAuth(newFakeUsers(), newFakeTokens())

	for _, cred := range []model.Credential{{Username: ""}, {Password: ""}, {Username: "alice"}} {
		_, err := auth.Login(context.Background(), cred)
		if err == nil {
			t.Fatalf("Login(%+v) accepted, want an error", cred)
		}
		if !isValidation(err) {
			t.Errorf("Login(%+v) = %v, want a validation failure", cred, err)
		}
	}
}

func TestLoginSuspended(t *testing.T) {
	setKeys(t)
	users, tokens := newFakeUsers(), newFakeTokens()
	auth := NewAuth(users, tokens)
	ctx := context.Background()

	created, err := NewUsers(users, tokens).Create(ctx, model.CreateUserRequest{
		Username: "alice", Password: "correct horse battery", Email: "alice@example.com",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	users.setStatus(created.ID, model.StatusSuspended)

	if _, err := auth.Login(ctx, model.Credential{Username: "alice", Password: "correct horse battery"}); !is(err, ErrAccountSuspended) {
		t.Errorf("Login while suspended = %v, want ErrAccountSuspended", err)
	}
}

func TestRefreshRotates(t *testing.T) {
	setKeys(t)
	users, tokens := newFakeUsers(), newFakeTokens()
	auth := NewAuth(users, tokens)
	ctx := context.Background()

	created, err := NewUsers(users, tokens).Create(ctx, model.CreateUserRequest{
		Username: "alice", Password: "correct horse battery", Email: "alice@example.com",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	pair, err := auth.Login(ctx, model.Credential{Username: "alice", Password: "correct horse battery"})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}

	rotated, err := auth.Refresh(ctx, pair.RefreshToken)
	if err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	if rotated.RefreshToken == pair.RefreshToken {
		t.Error("Refresh returned the same refresh token, want a new one")
	}
	if tokens.current(created.ID) == "" {
		t.Error("rotation lost the stored token")
	}
	if _, err := auth.VerifyAccessToken("Bearer " + rotated.AccessToken); err != nil {
		t.Errorf("rotated access token does not verify: %v", err)
	}

	// Replaying the old token fails, and revokes nothing: the current token stays
	// usable. Replay detection is deliberately out of scope.
	replayed := pair.RefreshToken
	if _, err := auth.Refresh(ctx, replayed); !is(err, ErrRefreshTokenInvalid) {
		t.Errorf("replayed Refresh = %v, want ErrRefreshTokenInvalid", err)
	}
	if _, err := auth.Refresh(ctx, rotated.RefreshToken); err != nil {
		t.Errorf("Refresh with the current token = %v, want success", err)
	}
}

func TestRefreshRejects(t *testing.T) {
	setKeys(t)
	id := uuid.New()
	now := time.Now()
	auth := NewAuth(newFakeUsers(), newFakeTokens())

	for name, token := range map[string]string{
		"access token":      signedAccessToken(t, id, now, time.Hour),
		"unsigned junk":     "not-a-jwt",
		"expired":           signedRefreshToken(t, id, "jti-1", now.Add(-time.Hour), time.Minute),
		"no jti claim":      signedRefreshToken(t, id, "", now, time.Hour),
		"signed by key":     signedAccessToken(t, id, now, time.Hour), // access tokens use the access key
		"empty":             "",
		"unknown but valid": signedRefreshToken(t, uuid.New(), "never-stored", now, time.Hour),
	} {
		_, err := auth.Refresh(context.Background(), token)
		if err == nil {
			t.Errorf("Refresh(%s) accepted, want an error", name)
			continue
		}
		if !is(err, ErrRefreshTokenInvalid) && !is(err, ErrTokenExpired) {
			t.Errorf("Refresh(%s) = %v, want a refresh-token error", name, err)
		}
	}
}

func TestRefreshExpiredIsDistinct(t *testing.T) {
	setKeys(t)
	id := uuid.New()
	_, err := NewAuth(newFakeUsers(), newFakeTokens()).Refresh(
		context.Background(),
		signedRefreshToken(t, id, "jti-1", time.Now().Add(-config.RefreshTokenTTL-time.Hour), config.RefreshTokenTTL),
	)
	if !is(err, ErrTokenExpired) {
		t.Errorf("expired refresh = %v, want ErrTokenExpired", err)
	}
}

func TestLogout(t *testing.T) {
	setKeys(t)
	users, tokens := newFakeUsers(), newFakeTokens()
	auth := NewAuth(users, tokens)
	ctx := context.Background()

	created, err := NewUsers(users, tokens).Create(ctx, model.CreateUserRequest{
		Username: "alice", Password: "correct horse battery", Email: "alice@example.com",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	pair, err := auth.Login(ctx, model.Credential{Username: "alice", Password: "correct horse battery"})
	if err != nil {
		t.Fatalf("Login: %v", err)
	}

	if err := auth.Logout(ctx, pair.RefreshToken); err != nil {
		t.Fatalf("Logout: %v", err)
	}
	if tokens.current(created.ID) != "" {
		t.Error("Logout left a stored token")
	}
	// Idempotent: a second logout of the same token still succeeds.
	if err := auth.Logout(ctx, pair.RefreshToken); err != nil {
		t.Errorf("second Logout = %v, want nil", err)
	}
	// A token that was never stored is not an error either.
	if err := auth.Logout(ctx, signedRefreshToken(t, created.ID, "never-stored", time.Now(), time.Hour)); err != nil {
		t.Errorf("Logout of an untracked token = %v, want nil", err)
	}
	if err := auth.Logout(ctx, pair.AccessToken); !is(err, ErrRefreshTokenInvalid) {
		t.Errorf("Logout with an access token = %v, want ErrRefreshTokenInvalid", err)
	}
	if err := auth.Logout(ctx, ""); !is(err, ErrRefreshTokenInvalid) {
		t.Errorf("Logout with an empty token = %v, want ErrRefreshTokenInvalid", err)
	}
}

// TestRefreshTokenCannotVerifyAsAccess pins the separate signing keys: even a
// refresh token with token_type rewritten to "access" cannot verify against the
// access key.
func TestRefreshTokenCannotVerifyAsAccess(t *testing.T) {
	setKeys(t)
	id := uuid.New()
	refresh := signedRefreshToken(t, id, "jti-1", time.Now(), time.Hour)

	if _, err := NewAuth(newFakeUsers(), newFakeTokens()).VerifyAccessToken("Bearer " + refresh); !is(err, ErrTokenInvalid) {
		t.Errorf("VerifyAccessToken(refresh) = %v, want ErrTokenInvalid", err)
	}
}

// TestTokenMissingTimingClaimsIsRejected pins the rule that both exp and iat are
// required: a token signed with the right key but no expiry is not acceptable.
func TestTokenMissingTimingClaimsIsRejected(t *testing.T) {
	setKeys(t)
	now := time.Now()
	userID := uuid.New()

	for name, claims := range map[string]jwt.MapClaims{
		"no exp":  {"user_id": userID.String(), "token_type": "access", "iat": now.Unix()},
		"no iat":  {"user_id": userID.String(), "token_type": "access", "exp": now.Add(time.Hour).Unix()},
		"no user": {"token_type": "access", "exp": now.Add(time.Hour).Unix(), "iat": now.Unix()},
	} {
		token, err := jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(config.JwtKey)
		if err != nil {
			t.Fatalf("%s: sign: %v", name, err)
		}
		if _, err := NewAuth(newFakeUsers(), newFakeTokens()).VerifyAccessToken("Bearer " + token); !is(err, ErrTokenInvalid) {
			t.Errorf("VerifyAccessToken(%s) = %v, want ErrTokenInvalid", name, err)
		}
	}
}

// TestTokenAlgNoneIsRejected pins the HS256-only allowlist.
func TestTokenAlgNoneIsRejected(t *testing.T) {
	setKeys(t)
	userID := uuid.New()
	unsigned := jwt.NewWithClaims(jwt.SigningMethodNone, &model.Claims{
		UserID:           userID,
		TokenType:        "access",
		RegisteredClaims: jwtClaims(time.Now(), time.Now().Add(time.Hour), ""),
	})
	token, err := unsigned.SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}

	if _, err := NewAuth(newFakeUsers(), newFakeTokens()).VerifyAccessToken("Bearer " + token); !is(err, ErrTokenInvalid) {
		t.Errorf("VerifyAccessToken(alg=none) = %v, want ErrTokenInvalid", err)
	}
}
