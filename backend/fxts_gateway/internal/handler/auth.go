package handler

import (
	"context"
	"net/http"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
)

// AuthService is what the auth handlers need from internal/service. The token
// rules themselves live in the service, not here.
type AuthService interface {
	Login(ctx context.Context, cred model.Credential) (model.TokenPair, error)
	Refresh(ctx context.Context, refreshToken string) (model.TokenPair, error)
	Logout(ctx context.Context, refreshToken string) error

	// VerifyAccessToken reports the caller's user id and the scopes its token was
	// signed with. The auth endpoints themselves do not need the scopes: they
	// verify a token they issued, which is a claim about the token, not about a
	// permission. See docs/adr/fxts_gateway/0004.
	VerifyAccessToken(header string) (uuid.UUID, []string, error)

	// VerifyStreamToken is VerifyAccessToken plus the token's expiry: a stream
	// outlives the token that opened it, so it has to know when to end itself.
	VerifyStreamToken(header string) (service.StreamGrant, error)
}

// requireToken resolves the Authorization header and reports the caller's user id
// and the scopes its token was signed with. It decides nothing about permission: a
// valid token is a claim about the token, not about what the caller may do
// (`docs/adr/fxts_gateway/0004`). Endpoints that need a scope go through
// requireScope, which adds that check here rather than each writing its own.
func requireToken(w http.ResponseWriter, r *http.Request, auth AuthService) (uuid.UUID, []string, bool) {
	userID, scopes, err := auth.VerifyAccessToken(r.Header.Get("Authorization"))
	if err != nil {
		respondServiceErr(w, r, err)
		return uuid.UUID{}, nil, false
	}
	return userID, scopes, true
}

// requireScope resolves the Authorization header and checks one scope. Every
// scoped endpoint begins with it, so the check that decides access is one line and
// cannot be left out by accident. A valid token without the scope is 403, not 401:
// the token is fine, the caller just is not allowed to do this.
//
// What the scope promised is as of issue time; the user's live status and role are
// read from the row by the service that answers the request.
func requireScope(w http.ResponseWriter, r *http.Request, auth AuthService, want string) (uuid.UUID, bool) {
	userID, scopes, ok := requireToken(w, r, auth)
	if !ok {
		return uuid.UUID{}, false
	}
	if !model.HasScope(scopes, want) {
		respondServiceErr(w, r, service.ErrScopeMissing)
		return uuid.UUID{}, false
	}
	return userID, true
}

type AuthHandler struct {
	auth AuthService
}

func NewAuthHandler(auth AuthService) *AuthHandler {
	return &AuthHandler{auth: auth}
}

// Login answers 200 with a fresh pair. A wrong username and a wrong password
// are the same answer, so the response cannot confirm which accounts exist.
// A body missing either field is the different case, and is refused here: a
// request that names nothing to check is malformed rather than a failed guess.
func (h *AuthHandler) Login(w http.ResponseWriter, r *http.Request) {
	var cred model.Credential
	if !decodeJSON(w, r, &cred) {
		return
	}
	cred, err := ValidateCredential(cred)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}

	pair, err := h.auth.Login(r.Context(), cred)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, pair)
}

// Refresh rotates the pair and answers with the new one.
func (h *AuthHandler) Refresh(w http.ResponseWriter, r *http.Request) {
	var req model.RefreshRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	pair, err := h.auth.Refresh(r.Context(), req.RefreshToken)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, pair)
}

// Logout drops the presented refresh token and answers 204 whether or not a
// matching row was stored, so a client can always clean up.
func (h *AuthHandler) Logout(w http.ResponseWriter, r *http.Request) {
	var req model.RefreshRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	if err := h.auth.Logout(r.Context(), req.RefreshToken); err != nil {
		respondServiceErr(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
