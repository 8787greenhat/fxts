package handler

import (
	"context"
	"net/http"
	"uuid"

	"fxts_gateway/internal/model"
)

// AuthService is what the auth handlers need from internal/service. The token
// rules themselves live in the service, not here.
type AuthService interface {
	Login(ctx context.Context, cred model.Credential) (model.TokenPair, error)
	Refresh(ctx context.Context, refreshToken string) (model.TokenPair, error)
	Logout(ctx context.Context, refreshToken string) error
	VerifyAccessToken(header string) (uuid.UUID, error)
}

type AuthHandler struct {
	auth AuthService
}

func NewAuthHandler(auth AuthService) *AuthHandler {
	return &AuthHandler{auth: auth}
}

// Login answers 200 with a fresh pair. A wrong username and a wrong password
// are the same answer, so the response cannot confirm which accounts exist.
func (h *AuthHandler) Login(w http.ResponseWriter, r *http.Request) {
	var cred model.Credential
	if !decodeJSON(w, r, &cred) {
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
