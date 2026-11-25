package handler

import (
	"context"
	"net/http"
	"uuid"

	"fxts_gateway/internal/model"
)

// UserService is what the user handlers need from internal/service.
type UserService interface {
	Create(ctx context.Context, req model.CreateUserRequest) (model.UserResponse, error)
	Me(ctx context.Context, id uuid.UUID) (model.UserResponse, error)
	Patch(ctx context.Context, id uuid.UUID, req model.PatchUserRequest) (model.UserResponse, error)
	ChangePassword(ctx context.Context, id uuid.UUID, current, next string) error
	Delete(ctx context.Context, id uuid.UUID) error
}

type UserHandler struct {
	users UserService
	auth  AuthService
}

func NewUserHandler(users UserService, auth AuthService) *UserHandler {
	return &UserHandler{users: users, auth: auth}
}

// currentUser turns an Authorization header into a user id, answering the
// request itself when the token is missing, expired or not an access token.
// There is no middleware: the bearer check lives in internal/service.
//
// The /users endpoints ignore the scope claim on purpose: they answer the caller
// about themselves, which is what any logged-in user is entitled to do.
func (h *UserHandler) currentUser(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, _, err := h.auth.VerifyAccessToken(r.Header.Get("Authorization"))
	if err != nil {
		respondServiceErr(w, r, err)
		return uuid.UUID{}, false
	}
	return id, true
}

// Create is public signup: it always yields a "user" account. The body is held to
// the account rules here, and the username is handed down normalized, so the service
// begins with the uniqueness read.
func (h *UserHandler) Create(w http.ResponseWriter, r *http.Request) {
	var req model.CreateUserRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	username, err := ValidateUsername(req.Username)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	email, err := ValidateEmail(req.Email)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	if err := ValidatePassword(req.Password); err != nil {
		respondServiceErr(w, r, err)
		return
	}
	req.Username, req.Email = username, email

	created, err := h.users.Create(r.Context(), req)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusCreated, created)
}

// Me reports the caller's own account, including its status. A suspended
// account is still readable, which is how a client learns why writes fail.
func (h *UserHandler) Me(w http.ResponseWriter, r *http.Request) {
	id, ok := h.currentUser(w, r)
	if !ok {
		return
	}

	user, err := h.users.Me(r.Context(), id)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, user)
}

// Patch updates the allow-listed fields. The struct's json tags are the whole
// allow-list, so id, role and status are refused by decodeJSON. A field that is
// present is checked and normalized here: the service is handed the values to store,
// and decides only whether they are still free.
func (h *UserHandler) Patch(w http.ResponseWriter, r *http.Request) {
	id, ok := h.currentUser(w, r)
	if !ok {
		return
	}
	var req model.PatchUserRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	if req.Username != nil {
		username, err := ValidateUsername(*req.Username)
		if err != nil {
			respondServiceErr(w, r, err)
			return
		}
		req.Username = &username
	}
	if req.Email != nil {
		email, err := ValidateEmail(*req.Email)
		if err != nil {
			respondServiceErr(w, r, err)
			return
		}
		req.Email = &email
	}

	user, err := h.users.Patch(r.Context(), id, req)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, user)
}

// ChangePassword requires the current password and answers 200 with no body.
// The caller's access token stays valid until it expires, and its refresh token
// is gone, so the next thing a client must do is log in again.
//
// The new password is held to its length before anything is compared: a request that
// could not be accepted whichever password is right is refused without spending a
// bcrypt run on it, and the caller learns which field was wrong rather than only
// that the passwords did not match.
func (h *UserHandler) ChangePassword(w http.ResponseWriter, r *http.Request) {
	id, ok := h.currentUser(w, r)
	if !ok {
		return
	}
	var req model.PasswordRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	if err := ValidatePassword(req.NewPassword); err != nil {
		respondServiceErr(w, r, err)
		return
	}

	if err := h.users.ChangePassword(r.Context(), id, req.CurrentPassword, req.NewPassword); err != nil {
		respondServiceErr(w, r, err)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// Delete removes the account permanently and answers 204.
func (h *UserHandler) Delete(w http.ResponseWriter, r *http.Request) {
	id, ok := h.currentUser(w, r)
	if !ok {
		return
	}

	if err := h.users.Delete(r.Context(), id); err != nil {
		respondServiceErr(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
