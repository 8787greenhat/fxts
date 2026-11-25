package handler

import (
	"context"
	"net/http"
	"strconv"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/service"
)

// AccountService is what the account handlers need from internal/service.
type AccountService interface {
	List(ctx context.Context, userID uuid.UUID, includeDeleted bool) (model.AccountList, error)
	Rename(ctx context.Context, userID uuid.UUID, req model.RenameAccountRequest) (model.AccountResponse, error)
}

// AccountHandler answers GET and PUT /accounts. There is no POST: an account is
// created by cmd/accountctl, because its id has to reach fxts_trading on a topic
// and that is not something a user endpoint should decide. See docs/adr/0001.
type AccountHandler struct {
	accounts AccountService
	auth     AuthService
}

func NewAccountHandler(accounts AccountService, auth AuthService) *AccountHandler {
	return &AccountHandler{accounts: accounts, auth: auth}
}

// List reports the caller's accounts, newest first. Deleted accounts are omitted
// unless ?include_deleted=true, because a label the caller gave a closed account
// is not something a normal listing should show.
func (h *AccountHandler) List(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireScope(w, r, h.auth, model.ScopeAccountsRead)
	if !ok {
		return
	}

	includeDeleted := false
	if raw := r.URL.Query().Get("include_deleted"); raw != "" {
		flag, err := strconv.ParseBool(raw)
		if err != nil {
			respondServiceErr(w, r, &service.ValidationError{
				Field:  "include_deleted",
				Reason: "must be true or false",
			})
			return
		}
		includeDeleted = flag
	}

	list, err := h.accounts.List(r.Context(), userID, includeDeleted)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, list)
}

// Rename sets an account's alias and answers 200 with the account's whole body, so
// a client that renamed an account does not need a second request to see it. Alias
// is the only field this endpoint can change.
func (h *AccountHandler) Rename(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireScope(w, r, h.auth, model.ScopeAccountsWrite)
	if !ok {
		return
	}

	var req model.RenameAccountRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	account, err := h.accounts.Rename(r.Context(), userID, req)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, account)
}
