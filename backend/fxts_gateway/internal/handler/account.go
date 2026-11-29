package handler

import (
	"context"
	"net/http"
	"uuid"

	"fxts_gateway/internal/model"
)

// AccountService is what the account handlers need from internal/service.
type AccountService interface {
	List(ctx context.Context, userID uuid.UUID, includeDeleted bool) (model.AccountList, error)
	Rename(ctx context.Context, userID uuid.UUID, req model.RenameAccountRequest) (model.AccountResponse, error)
}

// AccountHandler answers GET and PUT /accounts. There is no POST: an account is
// created by cmd/accountctl, because its id has to reach fxts_trading on a topic
// and that is not something a user endpoint should decide. See docs/adr/fxts_gateway/0001.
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

	includeDeleted, err := queryFlag("include_deleted", r.URL.Query())
	if err != nil {
		respondServiceErr(w, r, err)
		return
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
//
// The alias is trimmed and held to its length here, so a name nobody could rename
// away later is never written: the service is handed the label to store and decides
// only that the account is the caller's and the name is free among their accounts.
func (h *AccountHandler) Rename(w http.ResponseWriter, r *http.Request) {
	userID, ok := requireScope(w, r, h.auth, model.ScopeAccountsWrite)
	if !ok {
		return
	}

	var req model.RenameAccountRequest
	if !decodeJSON(w, r, &req) {
		return
	}

	alias, err := ValidateAlias(req.Alias)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	if req.AccountID == uuid.Nil() {
		respondServiceErr(w, r, invalid("account_id", "is required"))
		return
	}
	req.Alias = alias

	account, err := h.accounts.Rename(r.Context(), userID, req)
	if err != nil {
		respondServiceErr(w, r, err)
		return
	}
	respondJSON(w, http.StatusOK, account)
}
