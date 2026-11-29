package model

// Scopes are what an access token is allowed to do. They exist so a token that
// leaks can do less than everything: the account and order endpoints each name the
// scope they need, and nothing in this service answers them on a bare valid token.
const (
	ScopeOrdersRead    = "orders:read"
	ScopeOrdersWrite   = "orders:write"
	ScopeAccountsRead  = "accounts:read"
	ScopeAccountsWrite = "accounts:write"
)

// ScopesForRole is the whole scope table. Both roles get the same four scopes
// because the difference between them is not what they may do with their own
// accounts: it is what a published command says about who sent it, and that is
// decided from the users row at publish time. GATEWAY_ADMIN grants nothing here —
// see docs/adr/fxts_gateway/0004.
//
// An unrecognized role gets no scopes at all. The users table's CHECK makes that
// impossible today; it stays a rule rather than a default so a future role cannot
// inherit access by being spelled newly.
func ScopesForRole(role string) []string {
	switch role {
	case RoleUser, RoleAdmin:
		return []string{ScopeOrdersRead, ScopeOrdersWrite, ScopeAccountsRead, ScopeAccountsWrite}
	default:
		return nil
	}
}

// HasScope reports whether a scope list contains one scope.
func HasScope(scopes []string, want string) bool {
	for _, s := range scopes {
		if s == want {
			return true
		}
	}
	return false
}
