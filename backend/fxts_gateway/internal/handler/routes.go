package handler

import "net/http"

// Routes registers every endpoint, with no path prefix. Rate limiting for
// POST /auth/login and POST /users is delegated to nginx — see docs/TODO.md;
// POST /orders is limited in-process, per user, by the handler itself before it
// calls internal/service, because a runaway client there publishes commands another
// service executes rather than merely querying.
func Routes(auth *AuthHandler, users *UserHandler, accounts *AccountHandler, orders *OrderHandler) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /users", users.Create)
	mux.HandleFunc("GET /users/me", users.Me)
	mux.HandleFunc("PATCH /users/me", users.Patch)
	mux.HandleFunc("PUT /users/me/password", users.ChangePassword)
	mux.HandleFunc("DELETE /users/me", users.Delete)

	mux.HandleFunc("POST /auth/login", auth.Login)
	mux.HandleFunc("POST /auth/refresh", auth.Refresh)
	mux.HandleFunc("POST /auth/logout", auth.Logout)

	mux.HandleFunc("GET /accounts", accounts.List)
	mux.HandleFunc("PUT /accounts", accounts.Rename)

	mux.HandleFunc("GET /orders", orders.List)
	mux.HandleFunc("POST /orders", orders.Submit)

	return mux
}
