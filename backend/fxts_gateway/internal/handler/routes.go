package handler

import "net/http"

// Routes registers every endpoint, with no path prefix. Rate limiting for
// POST /auth/login and POST /users is delegated to nginx — see docs/TODO.md.
func Routes(auth *AuthHandler, users *UserHandler) *http.ServeMux {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /users", users.Create)
	mux.HandleFunc("GET /users/me", users.Me)
	mux.HandleFunc("PATCH /users/me", users.Patch)
	mux.HandleFunc("PUT /users/me/password", users.ChangePassword)
	mux.HandleFunc("DELETE /users/me", users.Delete)

	mux.HandleFunc("POST /auth/login", auth.Login)
	mux.HandleFunc("POST /auth/refresh", auth.Refresh)
	mux.HandleFunc("POST /auth/logout", auth.Logout)

	return mux
}
