package handler

import "net/http"

// Routes registers every endpoint, with no path prefix. Rate limiting for
// POST /auth/login and POST /users is delegated to nginx — see docs/fxts_gateway/TODO.md;
// POST /orders is limited in-process, per user, by the handler itself before it
// calls internal/service, because a runaway client there publishes commands another
// service executes rather than merely querying.
//
// The two /ws/ paths are registered as GET: an upgrade is a GET, and the handlers
// refuse one that does not actually carry Upgrade: websocket. nginx needs its own
// location for them — see docs/fxts_gateway/PRODUCTION.md — because a proxy timeout shorter than
// the ping interval cuts a stream that has nothing to say.
//
// GET /quotes is not a stream and needs no such location: it answers the stream's
// opening snapshot as one JSON body, which is the only shape a browser can ask for
// (`docs/adr/fxts_gateway/0018`).
func Routes(auth *AuthHandler, users *UserHandler, accounts *AccountHandler, orders *OrderHandler,
	ws *WSHandler, quotes *QuoteHandler) *http.ServeMux {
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

	mux.HandleFunc("GET /quotes", quotes.List)

	mux.HandleFunc("GET /ws/trades", ws.Trades)
	mux.HandleFunc("GET /ws/quotes", ws.Quotes)

	return mux
}
