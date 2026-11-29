# 18. A page asks for prices with a GET, because a socket cannot carry a token

Status: accepted.

## Context

`frontend/` is a browser page, and a page wants the current price of a symbol. The only
way this service had to say one was `GET /ws/quotes`, which needs the access token in the
`Authorization` header **of the upgrade request** and nowhere else — a rule written down in
`docs/fxts_gateway/AUTH.md` as deliberate rather than incidental, and restated in
`docs/adr/fxts_gateway/0008`: a socket that has not been authenticated has already been
opened.

A browser's `WebSocket` constructor cannot set a request header. That is not a bug to work
around inside the page; it is the whole of the problem. The options that were available:

- **A token in a query parameter.** Refused already, twice: a URL lands in nginx access
  logs and in a browser's history. Reaching this endpoint that way would make the
  exception outlive the rule.
- **A token in a subprotocol.** `Sec-WebSocket-Protocol` is the only header a browser
  will set for a socket, and a server that accepts one has to echo it back — a
  transport-level negotiation invented to carry a bearer token, which every client would
  have to know about.
- **A short-lived stream ticket.** `POST /quotes/ticket` returns a one-use id the socket
  presents once. It fixes the token-in-URL problem and adds a second token type, its own
  expiry, and its own revocation question, for a caller that only wanted a price.
- **nginx mapping a query argument to `Authorization`.** It works, and it puts the
  security decision in a file the gateway cannot test: the same endpoint would answer
  differently depending on a deployment, and `deploy/local/nginx.conf` would be the only
  place the rule is true.
- **A plain GET that answers the snapshot.** The quote socket's first frame is already
  the answer to "what is the price now" — `Hub.Snapshot`, one in-memory buffer, already
  filtered to `WS_QUOTE_MAX_AGE` and sorted by symbol. Answering those entries as a body
  costs nothing the stream is not already doing.

## Decision

`GET /quotes` answers the quote stream's opening snapshot as one JSON body:
`{"items": […SnapshotEntry…]}`, on a valid access token, with no scope.

- One source, so the two cannot disagree. The handler calls the same `Hub.Snapshot` the
  socket's first frame comes from, which is where the freshness window and the symbol
  order live. A page polling once a second and a service that opens a socket see the same
  numbers for the same symbols.
- `items`, not `quotes`: every list this service answers with is `items`
  (`GET /accounts`, `GET /orders`). A frame and a body are different shapes for different
  transports; the entries themselves are the same type.
- No scope, because a price belongs to nobody — the same reasoning as `GET /ws/quotes`
  (`docs/adr/fxts_gateway/0004`). A token is still required: an anonymous snapshot is a
  free market feed anyone can point a script at.
- The caller's live status is not read. Suspension is decided where a command is
  published and where the user's row is read anyway; the socket checks it at the upgrade
  only because a socket has no later request to check on. Polling a map once a second is
  not where to spend a query on a rule the token already carries.
- `Cache-Control: no-store`. The answer is a second old and differs a second later; a
  proxy or a browser holding one would show a market that has moved.
- No rate limiter. The endpoint reads no database, publishes nothing, and touches one
  mutex and a slice copy. A guard here would be guarding a read of a map while costing a
  caller nothing the broker is not already paying for.
- Nothing about the streams changes. `GET /ws/quotes` stays header-auth-only, live-only,
  and services-only (`docs/adr/fxts_gateway/0008`); no ticket, no query token, no second
  subscription, no second consumer group.

## Consequences

- A page gets prices, and gets them by polling: about once a second becomes the busiest
  route on the caller's port, and the cheapest thing it answers. It is not a push, and no
  amount of polling makes it one.
- An absent symbol is the honest stale answer. The window is what makes an outage visible
  rather than a price from it presented as the market, so a page shows "no price yet" when
  `items` is empty or a symbol is missing — which is also what happens on a stack where
  nothing publishes `fx.quotes`, since only `cmd/loadgen` does.
- A stolen token can now read prices without holding a socket open. That is not new
  access — the socket granted it for the same fifteen minutes, and `GET /ws/quotes` never
  scoped a quote — but it is a leak with no connection to notice, which is the same
  property `GET /orders` already has.
- The page still cannot hear `fx.trades`. A snapshot answers "what is the price", not
  "what happened to my order", so order confirmations stay a `GET /orders` poll
  (`docs/fxts_gateway/DEPLOY.md`). Giving a page trade events needs the same decision again,
  and `docs/fxts_gateway/TODO.md` still does not promise it.
- `docs/fxts_gateway/PRODUCTION.md` gains no nginx block for it: an ordinary GET needs the block
  that already exists, and nginx caches nothing by default — which the `no-store` says out
  loud rather than leaving to a deployment's config.
- The frontend's side of this lives on its own branch, and `master` ships only the built
  bundle nginx serves. The endpoint is the contract between them; nothing in the gateway
  knows a page is polling it.
