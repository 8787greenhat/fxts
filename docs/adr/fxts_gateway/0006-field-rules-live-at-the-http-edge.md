# 6. Field rules live at the HTTP edge; the service starts at the read

Status: accepted.

## Context

Every rule about what a request looks like — a username's casing and length, an
email's shape, an alias's length, a symbol's spelling, which fields an action may
name, a page's bounds — used to sit in `internal/service`, next to the rules that
need a database. That meant a request nobody could act on still cost a read: a
signup with a two-character username reached `Users.Create`, which began by asking
whether the name was free; a `POST /orders` naming `eurusd` resolved ownership and
spent the rate limiter before anything said so. It also put the API's vocabulary in
the package whose job is to translate it away: the service spells `buy` as `BUY` for
the topic, and a caller's typo is not the same kind of question.

The obvious objection is defense. `internal/service` is not only behind HTTP:
`cmd/server` seeds an admin and `cmd/accountctl` provisions an account, so a rule
that only the HTTP handlers enforce can be walked past by the thing that runs at
startup. And the wire shape is the same whichever package decides — `422
validation_failed`, the message naming the field — so nothing about the answer argues
for either place.

## Decision

`internal/handler/validate.go` holds every rule that can be decided from the value
alone, and each handler applies them before it calls the service. `internal/service`
holds no field rule: its first statement is the read.

- **The validators are exported**, because `cmd/` is an edge too. `cmd/server` holds
  the `ADMIN_*` pair to `ValidateAdminSeed` and `cmd/accountctl` holds `--alias` and
  `--balance` to `ValidateAlias` and `ValidateBalance`, so what a caller is refused
  for and what an operator is refused for is one list rather than two copies of it.
- **Each validator canonicalizes as it checks**, and the handler hands the canonical
  value down: the lowercase username the row is keyed on, the trimmed alias, the
  API's lowercase `side` and `status`. Turning those into trading's `BUY` and `OPEN`
  stays the service's job at the seam (`internal/service/orders.go`): that is a wire
  spelling, not a rule about the request.
- **The cursor is the one exception.** It is this service's own token, so only
  `internal/service/cursor.go` can say whether one is real. `GET /orders` asks it
  (`service.DecodeCursor`) before it asks for a page, and `service.ErrCursorInvalid`
  answers `422 validation_failed` like any field rule: the decode lives with the
  encoding, the refusal is still at the edge and still costs no read.
- **`limit` is refused at the edge and clamped again in the service.** The clamp is
  not validation — a filter outside the bounds did not come through `GET /orders` —
  it is what stops such a caller from asking for every order a user ever had.

## Consequences

- A request that cannot be honored costs nothing: no query, no bcrypt run, no
  publish. `POST /orders` refuses a lowercase symbol before the binding read and
  before the rate limiter, and `PUT /accounts` refuses an alias nobody could rename
  away later before it writes one.
- A failed login still costs a bcrypt comparison. `ValidateCredential` refuses only
  a body that names nothing to check; it does not hold the password to its length,
  because a wrong password answers the same `401` whatever its length and a length
  check would make a short guess faster than a long one (`docs/fxts_gateway/AUTH.md`).
- A service method called directly is no longer protected from a malformed value by
  itself. What it keeps is the ability to refuse to do something unbounded (the
  clamp), and to report a caller that skipped the edge as a bug rather than a
  refusal: `Orders.Submit` on an action other than `place` or `close` publishes
  nothing and returns an error no HTTP client will ever see.
- `cmd/server` counts admins before it validates their pair: an environment with
  `ADMIN_*` set and an admin already present is a no-op whatever the variables say,
  so a stale value cannot fail a deploy over a value that is never used.
- `fxts_trading`'s CHECK constraints are now restated in the handler rather than the
  service. Drift between them is the same bug it was before — a value trading would
  refuse must still fail here with a message instead of landing on a topic
  (`docs/fxts_gateway/API.md`) — and the handler's tests pin it there.
