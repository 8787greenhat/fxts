# Deliberately not built yet

This release is a vertical slice: accounts, a token pair, the rules that make them
safe, a read path and a publish path into `fxts_trading`, and two live streams that read
its topics back. Everything below was left out on purpose, and each entry says what to do
instead when it is needed.

## What happened to an order

`POST /orders` publishes and answers `pending`. Nothing comes back in that response: an
order that `fxts_trading` rejected — `INSUFFICIENT_QUOTA`, `NO_QUOTE`, `QUOTE_STALE`,
`ACCOUNT_DELETED` — is indistinguishable, from the response alone, from one that was never
consumed. Both look like "no such order in `GET /orders`".

`GET /ws/trades` closes half of that: trading's rejection now arrives as a `trade_event` with
`"status":"rejected"` and an `error_code` while a caller is watching, and an infrastructure
failure arrives as `"status":"failed"` with `error_code":"internal"` and trading's own text in
this process's log rather than in the frame (`docs/API.md`). What is still missing is the half
that outlives the socket:

- **Nothing stores an outcome.** A caller that reconnects, or one that was never connected,
  cannot ask what happened — the stream shows what happens from the moment it opens
  (`docs/adr/0008`), and `GET /orders` only knows about orders trading opened.
- **A gateway-side store** of submitted commands would answer "what happened to the order I
  placed an hour ago". That is a second copy of trading's state with a staleness window, and
  it needs a retention rule.
- **A rejection endpoint** that reads the same events without storing them is less to keep
  true, and still cannot answer for an event that has aged out of memory.

Until one exists, the only record of a publish is the `info` log line described in
`docs/AUTH.md`, and `docs/adr/0003` is the reason the response says nothing more.

## Refresh-token replay detection

A stale, already-rotated refresh token is answered as invalid and revokes
nothing. A real replay detector would keep token families and revoke the whole
family when an old member is presented — which would also lock out a client whose
request was retried after a lost response. The stale attempt is logged at `warn`
with the user id, so there is something to look at before building it.

Related and equally unbuilt: logging out of all sessions for a user, listing a
user's active sessions, and a short reuse grace window after rotation.

## Revoking live access tokens

Changing a password revokes the refresh token but cannot revoke the access token
already in the caller's hand; it stays valid for up to 15 minutes. Access-token
verification is stateless on purpose, so closing that gap needs either a
`password_changed_at` claim comparison or a small revocation set checked per
request. Both add a read to the hot path, which is the reason they are not here.

`POST /auth/logout` has the same limitation: it stops refreshes, not the session
in hand.

## Migrations

`schema.sql` is applied at startup and is only additive — `CREATE TABLE IF NOT
EXISTS` cannot alter a column, add a constraint to populated data, or drop
anything. The first change that is not purely additive needs:

- a migration tool with files under a `migrations/` directory,
- a version table so an upgrade is resumable and ordered,
- the startup apply split into "create if absent" and "migrate to version N".

Until then, the schema in `internal/repo/schema.sql` is the whole history, and
the only way to change it is to recreate the database.

## Index for the purge's predicate

The purge deletes `WHERE expires_at < cutoff` in bounded batches, so each batch
scans the table. With one row per user, the table is bounded by account count and
a sequential scan is the cheaper plan, which is why no index exists. It becomes
worth adding — `CREATE INDEX ON refresh_tokens (expires_at)` — once accounts
reach hundreds of thousands and only a small share of rows are expired per tick.
That is also the point at which `schema.sql` needs a real migration tool; see
Migrations above.

## Admin operations

`role` and `status` are stored, constrained, and returned, but nothing can change
them over HTTP: public signup always creates a `user`, and suspension is a
database write today. The missing pieces are admin-only endpoints for listing
users, suspending and unsuspending, and promoting or demoting — plus the
authorization check that only an `admin` may call them, which this release has no
mechanism for beyond the role column.

Provisioning an account is the same shape: `cmd/accountctl` is an operator's
command, and the admin endpoint that would wrap it needs that same missing check.
What it would call already exists in `service.Provisioner`, which is why the script
is not a wrapper around HTTP.

## Deleting a trading account

There is no way to close one. `fxts_trading` has no `DELETE_ACCOUNT` command, so an
account the gateway stopped binding would still hold balance and quota over there,
with nobody to report it to. That is why `account_bindings.user_id` is
`ON DELETE RESTRICT` and `DELETE /users/me` answers `409 accounts_exist` instead of
deleting a user out from under their positions.

The flow needs three things at once: a `DELETE_ACCOUNT` command in `fxts_trading`
that refuses while positions are open, an unbind path in this service, and a decision
about what happens to the order history — `GET /orders` covers deleted accounts
today, and dropping the binding would drop that history with it.

## Correlating a published command

`command_id` is minted per publish attempt, logged once, and never stored, so
"what did this user publish at 14:03?" is a log search. A small table
(`command_id`, `user_id`, `account_id`, `order_id`, `command_type`, `created_at`)
would make it a query, and would be the natural place to hang the `fx.trades`
consumer above: the correlation is exactly what a status event has to be matched
against. It is not here because nothing can fill it in with a result yet
(`docs/adr/0003`).

## Audit trail

Nothing records who changed what. `PUT /accounts` overwrites `alias` and leaves
`updated_at`; there is no rename history, so "this account was called X until
Tuesday" is unrecoverable. An append-only audit table — actor, action, target,
before, after, at — would cover renames, password changes, suspensions and
provisioning in one mechanism, and is deliberately not approximated with log lines
nobody can query.

## Metrics

`fxts_trading` exposes `/metrics`; this service exposes nothing, so publish
failures, rate-limit rejections and trading-read latency are only visible as log
lines. The counters worth having are publishes by command type and outcome,
`429`/`403`/`503` counts per endpoint, and the two database pools' in-use
connections — including the read-only one, whose 20-connection ceiling on the
`fxts_gateway` role is the limit most likely to be hit first.

The streams add two more, and both already exist in this process's memory with nowhere
to be read:

- **open connections per stream** — `hub.Counts()` answers it in-process, and nothing
  outside the process can ask. Without it, "how close is `WS_MAX_CONNECTIONS`?" is a
  guess, and the ceiling is the one that refuses upgrades with `503 stream_limit`.
- **frames dropped per stream** — each connection counts its own drops, reported on its
  closing log line as `dropped=`. A gauge makes "one client is too slow" and "every
  client is too slow" different signals; the log lines only say the second one, and
  only after the connections have ended.

A third, cheap and honest: messages received per topic and messages skipped per topic —
an undecodable message is a `warn` line today, so a producer changing its format is
visible only as a flood of identical lines rather than a rate.

## Rate limiting

`POST /auth/login` and `POST /users` are the two endpoints worth limiting: a
login costs a bcrypt comparison, and signup costs one too. Nginx is the right
place because it is the only thing that sees a client address, and the gateway
deliberately does not read `X-Forwarded-For`.

`POST /orders` is limited here instead, per user, by `internal/handler`: the bucket
is spent as soon as the token is verified, so an over-limit request is refused before
its body is decoded and nothing reaches `fxts_trading`.
`ORDER_RATE_PER_USER_PER_SEC` (default 5) sets the ceiling. A runaway client on that
endpoint is not costing this service CPU — it is publishing commands another service
executes with money behind them, and nginx cannot tell which user a token belongs to.
The limiter is in-process, so its ceiling is per instance rather than per deployment;
a multi-instance gateway needs a shared counter to make the number mean anything.

Until nginx limits login, it remains a cheap CPU-amplification target: a handful of
requests per second costs the bcrypt budget of the whole pool ceiling.
`DB_MAX_CONNS` bounds database pressure but not CPU.

Whatever limits nginx gains must not cover `location /ws/`. An upgrade is one request
however long the socket lives, so a `limit_req` there refuses the reconnect that follows a
roll — the moment when every client is connecting at once. The ceilings that fit a stream
are the gateway's own, `WS_MAX_CONNECTIONS` and `WS_TRADES_MAX_PER_USER`
(`docs/PRODUCTION.md`, "What is limited, and where").

## Request and write timeouts

`http.Server` sets a 10-second `ReadHeaderTimeout`, so a connection that sends its headers
slowly is closed. `ReadTimeout` and `WriteTimeout` are unset: bodies are capped at 1 MiB by
`http.MaxBytesReader`, which bounds a request body but not a slow or idle connection. Add
timeouts before this is reachable from the public internet.

The streams constrain how. A socket stays open for minutes and receives its next frame
whenever its topic produces one, so a server-wide `WriteTimeout` ends a stream mid-broadcast
and a `ReadTimeout` ends it between frames — both indistinguishable from a broker outage to
the caller. Either timeout has to be set per route, sparing `/ws/`, which the stdlib cannot
do on one `http.Server`: it needs the streams served through a separate server, or the
deadlines applied per connection inside the handlers, where `internal/handler` already sets
one per frame.

## Email ownership

Email uniqueness is enforced, but nothing proves the address belongs to the
person who typed it. Taking an email as an identity claim needs a verification
flow, and until then `email` is a contact field, not an account key. Login is by
username only, which keeps that safe for now.

## Key rotation

Tokens carry no `kid`, so rotating `JWT_KEY` or `JWT_REFRESH_KEY` invalidates
every issued token at once. A `kid` header plus a key set with a retention window
longer than the 7-day refresh TTL would allow a clean rollover.

## HTTP surface

- No `PUT`-style full replacement, no `HEAD`, no conditional requests.
- No request id propagated into logs, so a log line cannot be quoted back to a
  client. A `RequestID` middleware in front of the router is the natural fix.
- No OpenAPI document. `docs/API.md` is the contract today and would drift; a
  generated spec is worth adding once the endpoints settle.
- No sequence number on a stream frame. A caller cannot tell a quiet topic from a frame
  this process dropped because its queue was full — the drop is a log line here and
  invisible there (`docs/PRODUCTION.md`). A monotonic per-connection count, or a gap in
  the snapshot's own numbering, is what would make "I lost some events" knowable; it
  would not recover them, only say so.
- Nothing tells a caller what it missed while it was not connected. The streams are
  live-only (`docs/adr/0008`), so a reconnect gets the snapshot and whatever happens
  next. Closing that gap is the store described in "What happened to an order", not a
  stream change.

## Configuration

`ADMIN_USERNAME` and `ADMIN_PASSWORD` are read from the environment and are
optional, which means a deployment can forget them and never notice beyond one
warning line. A first-run admin password handed out on startup, or an explicit
`--create-admin` mode, is better than a silent warning.

## Testing

The service and HTTP layers are covered against in-memory fakes, and the
repository is covered against real databases when the DSNs are set: `DATABASE_URL`
for this service's own tables, and `TRADING_DATABASE_URL` plus
`TRADING_DATABASE_URL_ADMIN` for `internal/repo/views_test.go`, which seeds
`fxts_trading` as its owner and reads the result back as `fxts_gateway`. Without
those, the view tests skip rather than pretend. Not covered:

- publishing through a real broker. `internal/broker` is checked at compile time and
  by its topic probe; no test connects to Kafka or Pulsar, so a driver regression
  only shows up when the server's startup probe runs,
- the same for consuming: the hub is tested against a fake feed, so a driver that hands
  back a message in a shape `internal/model` cannot read is a `warn` line in production
  rather than a failing test (`docs/PRODUCTION.md`, "What you cannot see"),
- `cmd/accountctl`, including the alias collision that must abort before the
  publish, and the wait for `gateway_accounts` to appear,
- end-to-end tests against the running server (today that is the manual curl
  sequence in `docs/API.md`), and the streams with it: they need a client that speaks
  websocket frames, and there is no such client in this repository. Both streams were
  verified by hand against a real broker with a throwaway program that was deleted
  afterwards, which is why `docs/DEPLOY.md`'s stream check describes what to look for
  rather than a command to run,
- the two socket paths that need a peer which misbehaves on purpose: a ping that gets no
  pong, and an inbound frame over the 4 KiB read limit. Everything else about a socket's
  life is covered over a real client — the close at the token's `exp`, the queue that
  fills while a reader is slow, the shutdown close, inbound frames being ignored — so
  those two are the ones a regression would slip through,
- the graceful-shutdown path, including the streams: the close frame each socket is sent,
  and the drain window that gives up on a peer which answers nothing,
- the purge worker: its tick, its batch cap, and the join before the pool closes.
  The statement behind it is covered by `TestPurgeExpired` against a real
  database, so what is untested is the loop, not the SQL.
- the startup seed against a database that already has an admin,
- bcrypt cost selection under load.

## Logging

`internal/logger` imports `testing` to silence itself under `go test`, which puts
a test dependency in production code. A build tag or an injected writer would
remove it; it is cosmetic, so it stayed.
