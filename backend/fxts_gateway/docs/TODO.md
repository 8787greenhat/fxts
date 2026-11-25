# Deliberately not built yet

This release is a vertical slice: accounts, a token pair, the rules that make them
safe, and a read path and a publish path into `fxts_trading`. Everything below was
left out on purpose, and each entry says what to do instead when it is needed.

## What happened to an order

`POST /orders` publishes and answers `pending`. Nothing comes back: the gateway
publishes only, so an order that `fxts_trading` rejected — `INSUFFICIENT_QUOTA`,
`NO_QUOTE`, `QUOTE_STALE`, `ACCOUNT_DELETED` — is indistinguishable from one that was
never consumed. Both look like "no such order in `GET /orders`".

The answer is a consumer for `fx.trades`, which already carries those rejections,
and then a decision about where to keep the outcome:

- **a gateway-side store** of submitted commands, so `GET /orders` can report a
  status for an order trading never opened. That is a second copy of trading's state
  with a staleness window, and it needs a retention rule.
- **a rejection endpoint** that reads the status stream and reports it without
  storing order state — less to keep true, and it cannot answer "what happened to the
  order I placed an hour ago" once the event ages out.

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

## Request and write timeouts

`http.Server` currently sets no `ReadHeaderTimeout`, `ReadTimeout`, or
`WriteTimeout`. Bodies are capped at 1 MiB by `http.MaxBytesReader`, which bounds
a request body but not a slow or idle connection. Add timeouts before this is
reachable from the public internet.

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
- `cmd/accountctl`, including the alias collision that must abort before the
  publish, and the wait for `gateway_accounts` to appear,
- end-to-end tests against the running server (today that is the manual curl
  sequence in `docs/API.md`),
- the graceful-shutdown path,
- the purge worker: its tick, its batch cap, and the join before the pool closes.
  The statement behind it is covered by `TestPurgeExpired` against a real
  database, so what is untested is the loop, not the SQL.
- the startup seed against a database that already has an admin,
- bcrypt cost selection under load.

## Logging

`internal/logger` imports `testing` to silence itself under `go test`, which puts
a test dependency in production code. A build tag or an injected writer would
remove it; it is cosmetic, so it stayed.
