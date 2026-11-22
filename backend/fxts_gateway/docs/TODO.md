# Deliberately not built yet

This release is a vertical slice: accounts, a token pair, and the rules that make
them safe. Everything below was left out on purpose, and each entry says what to
do instead when it is needed.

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

## Rate limiting

`POST /auth/login` and `POST /users` are the two endpoints worth limiting: a
login costs a bcrypt comparison, and signup costs one too. Nginx is the right
place because it is the only thing that sees a client address, and the gateway
deliberately does not read `X-Forwarded-For`.

Until that exists, login is a cheap CPU-amplification target: a handful of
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
repository is covered against a real Postgres when `DATABASE_URL` is set. Not
covered:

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
