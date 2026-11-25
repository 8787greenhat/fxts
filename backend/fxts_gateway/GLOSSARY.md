# Glossary

The vocabulary this service uses. Code, tests, docs and issue titles use these
words for these meanings — not synonyms.

Trading's words are borrowed from `../fxts_trading/GLOSSARY.md` rather than
redefined: a *command*, a *quote*, *margin*, *quota* and *realized PnL* mean here
what they mean there. Where the two services disagree about a word, this file says
so, and the disagreement is always at the API edge — this service answers in
lowercase and in RFC 3339, trading stores uppercase and nanoseconds.

## Accounts and ownership

**Binding** — one `account_bindings` row: this service's decision that a `user_id`
owns an `account_id`, plus what they call it. It is the only place ownership lives
and the only thing this service writes about accounts (`docs/adr/0002`). It carries
no money: balance, quota and margin are `fxts_trading`'s numbers, keyed by the same
id.

**Account id** — a UUIDv7 this service mints, in `cmd/accountctl`, and never
reuses. It is the natural key `fxts_trading` deduplicates on, which is why
provisioning is safe to re-run and why one id means the same account on both sides
of the boundary (`docs/adr/0005`).

**Alias** — the label a user sees in `GET /accounts`. 1 to 40 characters after
trimming, no control characters, unique per user compared case-insensitively while
the case they typed is preserved. `PUT /accounts` may change it and nothing else,
and renaming a deleted account still works: the alias is this service's row, so it
does not inherit trading's refusal to touch a deleted account.

**Provisioning** — attaching a trading account to a user: mint the id, insert the
binding, publish `CREATE_ACCOUNT`. `cmd/accountctl` is the only thing that does it
(`docs/adr/0001`), and no endpoint can start it.

**Unprovisioned** — a binding whose `account_id` has no row in `gateway_accounts`
yet: the command is on a topic and the consumer has not reached it. It renders as
`provisioned: false` with null money, which is a true answer rather than a zero
balance the caller would trade against.

**Deleted account** — `status: "deleted"` in `fxts_trading`. `GET /accounts` hides
it unless `?include_deleted=true`; `GET /orders` never does, because an order
history that silently lost rows when an account was deleted cannot be paged
through. Nothing here can delete an account (`docs/TODO.md`).

## Reaching trading

**Read view** — one of `gateway_accounts`, `gateway_orders`, `gateway_closes`:
everything this service may read from the other database
(`../fxts_trading/docs/adr/0012`). A view that does not exist stops this service at
startup; a view that stops answering during a request answers `503
trading_unavailable`, never an empty list and never a missing order.

**Read pool** — the second `pgxpool`, opened with `TRADING_DATABASE_URL` as the
`fxts_gateway` role: SELECT on those three views and nothing else. A write through
it fails in the database with `42501`, and `internal/repo/views_test.go` asserts
that rather than trusting the grant.

**Ownership filter** — the `account_id = ANY($1::uuid[])` clause on every trading
read, fed from the caller's own bindings. Identity is applied before the query
runs, so a view with no `user_id` column is not a hole in it.

**Binding join** — the shape a trading request takes: bindings for ownership, the
`users` row through the same join for status and role, then the views for money. It
is what makes a suspension stop an order before anything is published, and what
makes a demotion change the `source` on the command rather than the token.

**Command** — the envelope this service publishes: `command_id`, `command_type`,
`source`, `timestamp` in nanoseconds, and a payload keyed by `account_id` so one
account's commands keep their order on one partition. Trading's vocabulary, taken
from it rather than invented.

**Publish** — send one command and wait for the broker's ack. At most once from
this process: no retry, no outbox, nothing stored (`docs/adr/0003`).

**Rate limit** — one user's ceiling on `POST /orders`, `ORDER_RATE_PER_USER_PER_SEC`
commands a second with a burst of the same size. A token bucket in memory, held by
`internal/handler` and spent before the request reaches `internal/service`: what a
refusal guarantees is that nothing was published. Per gateway instance, not per
deployment (`docs/TODO.md`).

**Command id** — a fresh UUIDv7 per publish attempt, logged once and never stored
or returned. Trading's idempotency key is the payload's natural key
(`order_id`/`close_id`), not this, so a client that never received its `202` has
nothing to retry with and a resent request is a second order.

**Order id** — a UUIDv7 this service mints for a place, and the caller's own for a
close. Minting it here is the whole reason `POST /orders` can answer `202`: the
client has nothing to offer, and trading needs a key it can deduplicate on.

**Pending** — the only status `POST /orders` can honestly answer: the command
reached a topic. A rejection by trading looks identical from here until the
`fx.trades` consumer in `docs/TODO.md` exists.

**Source** — who published: `GATEWAY_USER`, `GATEWAY_ADMIN` or `ACCOUNTCTL`, read
from `users.role` on this service's own database at publish time — never from a
token claim, and never from a request field. Attribution only: trading grants
nothing for it (`docs/adr/0004`).

## Access

**Access token** — a 15-minute HS256 JWT carrying `user_id` and `scope`, verified
without touching the database.

**Refresh token** — a 7-day JWT whose `jti` is a row in `refresh_tokens`: one per
user, rotated on every refresh, deleted on logout. It is the only revocation this
service has, which is why logout stops sessions and does not stop the token in
hand.

**Scope** — what an access token may do: `orders:read`, `orders:write`,
`accounts:read`, `accounts:write`. Derived from the role at issue and re-derived at
refresh, checked by name at each endpoint before any work happens, and never
re-checked against the database mid-session (`docs/adr/0004`). A missing scope is
`403 scope_missing`; the service is never reached.

**Role** — `user` or `admin` in `users.role`. It changes what a published command
says about who sent it, not what its bearer may do: both roles carry the same four
scopes, and `GATEWAY_ADMIN` grants nothing beyond `user`.

**Suspension** — `users.status = 'suspended'`, reachable today only as a database
write. Reads of one's own record still answer; every write refuses with
`403 user_suspended`, including refresh, which refuses *before* rotating so that
lifting a suspension does not require a new login.

## Refusals

**Field rule** — a refusal decided from the value alone: its shape, its length, its
spelling, or which fields a body may name. Answered before anything is read, with
`422 validation_failed` naming the field. An operator at a terminal is held to the
same rules as a caller over HTTP, so there is one list rather than two
(`docs/adr/0006).

**Read rule** — a refusal only a lookup can decide: whether the account or order is
the caller's, whether a name or address is still free, whether the account is live,
whether the caller is over their per-second budget. Those come after the field rules,
and their answers are `401`, `403`, `404`, `409` and `429`.

## Paging and money

**Keyset page** — `GET /orders` paging: `(created_at, order_id) DESC`, with the
previous page's last row as a strict `<` bound. The tie-break is what makes two
orders written in the same nanosecond land on one side of a boundary rather than
one on each.

**Cursor** — the last row of a page, encoded as base64url of `nanos:uuid`. Opaque
by contract, and only by that contract: `internal/service/cursor.go` promises that
a client passes it back unchanged, so a client that parses it is unsupported and
free to break. One that does not decode is a field rule answered before a page is
read. Absent on the last page, and there is no offset or page number — trading keeps
writing while a client pages, and an offset can repeat or skip.

**Money** — `numeric(38,10)` read as `col::text` and answered as a JSON string with
ten decimals. No float and no decimal arithmetic anywhere on the path. `amount` is
the exception, being integer units of an order rather than money.

**Timestamp** — `bigint` nanoseconds in trading's views, `timestamptz` in this
service's own rows, `time.Time` in Go, and RFC 3339 at the API edge for both.

**Status** — lowercase at this API: `active`, `deleted`, `open`, `closed`,
`pending`. Trading stores the first four uppercase, and the translation happens at
the seam rather than in a query. `?status=` accepts `open` and `closed` only,
because `pending` is not a row anything can filter on.

## Deliberately not in this vocabulary

**Client order id** — there is none. `POST /orders` mints the `order_id` itself, so
a caller has no idempotency key to supply and nothing to retry with
(`docs/adr/0003`).

**Account status here** — the gateway stores none. `account_bindings` has no status
column: `active`/`deleted` is trading's fact about the account, read from the view.

**Cache** — there is none. A read that reaches trading reads trading, so a balance
is as fresh as the view and an outage is visible immediately instead of being
answered from stale data.

**`fx.trades`** — this service does not consume it, so nothing here knows whether a
command succeeded or was rejected.

**`DELETE_ACCOUNT`** — trading has no such command, which is why no account can be
unbound and `DELETE /users/me` answers `409 accounts_exist` rather than deleting a
user out from under their positions.

**Pre-check** — `POST /orders` validates nothing about money: no balance, no quota,
no symbol existence. This service holds no account state, so any number it could
check against is a copy that may be wrong in either direction, and trading's guard
is the one that decides.

**Metrics** — there are none. A publish failure, a `429`, or a slow trading read is
a log line only (`docs/TODO.md`).
