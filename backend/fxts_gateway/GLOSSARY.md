# Glossary

The vocabulary this service uses. Code, tests, docs and issue titles use these
words for these meanings — not synonyms.

Trading's words are borrowed from `fxts_trading/GLOSSARY.md`, and the words the whole
family shares — *command*, *event*, *quote batch*, *result code*, *source*, the topic
names — are `fxts_common/GLOSSARY.md`'s, rather than redefined here: a *command*, a
*quote*, *margin*, *quota* and *realized PnL* mean here what they mean there. Where the
two services disagree about a word, this file says so, and the disagreement is always at
the API edge — this service answers in lowercase and in RFC 3339, trading stores
uppercase and nanoseconds.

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
(`fxts_trading/docs/adr/0012`). A view that does not exist stops this service at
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

**Command** — the envelope this service publishes, built by `wire.NewCommand`
(`fxts_common/wire`): `schema_version`, `command_id`, `command_type`, `source`, a
timestamp in nanoseconds, and a payload keyed by `account_id` so one account's commands
keep their order on one partition. Trading's vocabulary, taken from the shared contract
rather than invented, which is what means a source or a command type this edge will emit
is one trading knows (`docs/adr/0012`).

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
nothing to retry with and a resent request is a second order. The trade stream uses
it to quiet an exact duplicate and still never sends it: a caller matches an event
to its own request with `order_id` or `close_id`, which is the only key it was ever
given (`docs/adr/0008`).

**Order id** — a UUIDv7 this service mints for a place, and the caller's own for a
close. Minting it here is the whole reason `POST /orders` can answer `202`: the
client has nothing to offer, and trading needs a key it can deduplicate on.

**Pending** — the only status `POST /orders` can honestly answer: the command
reached a topic. It ends when that command's *trade event* arrives on the caller's
trade stream. A caller that never opened one still cannot tell a refusal from an
order nobody consumed, which is the whole reason the stream exists.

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

## Live streams

**Trade event** — one answer from `fx.trades`, translated for this edge: `ok`,
`rejected` or `failed`, lowercase enums, RFC 3339, money as strings. It is trading
answering a command, not a second record of it — `GET /orders` stays the record.
"Complete", "fill" and "status update" are not this word: `ok` means the command took
effect, so an order that opened and an order that closed are different events with the
same status.

**Trade stream** — `/ws/trades`: one caller's own trade events, and nothing else.
Which events are its own is decided by the bindings it had when the connection opened
(`docs/adr/0007`); no account event, no other user's order, no history.

**Quote stream** — `/ws/quotes`: every quote batch, to every connection, with no scope
asked of it. A quote belongs to nobody, so the token on this stream only says which
person a connection is answering to — it grants nothing.

**Quote snapshot** — the freshest quote this process has seen for each symbol, younger
than the freshness window, sent once when a connection opens. It is a broadcast buffer
and not a cache: it holds no one's money and answers nothing about an account. A
symbol it has never seen is simply absent, which is honest rather than a price of zero.

**Fan-out** — every instance of this service receives every message, under its own
group or subscription name, and the split into connections happens inside that one
process. A shared group would hand each instance a fraction of a topic, and a stream
that is silently partial is not a stream (`docs/adr/0007`).

**Live only** — the streams have no history of their own. No endpoint offers catch-up,
nothing is stored here, and an event published while a caller was disconnected is not
something this service will hand to them later (`docs/adr/0008`). The one thing that
changed with `docs/adr/0015` is that a group now has a committed position, so an instance
that restarts under the same `INSTANCE_ID` resumes where it stopped and may hand a caller
what the *topic* still holds from before the gap. That is the broker's memory, not this
process's, and it is bounded by the topic's retention.

## The process and its surface

**Adapter** — which transport this process actually talks to, chosen once in
`internal/mq` from `MQ_KIND`: `kafka` or `pulsar`, the same variable and the same values
`fxts_trading` and `fxts_risk` read. Nothing above `internal/mq` knows which one it got,
and neither kind is a default — an unset `MQ_KIND` is a deploy that left a variable out
(`docs/adr/0010`).

**Verified topics** — the set the startup gate confirmed exists on the cluster, which
every producer and consumer in this process must name a member of. A topic is never
created here: on Pulsar a topic conjured by a client's metadata fetch arrives
non-partitioned, which breaks trading's partitioning silently rather than loudly
(`fxts_common/docs/adr/0003`, `docs/adr/0010`).

**Operational port** — `DEBUG_PORT`, default `8084`: `/healthz`, `/readyz`, `/metrics`
and `/debug/pprof`. It is not the port a proxy routes, and nothing operational is
answered on the caller's port (`docs/adr/0011`).

**Liveness** — `/healthz`, which answers 200 whenever the process is running and says
nothing else. Anything it could report about the market, a restart cannot fix.

**Readiness** — `/readyz`, which answers once startup is genuinely finished: both
databases answered, the topics verified, both consumers started, the API listening. It is
withdrawn first on SIGTERM, before the drain window, so an orchestrator rolling this
process stops sending it work while its streams are still open.

**Consumer lag** — how far behind *this instance* is on a topic, read every
`metricsInterval`. The number means that rather than "the topic is behind", because the
groups are per-instance (`docs/adr/0007`), and it only exists because offsets are
committed at all (`docs/adr/0015`).

**Refused message** — one a stream could not use: undecodable, not a trade, naming no
account, stamped beyond the skew window. It is counted
(`fxts_gateway_messages_refused_total{topic}`), logged, and acknowledged anyway —
retrying a message no decode will ever accept holds the topic behind it.

**Frame** — what a stream sends: `trade_event`, `quote_batch`, `quote_snapshot`,
`status`. Every frame names itself in `type`, and a frame is not a record of anything:
`GET /orders` is the record (`docs/adr/0008`).

## Refusals

**Field rule** — a refusal decided from the value alone: its shape, its length, its
spelling, or which fields a body may name. Answered before anything is read, with
`422 validation_failed` naming the field. An operator at a terminal is held to the
same rules as a caller over HTTP, so there is one list rather than two
(`docs/adr/0006`).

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

**Money** — `numeric(38,10)` read as `col::text` and answered as a JSON string with ten
decimals, which is the contract's fixed scale (`fxts_common/docs/adr/0005`). On the
streams it is `wire.Money`, an exact decimal parsed from the message and rendered back
with `wire.Text` — never a float (`docs/adr/0012`). `amount` is the exception, being
integer units of an order rather than money, and `wire.MaxAmount` is its ceiling on both
this API and trading's. A quote's `ask` and `bid` are the producer's own text: they
cross the quote stream as written, so this edge does not forward its own rounding of a
price it did not set.

**Timestamp** — `bigint` nanoseconds in trading's views and in its topic messages,
`timestamptz` in this service's own rows, `time.Time` in Go, and RFC 3339 at the API
edge for all three — HTTP responses and both streams alike.

**Status** — lowercase at this API: `active`, `deleted`, `open`, `closed`, `pending`,
`ok`, `rejected`, `failed`. Trading stores the first five uppercase and the last three
as `OK`/`REJECTED`/`FAILED`, and the translation happens at the seam rather than in a
query. `?status=` accepts `open` and `closed` only, because `pending` is not a row
anything can filter on and no stream takes a filter. `ok` says the command took
effect — an order opened, or a close applied — never that a position is gone.

## Deliberately not in this vocabulary

**Client order id** — there is none. `POST /orders` mints the `order_id` itself, so
a caller has no idempotency key to supply and nothing to retry with
(`docs/adr/0003`).

**Account status here** — the gateway stores none. `account_bindings` has no status
column: `active`/`deleted` is trading's fact about the account, read from the view.

**Cache** — none for trading's money: a read that reaches trading reads trading, so a
balance is as fresh as the view and an outage is visible immediately instead of being
answered from stale data. The streams hold a broadcast buffer instead — a *quote
snapshot* and the command ids of the last events — which stores nobody's state, is not
consulted by any read, and is allowed to be wrong about the market for as long as the
next batch takes to arrive.

**`DELETE_ACCOUNT`** — trading has no such command, which is why no account can be
unbound and `DELETE /users/me` answers `409 accounts_exist` rather than deleting a
user out from under their positions.

**Pre-check** — `POST /orders` validates nothing about money: no balance, no quota,
no symbol existence. This service holds no account state, so any number it could
check against is a copy that may be wrong in either direction, and trading's guard
is the one that decides.

**Metrics** — the counters and gauges on `/metrics`, named `fxts_gateway_*`. The three
that matter are the ways this service fails quietly: a stream-slot ceiling nobody can see
from outside, frames dropped to a client that stopped reading, and a consumer that stopped
being handed messages (`docs/adr/0013`). No per-user, per-account or per-symbol labels.
