# 3. A posted order is answered from the publish, never from a read-back

Status: accepted.

## Context

`POST /orders` asks `fxts_trading` to place or close something. Trading has no read
API and applies commands from a topic later, which leaves the endpoint with a
question it cannot fully answer: what status should the response carry?

Options that were available:

- **`200` with the order.** Requires the row to exist, which it does not: trading has
  not consumed the command yet, so there is nothing to read back. A `SELECT` right
  after publishing would report "not there" for a command that is queued normally.
- **A local `orders` table in the gateway** that records the submission, so the
  response can be built from a row the gateway owns. That is a second copy of trading's
  state, with a status column that is a guess until trading's view agrees — and the
  only thing that makes that table true is a consumer that updates it from
  `fx.trades`, which does not exist yet (`docs/fxts_gateway/TODO.md`).
- **`202` from the publish.** Says exactly what happened and nothing more.

The second option is where a gateway normally ends up, and it is the one this
repository declines for now: it buys a status the gateway cannot verify and costs a
table whose correctness depends on a parked consumer.

## Decision

`POST /orders` publishes one command, and its response describes only that publish:

- `202` with `{"order_id": "01…", "status": "pending"}` — `202` because the work is
  queued, not done, and `pending` because that is the only honest status: the order
  will become `open` or disappear, and the gateway cannot yet tell which. For a close,
  `order_id` is the order the caller named.
- No read-back, no local row, no `command_id`. A place gets a gateway-minted UUIDv7
  `order_id` back, because that id is trading's idempotency key and the client has
  nothing to offer; it is also what the client searches `GET /orders` with.
- Exactly one publish attempt per request, with a fresh UUIDv7 `command_id` minted for
  that attempt and never kept. Trading treats `command_id` as the dedup key and
  `order_id`/`close_id` as the conflict key: a replay with an unchanged payload is a
  no-op `duplicate`, while the same `order_id` under a new `command_id` with a
  *different* payload is `ORDER_CONFLICT`.

The asymmetry is stated rather than hidden: the gateway publishes at most once and
trading executes at least once, so a client whose response was lost cannot retry
safely. A lost `202` for a place means the client never learned the `order_id`, so the
only thing it can publish again is a new order — a second position. Republishing a
close is safe, because its `order_id` and `close_id` are the same as before.
`docs/fxts_gateway/API.md` documents the same thing under `POST /orders`.

## Consequences

- Nothing is promised that trading has not agreed to. A `202` means "the command
  reached the broker with this `account_id` as its partition key", and nothing else.
- A rejected order — insufficient quota, no quote, account deleted — is invisible
  until `fx.trades` has a consumer. Until then an order that was refused looks the
  same as one that was dropped, and the only record of the attempt is one `info` log
  line carrying `command_id`, `user_id`, `account_id` and `order_id`.
- `command_id` cannot be correlated later, so a maintainer answering "what did this
  user publish at 14:03?" reads logs. `docs/fxts_gateway/TODO.md` parks the store that would make
  it a query.
- The endpoint publishes, so it is rate limited in-process per user
  (`ORDER_RATE_PER_USER_PER_SEC`): a runaway client here commands another service's
  money, unlike the read endpoints, where nginx's limit is enough.
- `TOPIC_ORDERS` is required at startup and probed against the real broker before the
  first request is served: an endpoint that answers `202` and publishes nothing would
  be worse than an endpoint that does not exist. Trading's side of the dedup contract
  this relies on is `docs/adr/fxts_gateway/0001` in `fxts_trading`.
