# API

Plain HTTP, JSON both ways. One prefix, `/ws/`, holds the two websockets that deliver
instead of answering. nginx sits in front and terminates TLS; the gateway itself never
reads `X-Forwarded-For` or `X-Forwarded-Proto` — and an upgrade needs a proxy block that
passes it through (`docs/PRODUCTION.md`).

## Content type

Requests with a body must send `Content-Type: application/json`. A wrong type is
`400 invalid_content_type` rather than a confusing parse failure. Bodies are
capped at 1 MiB, must be a JSON object, and must name at least one field.

Each endpoint accepts exactly the fields it documents. Anything else — a
`role`, a `status`, an `id` — is refused with `400 field_not_allowed`, so a
client cannot ask to be an admin and cannot rewrite a field the server owns.

Every other refusal that can be decided from the request alone — a value's shape,
its length, its spelling, which fields an action may name — is answered before
anything is read, as `422 validation_failed` naming the field: no query, no bcrypt
comparison, no publish (`docs/adr/0006`). What needs a lookup comes after, and is
`401`, `403`, `404`, `409` or `429`.

## Authentication

`POST /auth/login` returns a pair:

```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "refresh_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "token_type": "Bearer",
  "expires_in": 900
}
```

The access token goes in `Authorization: Bearer <access_token>` on every
`/users/me`, `/accounts`, `/orders` and `/ws/` route, and lives for 15 minutes. On the
two `/ws/` routes it is only ever read from the upgrade request — a stream has no later
request to re-check it on, so the connection ends when the token does (`docs/API.md`).
The refresh token belongs only to `POST /auth/refresh` and `POST /auth/logout`, in the
JSON body; it is not a bearer token and presenting it as one gets `401 token_invalid`.

Signing keys are separate per token type, so a refresh token can never verify as
an access token even if its claims are rewritten. `docs/AUTH.md` has the details.

### Scopes

An access token also carries a `scope` claim, derived from the user's role when the
token is issued and again on every refresh. The account and order endpoints each
require one named scope and refuse a token without it (`403 scope_missing`); the
`/users/me` and `/auth` routes need none, because they act on the caller's own account.
`GET /ws/trades` is guarded by `orders:read` rather than by a fifth scope — it is the
same information the scope already covers, delivered — and `GET /ws/quotes` checks no
scope at all while still requiring a token (`docs/adr/0004`).

| Scope            | Endpoint                            |
| ---------------- | ----------------------------------- |
| `accounts:read`  | `GET /accounts`                     |
| `accounts:write` | `PUT /accounts`                     |
| `orders:read`    | `GET /orders` and `GET /ws/trades`  |
| `orders:write`   | `POST /orders`                      |

Both roles carry all four — `docs/adr/0004` explains why an admin gets no extra
reach here.

## Endpoints

### POST /users

Public signup. Anyone can create an account, and the account is always a `user`:
`role` and `status` are not accepted here, and `admin` accounts exist only from
the startup seed.

```json
{"username": "alice", "password": "correct horse battery", "email": "Alice@Example.com"}
```

`201` with the account view:

```json
{
  "id": "01a202ba-db7d-7422-9a48-72b9239f4ee4",
  "username": "alice",
  "email": "Alice@Example.com",
  "role": "user",
  "status": "active",
  "created_at": "2026-11-22T10:04:11Z",
  "updated_at": "2026-11-22T10:04:11Z"
}
```

Username is normalized to lowercase as it is checked, before the account is looked
up or stored, so `Alice` and `alice` are the same account. Email is stored exactly
as given, and uniqueness compares it lowercased, so `Alice@Example.com` and
`alice@example.com` collide. Passwords are 8 to 72 characters with no complexity
rule — length is the only thing bcrypt actually cares about.

Failures: `422 validation_failed`, `409 duplicate_username`, `409 duplicate_email`.

### POST /auth/login

```json
{"username": "alice", "password": "correct horse battery"}
```

`200` with a token pair. The username is matched case-insensitively. A wrong
username and a wrong password produce the identical `401 invalid_credentials`,
and the server spends the same time on both, so the response cannot confirm
which accounts exist. A missing `username` or `password` field is the different
case, and answers `422 validation_failed`: that is a malformed request, not a
failed guess. A suspended account answers `403 user_suspended`.

Logging in replaces the user's refresh token. The token from an earlier session
stops working: it is not revoked by a call, it simply stops being current.

### POST /auth/refresh

```json
{"refresh_token": "eyJhbGciOi..."}
```

`200` with a new pair. Rotation is compare-and-swap on the stored token id, so
only one of several concurrent refreshes wins; the losers get
`401 refresh_token_invalid` and nothing is revoked. The new refresh token has a
fresh 7 days, which is what keeps an active client logged in indefinitely.

### POST /auth/logout

```json
{"refresh_token": "eyJhbGciOi..."}
```

`204` with no body. It answers `204` whether or not that token is still stored,
so a client can always clean up. The access token is untouched and stays valid
until it expires — logout stops refreshes, not the current session.

### GET /users/me

`200` with the account view, including `status`. A suspended account is still
readable, which is how a client finds out why its writes started failing. The
access token is verified without a database read; loading the row is what
reports a deleted account, and that is `401 user_not_found`.

### PATCH /users/me

Only `username` and `email`, each optional; an omitted field is left alone.
Sending `{}` is `400 empty_body`, and a write on a suspended account is
`403 user_suspended`.

```json
{"username": "bob", "email": "new@example.com"}
```

`200` with the updated view. The `id` never changes, which is why renaming an
account does not invalidate its tokens: claims carry the id, not the username.

### PUT /users/me/password

```json
{"current_password": "correct horse battery", "new_password": "brand new password"}
```

`200` with no body, and no new tokens. The current password is required so a
stolen access token cannot take over an account. A wrong current password is
`401 invalid_credentials`, checked before the new password is even inspected.

A successful change revokes the refresh token. The access token in hand stays
valid for up to 15 minutes, and the next thing a client must do is log in again.
That trade-off is spelled out in `docs/AUTH.md`.

### DELETE /users/me

`204` with no body. The account is gone permanently, and its refresh token goes
with it. Suspension does not block deletion: deletion is how a suspended account
gets out.

A user with trading accounts cannot be deleted: `409 accounts_exist`. The binding
table's foreign key is `ON DELETE RESTRICT`, so deleting the user would orphan the
positions those accounts hold, and nothing tells `fxts_trading` about it. Closing the
accounts first is `docs/TODO.md`, not this release.

### GET /accounts

`accounts:read`. `200` with every trading account the caller owns, newest first:

```json
{
  "items": [
    {
      "account_id": "01a202ba-db7d-7422-9a48-72b9239f4ee4",
      "alias": "Main account",
      "status": "active",
      "balance": "998500.0000000000",
      "quota": "998350.0000000000",
      "open_orders": 2,
      "used_margin": "150.0000000000",
      "provisioned": true,
      "created_at": "2026-11-22T10:04:11Z"
    }
  ]
}
```

`status` is `active` or `deleted`, and deleted accounts are left out unless
`?include_deleted=true`. There is no pagination: one user has a handful of accounts,
and the list is not a history.

Money is a decimal string with `fxts_trading`'s 10 fixed decimals, never a number.
`balance` and `quota` are what trading holds — quota is what the account may still
commit, its balance minus the margin still locked — while `open_orders` and
`used_margin` are aggregated over that account's open positions. When all four are
`null` and `provisioned` is `false`, the gateway owns the binding but `fxts_trading`
has not created the account yet — the binding was written and the `CREATE_ACCOUNT`
command has not been applied, or trading refused it. The account still appears,
because the binding and the alias belong to the caller either way.

`GET /accounts` reads trading's database on every request. If that read fails the
answer is `503 trading_unavailable`; it is never a partial list.

### PUT /accounts

`accounts:write`. Renames one account and nothing else:

```json
{"account_id": "01a202ba-db7d-7422-9a48-72b9239f4ee4", "alias": "Swing trading"}
```

`200` with the account's whole body, in the same shape as one entry above, so the
caller does not need a second request. `alias` is 1 to 40 characters after trimming,
may contain spaces and any script, and may not contain control characters. Case is
kept as typed; uniqueness is per user and case-insensitive, so `Main` and `main`
collide — `409 alias_taken`.

Renaming a deleted account is allowed: an alias is a label, and a label on a closed
account is still useful. Renaming cannot move an account between users, change its
status, or touch its money (`docs/adr/0002`), and there is no `POST /accounts` at all
(`docs/adr/0001`).

### GET /orders

`orders:read`. One page of the caller's order history, newest first, oldest page last:

```json
{
  "items": [
    {
      "order_id": "01a202c0-3f7d-7a11-8b42-1c7d9a55e0f3",
      "account_id": "01a202ba-db7d-7422-9a48-72b9239f4ee4",
      "symbol": "EURUSD",
      "side": "buy",
      "amount": 1000,
      "status": "closed",
      "open_price": "1.0845000000",
      "margin": "108.4500000000",
      "created_at": "2026-11-22T10:05:02Z",
      "close": {
        "close_id": "01a202d8-91aa-7e03-92c1-4b0f6e2c88d1",
        "source": "GATEWAY_USER",
        "close_price": "1.0872000000",
        "balance_change": "2.7000000000",
        "created_at": "2026-11-22T11:00:00Z"
      }
    }
  ],
  "next_cursor": "MTc5NTM0MTkwMjAwMDAwMDAwMDowMWEyMDJjMC0zZjdkLTdhMTEtOGI0Mi0xYzdkOWE1NWUwZjM"
}
```

`status` is `open` or `closed` — an order the gateway published that trading has not
applied yet has no row here, because there is nothing to report about it. `close` is
`null` while the order is open. `balance_change` is the realized PnL trading credited,
and `source` is who closed it: `GATEWAY_USER`, `GATEWAY_ADMIN`, `RISK_ENGINE` for a
forced close, or `ACCOUNTCTL`.

Query parameters, all optional:

| Parameter     | Meaning                                                       |
| ------------- | ------------------------------------------------------------- |
| `limit`       | Page size, 1 to 200, default 50                               |
| `cursor`      | `next_cursor` from the previous page; opaque                  |
| `status`      | `open` or `closed`                                            |
| `account_id`  | Only this account's orders                                    |
| `symbol`      | Only this symbol, exact and case-sensitive                    |

`next_cursor` is absent on the last page. It is an opaque keyset position over
`(created_at, order_id)`, so a page boundary cannot split two orders written in the
same nanosecond and a page cannot drift as new orders arrive above it. A cursor the
caller mangles or invents is `422 validation_failed`; a client passes it back and
never reads it. A `limit` outside 1 to 200, a `status` that is neither `open` nor
`closed`, a `symbol` in the wrong spelling, and an `account_id` that is not a uuid
are each the same answer naming the parameter — and none of them reaches trading's
database.

Orders on a deleted account are included, unconditionally: order history outlives the
account, and that is the main reason a deleted account keeps its binding.

### POST /orders

`orders:write`. One endpoint, two shapes, picked by `action`:

```json
{"action": "place", "account_id": "01a202ba-…", "symbol": "EURUSD", "side": "buy", "amount": 1000}
{"action": "close", "account_id": "01a202ba-…", "order_id": "01a202c0-…"}
```

`202` with the order's id and a status that means only "queued":

```json
{"order_id": "01a202c0-3f7d-7a11-8b42-1c7d9a55e0f3", "status": "pending"}
```

For a place, `order_id` is minted here and is what to search `GET /orders` with; for a
close it is the order the caller named. `pending` is not a promise: the gateway published
a command and read nothing back in this response, so it cannot know whether
`fxts_trading` will accept it (`docs/adr/0003`). The answer arrives somewhere else — a
`GET /ws/trades` socket that is already open receives a `trade_event` naming the same
order with `"status":"rejected"` and an `error_code` (`docs/TODO.md` for what a caller
that was never connected can still not ask).

Each action accepts exactly its own fields. A `place` that carries `order_id`, or a
`close` that carries `symbol`, `side` or `amount`, is `422 validation_failed` naming
the field: quietly ignoring a field would leave the caller believing a request the
gateway did not make. `symbol` is 6 to 9 uppercase letters, `side` is `buy` or `sell`,
and `amount` is a positive integer no larger than 1000000000 — `fxts_trading`'s rules,
checked before the command is published so a bad order fails with a message instead of
landing in a dead-letter queue.

`account_id` must be the caller's own, and for a close `order_id` must be an order on
that account. Both answer `404` — `account_not_found` and `order_not_found` — for
either "not yours" or "does not exist", so ids cannot be enumerated here. A suspended
user is `403 user_suspended`, and more than `ORDER_RATE_PER_USER_PER_SEC` commands in
one second is `429 too_many_requests`. That refusal is the HTTP layer's own: it is
decided after the token is verified and before the body is read, so an over-limit
command is never validated, never read against `fxts_trading`, and never published.

What leaves the gateway is one command envelope, published to `TOPIC_ORDERS` keyed by
`account_id`, with `source` set from the caller's role:

```json
{
  "command_id": "01a202e1-…",
  "command_type": "PLACE_ORDER",
  "source": "GATEWAY_USER",
  "timestamp": 1795342502123456789,
  "payload": {
    "user_id": "01a202ba-…",
    "account_id": "01a202ba-…",
    "order_id": "01a202c0-…",
    "symbol": "EURUSD",
    "side": "BUY",
    "amount": 1000
  }
}
```

`command_id` is a fresh UUIDv7 per publish attempt, is never stored, and is never sent
to the caller. The message key is `account_id`, which is what keeps one account's
commands in order on one partition — the same rule `fxts_trading`'s consumers rely on.
A close sends the same envelope with `command_type: "CLOSE_ORDER"` and a payload of
`user_id`, `account_id`, `close_id` and `order_id`, where `close_id` is minted here.

`timestamp` is nanoseconds on this host's clock, and `fxts_trading` refuses a command
older than `CMD_MAX_AGE` (30s) or stamped more than `CMD_MAX_SKEW` (5s) ahead, so a
gateway with a drifting clock has its commands rejected in the other service rather
than here. NTP is part of the deployment, not a nicety.

Because the gateway publishes at most once and trading executes at least once, a
client that never received the `202` cannot retry safely: it never learned the
`order_id`, so publishing again places a second order.

## Live streams

Two endpoints deliver instead of answering: `GET /ws/trades` and `GET /ws/quotes`. Both
are websockets, both require the access token, and both are one-way — anything a client
sends after the upgrade is ignored, up to 4 KiB, and crossing that closes the socket at
`1009`. Nothing here is a request body or a query parameter: the streams carry events,
not commands, and `POST /orders` stays the only way to place one.

The token is the `Authorization: Bearer <access_token>` header **of the upgrade request**
and nowhere else. There is no token in a query parameter, because a URL lands in nginx
access logs, and no first-frame handshake, because a stream that has not been
authenticated has already been opened. A browser's `WebSocket` cannot set that header, so
these two endpoints are for services and clients that control their own request headers —
not for pages (`docs/AUTH.md`, `docs/adr/0007`).

A refusal before the upgrade is the same JSON envelope as every other endpoint: an
upgrade that is refused answers a status, not a `101` that then streams nothing. Once the
socket exists, a refusal is a close code, and sometimes a `status` frame first.

| Before the upgrade             | Answer                                       |
| ------------------------------ | -------------------------------------------- |
| no token                       | `401 missing_authorization`                  |
| expired or bad token           | `401 token_expired` / `token_invalid`        |
| `/ws/trades` without scope     | `403 scope_missing`                          |
| suspended user                 | `403 user_suspended`                         |
| a plain `GET`, not an upgrade  | `400 websocket_upgrade_required`             |
| this gateway is leaving        | `503 gateway_shutting_down`                  |
| no stream slots left           | `503 stream_limit`                           |
| every trade stream for a user  | `429 too_many_streams`                       |

The last two additionally carry `Retry-After: 1`. Both say this instance is full rather
than that the request was wrong, and one second is the only honest answer to "when can I
connect"; `503 gateway_shutting_down` carries none, because a different instance may take
the socket immediately.

### Frames

Every frame names itself, so a caller never has to remember which endpoint it opened:

| `type`           | Sent on       | When                                                       |
| ---------------- | ------------- | ---------------------------------------------------------- |
| `trade_event`    | `/ws/trades`  | trading answered one of your accounts' order commands      |
| `quote_batch`    | `/ws/quotes`  | one `fx.quotes` message, as it arrived                     |
| `quote_snapshot` | `/ws/quotes`  | once, as the connection opens                              |
| `status`         | both          | something changed about the stream, not about the market   |

Timestamps are RFC 3339 with nanoseconds, in UTC. Money — `order_quote`, `margin`,
`close_quote`, `balance_change`, `margin_returned`, `balance_after`, `quota_after`,
`ask`, `bid` — is a JSON **string**, with the decimals exactly as the producer wrote them.
A JSON float would re-round them, and this API never does that to money
(`docs/adr/0006`).

### GET /ws/trades

`orders:read` — the same scope `GET /orders` asks for, because this is the same
information delivered rather than polled.

You receive the trade events of the accounts bound to your user, and no other. Which
accounts those are is read once, when the upgrade happens; nothing can unbind an account
today (`DELETE /users/me` answers `409 accounts_exist`), so that set cannot go stale while
the connection lives. A user with no bound accounts connects and streams nothing: that is
the honest answer about a user with nothing of theirs in the topic, not an error.

Only order commands are streamed — `place_order`, `close_order`, `force_close`. An account
command is not a trade, and `GET /accounts` is already the answer about an account.

```json
{"type": "trade_event", "account_id": "01a21b5e-…", "command_type": "place_order",
 "timestamp": "2026-11-27T05:00:25.39970822Z", "status": "ok",
 "data": {"order_id": "01a21b60-…", "symbol": "EURUSD", "side": "buy", "amount": 1000,
          "order_quote": "1.2002400000", "margin": "120.0240000000"}}
```

A close carries the money that came back, and `balance_after` and `quota_after` only when
trading read them. `close_id` is the close's own id, not the order's:

```json
{"type": "trade_event", "account_id": "01a21b5e-…", "command_type": "close_order",
 "timestamp": "2026-11-27T05:00:30.492495816Z", "status": "ok",
 "data": {"close_id": "01a21b60-5f87-…", "order_id": "01a21b60-579a-…", "symbol": "EURUSD",
          "close_quote": "1.2002400000", "balance_change": "0.0000000000",
          "margin_returned": "120.0240000000", "balance_after": "1000000.0000000000",
          "quota_after": "999759.9520000000"}}
```

```json
{"type": "trade_event", "account_id": "01a21b5e-…", "command_type": "place_order",
 "timestamp": "2026-11-27T05:23:07.152920388Z", "status": "rejected",
 "error_code": "insufficient_quota",
 "error": "INSUFFICIENT_QUOTA: quota 999759.952 below the 120024000 account 01a21b5e-… needs for this batch"}
```

`status` is `ok`, `rejected` or `failed`:

| `status`   | Means                                                             |
| ---------- | ----------------------------------------------------------------- |
| `ok`       | the command took effect — not that a position is gone             |
| `rejected` | trading refused it; `error_code` says why in this API's spelling, `error` in trading's words |
| `failed`   | trading could not process it; `error` is fixed text, `error_code` names the cause |

`error_code` is present whenever trading gave one, lowercased into this API's spelling
(`INSUFFICIENT_QUOTA` becomes `insufficient_quota`). A rejection's `error` is trading's own
sentence, passed through unchanged — which means it repeats the uppercase code inside the
prose, because that sentence is a message rather than an enum. A failure's `error` is the
fixed `"the order could not be processed"`, because what trading returns there is a database
or broker error from another service: it is logged here rather than sent to you.

There is no `command_id` and no `source` on a frame. The first is the wire's idempotency
key and the second is a provenance claim about another service; you match an event to your
own request with `order_id` or `close_id`, which is the only key you were ever given.

A place that was refused carries no `data`: there is no order to describe. `balance_after`
and `quota_after` are absent when trading did not read them — an empty string would read as
a money value of zero.

The connection ends when the access token that opened it expires. That is not a timeout
and not an error: a stream cannot outlive the session that authorized it, so the socket
answers `{"type": "status", "reason": "token_expired", "stream": "trades"}` and closes at
`1000`. Refresh and reconnect is the next move, and the events that were queued before the
token went out are sent first.

`WS_TRADES_MAX_PER_USER` (default 4) is how many trade streams one user may have open on
this instance; above that the upgrade is `429 too_many_streams`.

**This stream is live only.** A message you were not connected for is gone: there is no
replay, no catch-up, and nothing is stored (`docs/adr/0008`). Read the past from
`GET /orders`, which is trading's view and was always the record. A caller that never
connects still cannot tell a refusal from a dropped command — which is what `pending`
meant before this endpoint existed.

### GET /ws/quotes

A valid access token, and **no scope**: a quote belongs to nobody, so there is nothing to
scope. A token is still required, because an anonymous broadcast is a free firehose anyone
can point at a market.

Every connection receives every batch — the same rule as `fxts_trading`'s own quote
consumer, where one instance's batch is not another's to skip (`docs/adr/0007`).

Two entries from each, verbatim from a local run where `fxts_trading`'s `cmd/loadgen` was
publishing eight symbols:

```json
{"type": "quote_snapshot", "quotes": [
  {"symbol": "AUDUSD", "ask": "2.20739", "bid": "2.20651", "timestamp": "2026-11-27T05:01:18.347612515Z"},
  {"symbol": "EURUSD", "ask": "1.20024", "bid": "1.19976", "timestamp": "2026-11-27T05:01:18.347612515Z"}]}
```

```json
{"type": "quote_batch", "timestamp": "2026-11-27T05:01:18.546623688Z", "quotes": [
  {"symbol": "EURUSD", "ask": "1.20024", "bid": "1.19976"},
  {"symbol": "GBPUSD", "ask": "2.23879", "bid": "2.23789"}]}
```

The snapshot is the first frame, and it is what saves a caller from waiting a whole batch
interval to learn the current price. Each entry carries its own timestamp, because the
symbols of a snapshot have usually come from different batches — a producer that quotes
them all in one message stamps them alike, as the frame above does. A symbol older than
`WS_QUOTE_MAX_AGE` (default 1s) is left out rather than shown: a connection opened during
an outage gets the symbols the next batch will price, not a week of prices it might
mistake for the market. An empty `quotes` array is therefore a normal first frame —
nothing in `fxts_trading` publishes `fx.quotes` except its own `cmd/loadgen`.

A batch is broadcast as it arrived, after the same drops `fxts_trading` makes: a symbol
that is not 6 to 9 uppercase letters, a price that is not a positive decimal, a symbol
named twice in one batch keeping its first entry. A batch stamped more than
`WS_QUOTE_MAX_SKEW` (default 5s) ahead of this process is neither broadcast nor kept — that
is a producer's clock being wrong, not a price.

Nothing here is a source of truth. The snapshot is a broadcast buffer that is allowed to be
wrong for as long as the next batch takes to arrive; the record of what a price was stays
in trading (`docs/adr/0002`).

### What a `status` frame says

```json
{"type": "status", "reason": "stream_paused", "stream": "quotes"}
```

| `reason`          | When                                                                      | Then                                    |
| ----------------- | ------------------------------------------------------------------------- | --------------------------------------- |
| `token_expired`   | the access token that opened this stream reached its `exp`                 | closed at `1000`                         |
| `stream_paused`   | this instance stopped reading the topic — the broker, not the market       | the socket stays open                    |
| `stream_resumed`  | it is reading again                                                        | frames resume, older ones were lost      |

A broker outage does not close your socket. Re-authenticating and re-choosing accounts for
an outage that lasts one retry would punish a caller for something it cannot act on, so the
stream says `stream_paused`, keeps its slot, and says `stream_resumed` when the consumer is
back. Events published while it was paused are not replayed — a gap, stated rather than
hidden. A `status` frame is the only frame of this shape, and a caller that ignores
unknown `type` values keeps working when a fourth one is added.

### From trading's wire to this API

The topics are `fxts_trading`'s dialect — uppercase enums, nanoseconds, money as strings,
`schema_version`, `command_id`, `source`. This API is not that dialect, and the translation
happens here rather than asking every caller to do it (`docs/adr/0006`, `docs/adr/0008`):

| On `fx.trades`          | In a `trade_event` frame                                     |
| ----------------------- | ------------------------------------------------------------- |
| `status: "OK"`          | `status: "ok"` — and never "filled" or "closed"               |
| `command_type: "PLACE_ORDER"` | `command_type: "place_order"`                          |
| `error_code: "INSUFFICIENT_QUOTA"` | `error_code: "insufficient_quota"`           |
| `data.side: "BUY"`      | `data.side: "buy"`                                            |
| `timestamp: 1795342502123456789` | `timestamp: "2026-11-27T09:15:02.123456789Z"`    |
| `error` on a `FAILED`   | `error: "the order could not be processed"`; the real text is logged |
| `command_id`            | absent — used only to quiet an exact duplicate                |
| `source`, `schema_version` | absent — another service's provenance and version claim    |
| `data` field names      | unchanged: `order_id`, `close_id`, `order_quote`, `margin`, … |

`fx.quotes` prices cross as strings taken from the message's own text, never parsed as a
float, so `1.0840` arrives as `"1.0840"` and not `1.084`. `schema_version` is read rather
than checked: a gateway that refused a newer version would stop streaming the moment
trading added one.

## Errors

Every failure, including the `404` and `405` produced by the router itself, uses
one envelope:

```json
{"error": {"code": "route_not_found", "message": "no route matches this request"}}
```

| Status | Code                         | Means                                                            |
| ------ | ---------------------------- | ---------------------------------------------------------------- |
| `400`  | `invalid_content_type`       | `Content-Type` is not `application/json`                         |
| `400`  | `malformed_json`             | Body is not a JSON object, is over 1 MiB, or has the wrong shape |
| `400`  | `empty_body`                 | Body, or the set of fields in it, is empty                       |
| `400`  | `field_not_allowed`          | A field this endpoint does not accept                            |
| `400`  | `websocket_upgrade_required` | The route is a websocket and this request is not an upgrade      |
| `401`  | `missing_authorization`      | No `Authorization: Bearer <token>` header                        |
| `401`  | `token_invalid`              | Bad signature, unknown algorithm, or the wrong token type        |
| `401`  | `token_expired`              | The token's `exp` has passed                                     |
| `401`  | `invalid_credentials`        | Wrong username or wrong password                                 |
| `401`  | `refresh_token_invalid`      | A refresh token that is not the user's current one               |
| `401`  | `user_not_found`             | A valid token pointing at an account that no longer exists       |
| `403`  | `user_suspended`             | The account exists but writes are blocked                        |
| `403`  | `scope_missing`              | The token does not carry the scope the endpoint needs            |
| `404`  | `route_not_found`            | No route matches this path                                       |
| `404`  | `account_not_found`          | No account of yours matches that id                              |
| `404`  | `order_not_found`            | No order of yours matches that id                                |
| `405`  | `method_not_allowed`         | The path exists but not for this method; `Allow` lists them      |
| `409`  | `duplicate_username`         | Username already taken                                           |
| `409`  | `duplicate_email`            | Email already taken, comparing lowercased                        |
| `409`  | `alias_taken`                | Another of your accounts already answers to that alias           |
| `409`  | `accounts_exist`             | `DELETE /users/me` while accounts are still bound                |
| `409`  | `account_bound`              | That id is already bound — `cmd/accountctl` only                 |
| `422`  | `validation_failed`          | A field failed its rule; the message names it, nothing was read  |
| `429`  | `too_many_requests`          | Over `ORDER_RATE_PER_USER_PER_SEC` a second; nothing published   |
| `429`  | `too_many_streams`           | Over `WS_TRADES_MAX_PER_USER` trade streams for this user here   |
| `500`  | `internal_error`             | Something the client cannot act on; the detail goes to logs      |
| `503`  | `trading_unavailable`        | `fxts_trading`'s database could not be read                      |
| `503`  | `order_publish_failed`       | The order command could not be published                         |
| `503`  | `stream_limit`               | Over `WS_MAX_CONNECTIONS` open streams on this instance          |
| `503`  | `gateway_shutting_down`      | This instance is leaving; another one can take the stream        |

`404` is deliberately the same answer for "not yours" and "does not exist" on the
account and order endpoints, which is what keeps `account_id` and `order_id`
unenumerable (`docs/adr/0002`).

One code in that table cannot be reached over HTTP: `account_bound`, an account id
already bound to someone else, is only ever reported by `cmd/accountctl`.

A `500` never repeats the underlying failure in the response. Database errors,
constraint names, and driver messages are logged, not sent.

## Curl recipes

```bash
API=http://127.0.0.1:8080

curl -s -X POST $API/users \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"correct horse battery","email":"alice@example.com"}'

PAIR=$(curl -s -X POST $API/auth/login -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"correct horse battery"}')
ACC=$(jq -r .access_token <<<"$PAIR")
RF=$(jq -r .refresh_token <<<"$PAIR")

curl -s -H "Authorization: Bearer $ACC" $API/users/me
curl -s -X PATCH $API/users/me -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' -d '{"email":"new@example.com"}'
curl -s -X POST $API/auth/refresh -H 'Content-Type: application/json' \
  -d "{\"refresh_token\":\"$RF\"}"
curl -s -X POST $API/auth/logout -H 'Content-Type: application/json' \
  -d "{\"refresh_token\":\"$RF\"}"
curl -s -X DELETE -H "Authorization: Bearer $ACC" $API/users/me
```

Trading needs an account before any order can be placed, and there is no endpoint for
it (`docs/adr/0001`): `cmd/accountctl` runs as the operator, with the same environment
as the server.

```bash
set -a; . ./.env; set +a
go run ./cmd/accountctl -username alice -alias "Main account"

ACCT=$(curl -s -H "Authorization: Bearer $ACC" $API/accounts | jq -r '.items[0].account_id')

curl -s -H "Authorization: Bearer $ACC" $API/accounts
curl -s -X PUT $API/accounts -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' \
  -d "{\"account_id\":\"$ACCT\",\"alias\":\"Swing trading\"}"

BODY=$(printf '{"action":"place","account_id":"%s","symbol":"EURUSD","side":"buy","amount":1000}' "$ACCT")
ORDER=$(curl -s -X POST $API/orders -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' -d "$BODY")
OID=$(jq -r .order_id <<<"$ORDER")

curl -s -H "Authorization: Bearer $ACC" "$API/orders?status=open&limit=20"
curl -s -X POST $API/orders -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' \
  -d "{\"action\":\"close\",\"account_id\":\"$ACCT\",\"order_id\":\"$OID\"}"
```

`cmd/accountctl` takes `-username` or `-user` (an id), `-alias`, and an optional
`-balance`, and reads the same environment as the server. The close is answered by
`GET /orders`, where that order turns up with a `close` once trading has applied it —
not by `POST /orders`, which only ever says `pending`.

The two streams need a client that speaks websocket frames — curl has no websocket
support in most builds, and even with it the upgrade is not something `-H 'Upgrade: …'`
becomes. What curl *can* show is every refusal, which arrives as an ordinary envelope:

```bash
curl -s -i $API/ws/trades | head -1                              # HTTP/1.1 401
curl -s -i -H "Authorization: Bearer $ACC" $API/ws/trades | head -1
# HTTP/1.1 400 — a plain GET is not an upgrade, so it is `websocket_upgrade_required`
```

`websocat`, or any client that sets request headers, is how you see the frames
themselves — the token is a header, so a browser's `WebSocket` cannot do this:

```bash
websocat -H "Authorization: Bearer $ACC" $API/ws/quotes

# and the answer to your own close, arriving instead of being polled
( sleep 1
  curl -s -X POST $API/orders -H "Authorization: Bearer $ACC" \
    -H 'Content-Type: application/json' \
    -d "{\"action\":\"close\",\"account_id\":\"$ACCT\",\"order_id\":\"$OID\"}" >/dev/null
) &
websocat -H "Authorization: Bearer $ACC" $API/ws/trades
```

A trade stream also ends by itself about fifteen minutes after it opened, when the token
that opened it expires: the last frame is `{"type":"status","reason":"token_expired"}` and
the close is `1000`. Refresh, then reconnect.

Every value above is the local shape, and one of them is a one-time setup rather
than a variable: the read-only role behind `TRADING_DATABASE_URL`, the topics these
commands are published to, and what changes when both databases live elsewhere, are
`docs/DEPLOY.md`.
