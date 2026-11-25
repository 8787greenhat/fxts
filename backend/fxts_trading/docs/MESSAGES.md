# Messages

The wire contract. `internal/model` is the machine-readable version of this
document; the two are kept in step, and this is the one `fxts_gateway` codes
against.

Everything here is JSON on a UTF-8 payload, no schema registry, no envelope
encoding. Message keys are the lowercase UUID string of the partition key.

## Topics

| Topic | Partitions | Key | Producers | Consumers | Group |
|---|---|---|---|---|---|
| `fx.orders` | 6 | `account_id` | gateway, risk engine | trading | shared |
| `fx.accounts` | 6 | `account_id` | gateway's `accountctl` | trading | shared |
| `fx.quotes` | 1 | `symbol` | market data | every trading instance | per instance |
| `fx.trades` | 6 | `account_id` | trading | risk engine, anyone — the gateway does not consume it yet | shared |
| `fx.orders.dlq` | 1 | as received | trading | operators | — |
| `fx.accounts.dlq` | 1 | as received | trading | operators | — |
| `fx.quotes.dlq` | 1 | as received | trading | operators | — |

Delivery is **at-least-once** on every topic, in both directions. A message can
arrive twice, and trading answers a redelivery with the same answer it gave the first
time (ADR-0001). A message is never acknowledged before the work behind it is durable.

`fx.orders` carries `PLACE_ORDER`, `CLOSE_ORDER` and `FORCE_CLOSE`. `fx.accounts`
carries `CREATE_ACCOUNT`, `UPDATE_BALANCE` and `DELETE_ACCOUNT`. Command type is what
selects the code path, not the topic: a `PLACE_ORDER` published on `fx.accounts` is
executed. Topic choice is about who publishes what and how the load splits.

Keying by `account_id` means one account's commands land on one partition and one
account's events land on one partition, so a per-account sequence keeps its order.
Nothing else about partitioning is a correctness guarantee — Postgres decides
concurrency, per ADR-0002.

`fx.quotes` is broadcast: every instance receives every message, because a close has
to be priced from a price the process that handles it has seen (ADR-0004).

Whoever operates the cluster creates these topics. An auto-created topic has one
partition, which is a throughput cap nobody notices and a reason a same-account race
cannot happen; the partition counts, the group names, and what to pre-create are in
`docs/DEPLOYING.md`.

## Command Envelope

Every command on a command topic:

```json
{
  "command_id": "0196b3f2-7c1f-7000-8a21-3e0f9c1d2a44",
  "command_type": "PLACE_ORDER",
  "source": "GATEWAY_USER",
  "timestamp": 1763942400000000000,
  "payload": { }
}
```

| Field | Type | Rules |
|---|---|---|
| `command_id` | UUIDv7 string | Unique per command. Echoed in the event, so it is the correlation key and the consumer's dedupe key. |
| `command_type` | string | One of the six below. Anything else is dead-lettered as `UNKNOWN_COMMAND`. |
| `source` | string | One of the five values below. Anything else is `VALIDATION`. |
| `timestamp` | Unix nanoseconds | Positive. Accepted as a JSON number or a quoted decimal string. |
| `payload` | object | Required, per-command shape below. |

### `source`

Who published it, and nothing more: a value grants no permission except the one rule
below (ADR-0011).

| Value | Who | Notes |
|---|---|---|
| `GATEWAY_USER` | `fxts_gateway`, acting for a user whose role is `user` | Stamped from the gateway's own `users` row; a client never sends `source`. |
| `GATEWAY_ADMIN` | `fxts_gateway`, acting for a user whose role is `admin` | Attribution only. An admin can reach no account it does not own and cannot send `FORCE_CLOSE`. |
| `ACCOUNTCTL` | `fxts_gateway/cmd/accountctl`, which provisions and funds accounts | The only source that creates accounts. |
| `RISK_ENGINE` | the risk engine | The only source `FORCE_CLOSE` is honored from. |
| `USER` | retired | Still accepted: rows written before the rename carry it, and `cmd/loadgen` publishes it. Nothing in production produces it. |

**Who mints what.** The gateway mints `account_id` (`accountctl`), `order_id` and
`close_id` (`POST /orders`), and a fresh `command_id` for every publish attempt. The
risk engine mints its own. So a retry after a lost publish arrives with the same
natural key and a new `command_id`, and trading answers it as a duplicate —
correlation on `command_id` therefore identifies an *attempt*, not a request.

`timestamp` is the moment the sender produced the command, and it is checked twice:

- More than `CMD_MAX_SKEW` (default 5s) **ahead** of our clock → `FUTURE_TIMESTAMP`.
- Older than `CMD_MAX_AGE` (default 30s) → `STALE_COMMAND`.

Replaying a minute-old order against today's price would trade at a market the sender
never saw, so a refusal is the correct outcome. Trading also stores this timestamp on
the row it writes, so a replayed command carries the time the sender stamped rather
than the time we happened to apply.

Money fields accept a JSON number or a quoted string, because producers in this
family do both. Prefer the string form: a JSON number is a double in most decoders,
and this service refuses to route money through a float (ADR-0006).

## Commands

### `PLACE_ORDER` — topic `fx.orders`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "order_id": "0196b3f2-3333-7000-8a21-3e0f9c1d2a44",
  "symbol": "EURUSD",
  "side": "BUY",
  "amount": 100
}
```

- `order_id` is the caller's id and the row's primary key. Trading never mints an id:
  this is the idempotency key, so re-sending the same command is safe and re-sending a
  *different* order with the same `order_id` is `ORDER_CONFLICT`. For orders from the
  gateway it is a UUIDv7 the gateway minted and returned in the `202` response.
- `symbol`: 6-9 uppercase letters (`EURUSD`, `GBPUSD`, `KRMUSD`).
- `side`: `BUY` or `SELL`.
- `amount`: integer units, greater than zero, at most 1 000 000 000. Sent as a JSON
  number; a quoted decimal string is also accepted.
- `user_id` is stored, never validated (ADR-0009). The gateway keeps the user↔account
  binding and stamps `user_id` from it (ADR-0009 in reverse: this service is the one
  that cannot check it).

Priced against the freshest live quote: a BUY opens at the **ask**, a SELL at the
**bid**. Margin is `price × amount / 10`, with leverage fixed at 10. That margin is
taken from **quota** and balance is untouched — margin is collateral, not a fee.

### `CLOSE_ORDER` / `FORCE_CLOSE` — topic `fx.orders`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "close_id": "0196b3f2-4444-7000-8a21-3e0f9c1d2a44",
  "order_id": "0196b3f2-3333-7000-8a21-3e0f9c1d2a44"
}
```

The payload carries no symbol, no side and no amount on purpose: the order row is the
only trustworthy source of those, and it is what the arithmetic is computed from.

- `close_id` is the caller's id and the close row's primary key.
- `order_id` must name an `OPEN` order owned by `account_id`.
- `FORCE_CLOSE` is honored **only** from `source: "RISK_ENGINE"`; from any other
  source it is `VALIDATION` — including `GATEWAY_ADMIN`, which is attribution and not
  a capability (ADR-0011). The two commands otherwise share one code path and one
  arithmetic — they differ only in who may send them.

A long closes at the ask, a short at the bid. The close releases the margin back to
quota, so an account whose only position was this order ends up with nothing locked.

### `CREATE_ACCOUNT` — topic `fx.accounts`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "balance": "1000"
}
```

- `balance`: non-negative decimal, USD. Seeds **both** balance and quota: a brand new
  account has nothing locked, so all of it is free margin.
- `account_id` is the idempotency key. A replay is `OK` with `"duplicate": true`. An
  `account_id` that already belongs to a different `user_id` is refused
  (`VALIDATION`), and that is the only user-related check in the service.

### `UPDATE_BALANCE` — topic `fx.accounts`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "delta": "-250.5"
}
```

A signed delta, applied to both balance and quota. A negative delta may take both
negative: an operator can withdraw more than the account holds, and trading neither
clamps nor margin-calls. The account must be `ACTIVE`.

### `DELETE_ACCOUNT` — topic `fx.accounts`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44"
}
```

Soft delete: `status` becomes `DELETED`, the row stays. Only **open** orders block a
deletion (`ACCOUNT_HAS_OPEN_ORDERS`) — closed positions are history, and refusing them
would mean an account that ever traded could never be removed. A close against a
`DELETED` account is still honored, because the margin was already taken and refusing
the credit would destroy value.

## Balance and quota

Two numbers, and mixing them up is the easiest way to get this wrong:

- **balance** = the operator's number plus realized PnL.
- **quota** = free margin = `balance − Σ(margin of OPEN orders)`.

So:

| Event | balance moves by | quota moves by |
|---|---|---|
| `CREATE_ACCOUNT` | +`balance` | +`balance` |
| `UPDATE_BALANCE` | +`delta` | +`delta` |
| `PLACE_ORDER` | nothing | −`margin` |
| `CLOSE_ORDER` / `FORCE_CLOSE` | +`balance_change` (the PnL) | +`balance_change + margin` |

The close row's `balance_change` is the realized PnL **and nothing else**. The margin
goes back to quota, not to balance: a place took it from quota and never touched
balance, so crediting it to balance as well would pay the same money twice.

The invariant that follows, and that holds in Postgres at all times:

```
quota = balance − Σ(margin of orders with status = 'OPEN')
```

## Quotes — topic `fx.quotes`

One message is one snapshot of the market, and every symbol in it shares the
message's timestamp:

```json
{
  "timestamp": 1763942400000000000,
  "quotes": [
    { "symbol": "EURUSD", "ask": 1.08512, "bid": 1.08500 },
    { "symbol": "GBPUSD", "ask": 1.26010, "bid": 1.26000 }
  ]
}
```

- `timestamp` is required and positive. It stamps every entry in the batch, and it is
  what freshness is measured against.
- Prices are positive decimals, quoted at up to 5 decimal places. The parser accepts
  any positive decimal and does not enforce the 5-place convention.
- Entries with a bad symbol or a non-positive price are **dropped**, not rejected: a
  zero price is a valid-looking quote with a fresh timestamp, and it would silently
  price orders at nothing. Dropping is logged as `fxts_quote_discarded_total`.
- The field is `quotes`, spelled that way and only that way. The original spec's
  `qoutes` is **not** accepted: an unknown field decodes to nothing, so a producer
  carrying the misspelling publishes an empty batch and its symbols stay unpriced
  (`NO_QUOTE`) with no error to say why. (`EGBPUSD` in the same spec was a typo for
  `GBPUSD`.)
- A batch stamped more than `CMD_MAX_SKEW` ahead of this clock is dropped whole, so a
  producer with a broken clock cannot pin a price that never expires.
- Last-wins by timestamp: a replayed or reordered batch cannot overwrite a newer
  price.

Trading refuses to trade on a stale price. A quote older than `QUOTE_MAX_AGE`
(default 1s) is `QUOTE_STALE`; a symbol never seen is `NO_QUOTE`. A just-started
instance reads `fx.quotes` from the earliest offset, so it is normally priced before
its first command.

## Events — topic `fx.trades`

One event per command, and only after the transaction behind it committed:

```json
{
  "schema_version": 1,
  "command_id": "0196b3f2-3333-7000-8a21-3e0f9c1d2a44",
  "command_type": "PLACE_ORDER",
  "source": "GATEWAY_USER",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "timestamp": 1763942400123456789,
  "status": "OK"
}
```

| Field | Type | Notes |
|---|---|---|
| `schema_version` | int | 1. Adding a field does not bump it; removing or changing meaning does. |
| `command_id` | UUID string | The command this answers. Dedupe on it. |
| `command_type` | string | Echoed from the envelope. |
| `source` | string | Echoed from the envelope. |
| `account_id` | UUID string | **Absent** when the payload could not be read at all. The zero UUID would read as an account a consumer could look up, so it is not emitted. |
| `timestamp` | Unix nanos | When this event was produced, not the command's timestamp. |
| `status` | `OK` \| `REJECTED` \| `FAILED` | |
| `error_code` | string | Only on `REJECTED` and `FAILED`. |
| `error` | string | Human-readable, only on `REJECTED` and `FAILED`. Do not parse it — read `error_code`. |
| `data` | object | Only on `OK`. Money as strings. |

Money in `data` is always a string with exactly 10 decimals, because a JSON number
would re-round the exact decimal that was just written to Postgres.

### `data` shapes

`PLACE_ORDER`:

```json
{ "order_id": "…", "symbol": "EURUSD", "side": "BUY", "amount": 100,
  "order_quote": "1.0851200000", "margin": "10.8512000000" }
```

No `balance_after` / `quota_after`: several orders in one batch can touch one account
and only the last row's post-state would be reportable without a second read.

`CLOSE_ORDER` and `FORCE_CLOSE`:

```json
{ "close_id": "…", "order_id": "…", "symbol": "EURUSD",
  "close_quote": "1.1000000000", "balance_change": "1.4880000000",
  "margin_returned": "10.8512000000",
  "balance_after": "1001.4880000000", "quota_after": "1001.4880000000" }
```

`balance_change` is the realized PnL; `margin_returned` is what was released back to
quota. On a replay of a close, `balance_after` and `quota_after` are absent — the
stored row says what was credited, which is the part worth reporting again.

`CREATE_ACCOUNT`, `UPDATE_BALANCE`, `DELETE_ACCOUNT`:

```json
{ "account_id": "…", "balance_after": "1000.0000000000",
  "quota_after": "1000.0000000000", "delta": "-250.5000000000",
  "duplicate": true }
```

`delta` appears only on `UPDATE_BALANCE`; `duplicate` only when it is true, meaning
this was a replay of a create that already succeeded.

### Statuses

| Status | Meaning | What a consumer should do |
|---|---|---|
| `OK` | Committed. A row exists. | Apply it. A replay gives the identical numbers. |
| `REJECTED` | Refused by a rule. Replaying cannot make it succeed. | Surface `error_code` to the end user. |
| `FAILED` | Infrastructure failure, after retries. | Retry the command with the **same** ids. |

### Error codes

| Code | Status | Meaning |
|---|---|---|
| `VALIDATION` | `REJECTED` | Malformed payload, bad enum, `FORCE_CLOSE` from a non-risk source, account owned by another user. |
| `UNKNOWN_COMMAND` | dead letter | A `command_type` we do not know. Not broadcast: the sender may be newer than we are. |
| `STALE_COMMAND` | `REJECTED` | Older than `CMD_MAX_AGE`. |
| `FUTURE_TIMESTAMP` | `REJECTED` | Timestamp further than `CMD_MAX_SKEW` ahead of our clock. |
| `NO_QUOTE` | `REJECTED` | No price for that symbol yet. |
| `QUOTE_STALE` | `REJECTED` | Price for that symbol older than `QUOTE_MAX_AGE`. |
| `INSUFFICIENT_QUOTA` | `REJECTED` | Free margin below the margin this order needs — where "needs" includes every other order this instance is applying for the same account in the same flush (`docs/adr/0010`). |
| `ACCOUNT_NOT_FOUND` | `REJECTED` | No such `account_id`. |
| `ACCOUNT_DELETED` | `REJECTED` | The account exists and is `DELETED`. |
| `ACCOUNT_HAS_OPEN_ORDERS` | `REJECTED` | A delete refused because positions are open. |
| `ORDER_NOT_OPEN` | `REJECTED` | No such order, already closed, or closed by a different `close_id`. |
| `ORDER_CONFLICT` | `REJECTED` | `order_id` already exists with different fields, or the order belongs to another account. |
| `INTERNAL` | `FAILED` | Database unavailable, or an infra failure that outlived `RETRY_ATTEMPTS`. |

### What a consumer must expect

- **Duplicates.** Same `command_id`, same numbers. Dedupe on `command_id`.
- **Missing events.** Publishing a status is attempted once. If it fails, the event is
  dropped and counted (`fxts_produce_failures_total`) — the Postgres row is the
  durable record, so the outcome can always be recovered by reading `orders` and
  `closes` by the ids the commands named. ADR-0008.
- **`FAILED` then `OK` for one command.** A flush that runs out of its shutdown budget
  answers what it can and does not acknowledge, so the work is redelivered: a command
  can be reported `FAILED`, and then reported `OK` when the retry finishes it. Treat
  the last event for a `command_id` as the truth, and reconcile against Postgres if
  that matters.
- **Order per account, not global.** Events are keyed by `account_id`, so one
  account's events arrive in order and two accounts' events interleave freely.

## Dead letters

A message trading cannot interpret at all goes to `<topic>.dlq` and is acknowledged,
because a partition must never stall on garbage:

- unparseable JSON in the envelope, and
- a `command_type` that is not one of the six.

A business rejection is **not** dead-lettered: it gets an event on `fx.trades`.

The dead letter carries the original payload unchanged, with headers:

| Header | Value |
|---|---|
| `error_code` | `VALIDATION` or `UNKNOWN_COMMAND` |
| `error` | why |
| `source_topic` | the topic it arrived on |

`fx.quotes` is dead-lettered when the message is not valid JSON or has no timestamp;
individual bad entries inside a valid batch are dropped instead.

The load generator deliberately cannot exercise this path — it only emits well-formed
commands — so garbage has to be published by hand while an instance is running:

```bash
printf '{"command_id":"not-a-uuid","command_type":"PLACE_ORDER","source":"USER","timestamp":1}\n' \
  | podman exec -i fxts-trading-redpanda rpk topic produce fx.orders -k dead1 --brokers 127.0.0.1:9092
podman exec fxts-trading-redpanda rpk topic consume fx.orders.dlq -n 1 --brokers 127.0.0.1:9092
podman exec fxts-trading-redpanda rpk group describe fxts-trading-orders -t --brokers 127.0.0.1:9092
```

The payload comes back unchanged, with the three headers, and the group's lag stays at
zero: a partition never stalls on garbage. An unknown `command_type` is the other kind
of dead letter and arrives as `UNKNOWN_COMMAND`.

## Versioning

`schema_version` is 1. Adding a field is backward compatible and does not bump it;
removing a field or changing what one means does. Producers should ignore fields they
do not know.
