# 5. One user id, used as-is on both sides

Status: accepted.

## Context

Every command the gateway publishes carries a `user_id`, `fxts_trading` stores it on
`accounts`, `orders` and `closes`, and the gateway's `users.id` is the identity its
tokens carry. The question is whether those are the same identifier or two identifiers
with a mapping.

A mapping table (`gateway_user_id ↔ trading_user_id`) is what a cross-service identity
usually gets, and it would be needed if trading minted its own ids. It costs a join on
every publish, a second id to keep unique, and a place where a mismatch can appear —
for no benefit, because trading never looks a user up. `docs/adr/fxts_gateway/0009` there decides
that `user_id` there is an opaque label with no foreign key and no validation, so a
mapping buys no safety and only adds a failure mode.

Money and orders also need a shared clock and id vocabulary, or every request needs a
translation layer with rounding rules.

## Decision

`users.id` **is** `user_id` on the wire and in trading's rows. Nothing translates it:

```go
// model.Command carries the caller's own user id, unchanged from the token.
env.UserID = userID.String()
```

The rest of the vocabulary is shared the same way, by matching fxts_trading exactly
rather than inventing a gateway dialect:

| Thing                 | In fxts_trading                     | On the gateway's wire             | At the gateway's API edge   |
| --------------------- | ----------------------------------- | --------------------------------- | --------------------------- |
| ids                   | `uuid`                              | UUIDv7 string, caller-supplied    | the same string             |
| money                 | `numeric(38,10)`                    | decimal string, 10 fixed decimals | decimal string              |
| timestamps            | `bigint` nanos since the Unix epoch | `timestamp` in nanos              | RFC 3339 with millisecond   |
| account/order status  | `ACTIVE` / `OPEN`                   | unchanged                         | `active` / `open`           |

The gateway never re-rounds, never truncates a decimal, and never re-serializes money
as a number: `internal/repo/trading.go` reads a `numeric` column as text and the
decoder validates a client's decimal string against trading's own `DECIMAL_RE`.

`cmd/accountctl` mints the `account_id` and `command_id` it publishes as UUIDv7, which
matches trading's `ParseUUIDv7` requirement on both fields; the `order_id` a user
supplies in `POST /orders` is checked the same way before it is published.

## Consequences

- A user's id is one value with one meaning in both databases, so a log line from
  either service can be read against the other without a lookup. It also means a
  gateway-side deletion has no echo in trading, which is why deleting a user with
  accounts is refused (`409 accounts_exist`) rather than cascaded — `docs/fxts_gateway/TODO.md`
  parks the `DELETE_ACCOUNT` command that would make it possible.
- Trading can change its `user_id` semantics freely (it decides nothing with it), and
  the gateway remains the only place a user id is minted.
- The API keeps the shorter words a client would write — `buy`, `sell`, `place`,
  `close`, lowercase statuses — and translates them at the service seam, so trading's
  uppercase vocabulary never leaks into a request body. A client that copies the
  `status` it read from `GET /orders` into `?status=` gets a valid query.
- Money is a string end to end. A JSON number cannot hold 10 fixed decimals at the
  magnitudes trading uses, so the gateway's contract says "decimal string" everywhere,
  including `MaxOrderAmount`, which mirrors trading's limit of `1e9` rather than
  inventing a gateway limit.
- Because both sides use UUIDv7, every id the gateway mints — `account_id`,
  `order_id`, `close_id`, `command_id` — is the shape trading's `ParseUUIDv7`
  requires, so a command can never reach a topic with an id trading would refuse to
  apply. The one id a client supplies, the `order_id` of a close, is parsed as a plain
  UUID and then resolved through `gateway_orders`: its version is irrelevant, because
  it has to match a row trading already wrote.
