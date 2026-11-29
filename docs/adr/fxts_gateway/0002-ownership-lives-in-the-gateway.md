# 2. Ownership lives in the gateway; trading's rows carry no identity

Status: accepted.

## Context

`fxts_trading`'s `orders` and `accounts` rows have a `user_id` column, but trading
never validates it: `docs/adr/fxts_gateway/0009` in that repository decides that a `user_id` there
is an opaque label, and its views deliberately drop it (`docs/adr/fxts_gateway/0012`). Meanwhile
`GET /accounts` and `POST /orders` have to answer "is this yours", and a caller can
name any account id or any order id.

That leaves a question with two tempting wrong answers. Reading `user_id` out of
trading's tables would mean pointing the gateway at columns the other repository
explicitly kept off the view — and it would make ownership a fact two databases hold,
which is a synchronization problem. Conversely, letting trading decide would mean an
HTTP answer depends on a command that has not been applied yet.

There is also a smaller decision inside this one: `gateway_orders` exposes
`account_id` but not `user_id`, so a position can only be traced to a user through the
gateway.

## Decision

`account_bindings` is the only ownership record, and it lives in the gateway's
database:

```sql
CREATE TABLE IF NOT EXISTS account_bindings (
    account_id uuid PRIMARY KEY,
    user_id    uuid NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    alias      text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS account_bindings_alias_lower_unique
    ON account_bindings (user_id, lower(alias));
```

One database, one statement about ownership:

- **Gateway:** an account belongs to the user this table says. `repo.Bindings` is the
  only reader — `Get` (does this user own this id), `ListByUser`, `Owner` (which user
  owns this id, plus its role and status, joined once from `users`), `Bind`, `Rename`.
- **Trading:** an account exists, and holds money. It never decides who owns what; its
  `user_id` columns are attribution on a command, nothing more.

Every order operation resolves ownership through that one table, before anything else
happens:

```
account_id ──▶ account_bindings ──▶ user_id ──▶ the caller
order_id   ──▶ gateway_orders.account_id ──▶ account_bindings ──▶ the caller
```

Both hops are ownership questions and both answer `404`. The second one is what makes
`order_id` unprobeable: a close naming an order that exists on someone else's account
is indistinguishable from an order that does not exist, and a trading-database outage
answers `503 trading_unavailable` instead, so "not reachable" is never "not found".

The gateway never reads trading's `user_id`, and never writes to trading at all: the
`fxts_gateway` role (created by `fxts_trading/scripts/readonly-role.sql`) has SELECT on
the three views and nothing else, verified in `internal/repo/views_test.go`.

## Consequences

- One query decides ownership, and it is the gateway's own table: no read of trading is
  ever in the path of an authorization decision, so a trading outage cannot widen or
  narrow who may place an order.
- An account id is only meaningful together with a binding, which is why a bound
  account trading has not created yet reads as `provisioned: false` with null money
  rather than as missing — the gateway owns the binding, trading owns the money.
- `user_id` in trading's tables stays a label. Renaming a user, suspending one, or
  deleting one cannot be discovered by trading, and nothing there tries to.
- Ownership cannot be transferred: `account_bindings` has no update path for
  `user_id`, and the `ON DELETE RESTRICT` means deleting a user with accounts is
  refused (`409 accounts_exist`) rather than silently orphaning positions.
- The join on `order_id` is the only place two of these tables are read together in
  one statement, and it happens entirely inside trading (`gateway_orders LEFT JOIN
  gateway_closes`), so no query ever spans both databases. Listing accounts is two
  SELECTs against trading's views, and nothing joins a gateway row to a trading row.
