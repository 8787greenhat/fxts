# 12. The gateway reads through views, as a read-only role

Status: accepted.

## Context

`GET /accounts` and `GET /orders` in `fxts_gateway` have to report balances, quota and
order history. All of that lives in trading's Postgres, and trading exposes no read
API: its HTTP surface is `/healthz` and `/metrics`, and the only outbound thing is the
`fx.trades` status stream, which reports changes rather than state. Three ways to give
the gateway a read existed:

- **A read API in trading.** Honest, but it makes trading an HTTP service with
  authentication, a second request path, and a second thing to deploy and measure, for
  queries that are plain SELECTs.
- **A query topic.** The gateway would publish a question and wait for an answer over
  MQ — request/response over a transport chosen for at-least-once streams, with a
  correlation store to build first.
- **The gateway reads trading's database.** Fastest, and it is the option this
  repository's own documentation rules out: `docs/fxts_trading/DATABASE.md` says this database "must
  not become the gateway's".

That sentence was written against trading's *tables*. What it protects is the ability
to change this schema without breaking somebody else, and a shared set of tables is
exactly how that ability is lost.

## Decision

Trading publishes three views and grants one role, and nothing else:

```
gateway_accounts   account_id, balance, quota, status, created_at, updated_at
gateway_orders     order_id, account_id, symbol, side, amount, order_quote, margin,
                   status, created_at, updated_at
gateway_closes     close_id, order_id, account_id, symbol, amount, close_quote,
                   balance_change, source, created_at
```

- They are created by `internal/repo/schema.sql` on every start, so they cannot drift
  from the tables, and they are `WITH (security_invoker = false)`: PostgreSQL 17
  defaults views to invoker semantics, and the gateway role has SELECT on the views
  and none on the tables.
- `scripts/readonly-role.sql` creates `fxts_gateway`: CONNECT, USAGE, SELECT on the
  three views. No write privilege of any kind, no access to `accounts`, `orders` or
  `closes`.
- No identity column. `user_id` is not in any view, because the gateway owns the
  user↔account binding and a second copy of that fact here would be a second source of
  truth. The gateway resolves ids from its own table and filters with
  `WHERE account_id = ANY(...)`.
- Timestamps stay bigint Unix nanoseconds and statuses stay uppercase, because the
  view is a column projection, not a translation. The gateway renders RFC3339 and
  lowercase at its own edge.

## Consequences

- `docs/fxts_trading/DATABASE.md`'s "must not become the gateway's" is now precise rather than
  absolute: the gateway can read three projections and cannot reach a table. It is
  still not the gateway's database — no gateway write can happen here, and no gateway
  migration runs here.
- The three view definitions are a published contract. Renaming or dropping a column is
  a breaking change to `fxts_gateway`, in the same way an HTTP response body is, and
  adding a column is safe. That is the real cost of this decision, and it is the reason
  the views are written as explicit column lists rather than `SELECT *`.
- A gateway read can now fail because trading's database is down. It answers
  `503 trading_unavailable` and does not guess.
- Reads are not transactional with trading's writes: a list can show a balance from
  before a close that is applied while the request is running. This is a display of
  recent state, not a ledger statement; trading's own decision-making still happens
  inside its transactions.
- The grant is one-time, out-of-band setup. A fresh database has no role until it is
  run, and the gateway's startup check fails loudly when a view is missing rather than
  serving an endpoint that cannot answer.
- Trading gains no dependency on the gateway: nothing here reads gateway state, and the
  role exists only to be read from.
