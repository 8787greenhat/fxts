# 13. The risk engine reads the same two views, as its own read-only role

Status: accepted.

## Context

`fxts_risk` holds the account book in memory, prices open positions, and publishes
`FORCE_CLOSE` for accounts at or below the stop-out level. It has to start from
something: the event stream tells it what changed, not what is. Without a starting
point, an account that opened a position before this process began is a balance it has
never seen, and an unknown balance is one it cannot decide — so the book would be
undecided for however long it took a quote batch to stumble across that account.

The same three options as ADR-0012 apply, and the same two are unusable for the same
reasons: a read API in trading would make this a second HTTP client of a service whose
HTTP surface is `/healthz` and `/metrics`, and a query topic is request/response over a
transport chosen for at-least-once streams. The third option — reading trading's
database — is what the risk engine's own design assumes, and it is a *read*: every
effect the engine has is a command on `fx.orders`, and trading re-decides the close
inside its transaction against the row it locks.

What needs deciding is not whether to read but **as whom, and how much**.

## Decision

Trading grants a second role, `fxts_risk`, on the two views it already publishes, and
adds nothing:

- **A separate role, not `fxts_gateway`'s.** The two read contracts are different — the
  gateway needs `gateway_closes` for order history and the risk engine does not — and one
  role holding the union of both is a grant that is wider than either service is
  entitled to. It is also the grant that makes an audit answerable: "what can the risk
  engine read?" is a query about one role, not an inference about two services.
- **Two views, not three.** `gateway_accounts` and `gateway_orders`. Not
  `gateway_closes`: a close's post-state arrives as an event on `fx.trades`, which the
  engine applies to its view. Reading closes as well would be a second path to the same
  fact, and two paths are how two readers end up disagreeing about a balance while a
  liquidation is in flight.
- **No new view and no new column.** The engine reads
  `account_id, balance, quota, status` and
  `order_id, account_id, symbol, side, amount, order_quote, margin` — all columns
  `gateway_accounts` and `gateway_orders` already expose. A view written for one
  consumer's convenience is a second contract to keep in step, and the existing two are
  already published to the gateway.
- **`CONNECTION LIMIT 8`**, matching the engine's own `DB_MAX_CONNS` default. This role
  runs two queries on one timer; it is never the thing competing for connections, and
  Postgres refusing one is how a wrong pool size surfaces.
- `scripts/readonly-role.sql` creates both roles and prints what each can reach, so the
  setup is checked by eye in the same command that performs it.

## Consequences

- The two view definitions now have **two consumers**. Renaming or dropping a column
  breaks `fxts_risk` as well as `fxts_gateway`, which makes the existing contract harder
  to change rather than easier — the honest cost of letting a second reader in, and the
  reason no third view is invented here.
- Adding a column stays safe, and the risk engine reads a fixed column list rather than
  `SELECT *`, so it cannot acquire a dependency by accident.
- `fxts_risk` includes `DELETED` accounts, which `gateway_accounts` already returns. A
  deleted account holding an open position is exactly the state a risk engine exists for;
  filtering on status here would decide nothing about the accounts most likely to need a
  close.
- The engine's snapshot is the whole of both views — every account row, and the orders
  whose status is `OPEN` — so `orders_account_status` is what keeps that read cheap. If
  the book outgrows a two-statement read, that is a trading-side decision about
  pagination, not something this service works around by reading partial state.
- `docs/fxts_trading/DATABASE.md`'s "must not become the gateway's" now covers two readers: neither
  can write, neither reaches a base table, and no migration of theirs runs here. The
  sentence is a rule about writes and schema ownership, and both readers respect it.
- Trading gains no dependency on the risk engine, in either direction. The role exists
  only to be read from; `FORCE_CLOSE` is still authorized by `source` on the message
  (ADR-0011), not by a database privilege.
- A fresh database has no role until this file is run, and the risk engine fails at
  startup naming the missing grant rather than starting with an empty view it would
  report as healthy (its own ADR-0005).
