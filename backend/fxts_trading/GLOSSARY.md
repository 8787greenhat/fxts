# Glossary

The vocabulary this service uses. Code, tests, docs and issue titles use these
words for these meanings — not synonyms. Where a term is defined by the wire
contract rather than by us, it says so.

## Trading

**Command** — one Command Envelope on a command topic, with exactly one
`command_type`. A command is an instruction to change state, not a question. Every
command is answered by exactly one event on `fx.trades`.

**Event** — the status message `fx.trades` carries about one command: `OK`,
`REJECTED` or `FAILED`, with `command_id` echoed back. An event describes what
happened to a command; it is not the durable record of the trade, the Postgres row
is.

**Account** — a trading account owned by one `user_id`, identified by a
caller-supplied `account_id`. Holds `balance` and `quota`, and may hold open
orders. Soft-deleted, never hard-deleted. Its `status` is the whole state here:
`ACTIVE` accepts commands, `DELETED` accepts none and keeps every row it ever wrote.
Who the owner *is*, and whether that user exists, is the gateway's decision
(`docs/adr/0009`).

**Read View** — one of `gateway_accounts`, `gateway_orders`, `gateway_closes`: the
only thing outside this service is allowed to read (`docs/adr/0012`). Money state
keyed by `account_id`, with no identity column and no translation — timestamps stay
Unix nanoseconds and statuses stay uppercase, because a view is a projection, not a
decision.

**Provisioning** — creating and funding an account, which this service never starts
on its own: it arrives as `CREATE_ACCOUNT`/`UPDATE_BALANCE` from `ACCOUNTCTL`, the
gateway's maintainer script.

**Balance** — the operator's number plus realized PnL. Opening a position does not
move it: margin is collateral, not a fee. May go negative when an operator
withdraws more than the account holds.

**Quota** — free margin: `balance` minus the margin still locked by open orders.
`PLACE_ORDER` is checked against quota and only ever moves quota. Stored rather
than summed per order, because the check is on the hot path.

**Margin** — collateral an open order locks: `price × amount / 10`, where the price
is the ask for a BUY and the bid for a SELL. Recorded on the order row so a close
releases exactly what was taken rather than recomputing it from a price that has
moved.

**Amount** — the size of an order in integer units, greater than zero and at most
`model.MaxAmount` (1e9). Not money, so never a decimal.

**Order** — an open position, created by `PLACE_ORDER`. `status` is `OPEN` or
`CLOSED`, and that status is the close-once guard: a `CLOSED` order can never be
closed again.

**Close** — the record of one position being closed, one row per order. Carries the
realized PnL (`balance_change`) — the PnL and nothing else, because the margin went
back to quota, not to balance.

**Realized PnL** — the move between the price the order opened at and the price it
closed at, times the amount, inverted for a short. This is the only thing a close
adds to balance.

**Source** — who published a command: `GATEWAY_USER`, `GATEWAY_ADMIN`, `ACCOUNTCTL`,
`RISK_ENGINE`, or the retired `USER` (`docs/adr/0011`). It is attribution, not a
capability: the only thing a value grants is that `FORCE_CLOSE` is honored from
`RISK_ENGINE` and from nothing else. The gateway stamps it from the role in its own
`users` row, and a client never sends it.

**Quote** — the freshest bid/ask the process holds for one symbol, stamped by the
producer. A quote older than `QUOTE_MAX_AGE` is not a stale price to trade on, it is
no price at all: `QUOTE_STALE`.

## Reliability

**Idempotency key** — the primary key of the row a command writes: `account_id`,
`order_id` or `close_id`. All three are caller-supplied UUIDv7s, so a redelivered
command collides with the row it already wrote instead of writing a second one. The
service never mints an id: the gateway mints `account_id` in its provisioning script
and `order_id`/`close_id` in `POST /orders`.

**Command id** — the envelope's correlation id, and the key of the event a command
produces. It identifies a *publish attempt*, not a request: the gateway mints a fresh
one per attempt, so a retry after a lost ack is a replay by natural key with a new
`command_id`.

**Replay** — a command arriving again after it already succeeded. A replay answers
`OK` with the stored row, never a conflict and never a recomputation at a moved
price.

**Redelivery** — a broker delivering messages whose offset commit never landed.
Routine, not an error: the natural keys absorb it.

**Dead letter** — a message we cannot interpret at all: unparseable JSON, or a
`command_type` we do not know. Parked on `<topic>.dlq` and acknowledged, because a
partition must never stall on garbage. A business rejection is not a dead letter —
it gets an event.

**Rollback** — a batch transaction that committed nothing because something it could
not diagnose went wrong: the guarded write affected no rows after the locked read
promised it would, a unique index the read did not see, a transaction timeout, or an
account-command guard. A refused order is *not* a rollback — the batch answers it
itself, inside a transaction that commits.

**Drain** — replaying a rolled-back batch one item at a time, in arrival order, so
per-account event ordering survives the rollback and each item gets its own
diagnosis. A safety net for accidents, not the road a business refusal travels.

**Guard** — the condition a command must satisfy to apply, evaluated in SQL after
the row lock is held: account exists and is `ACTIVE`, quota covers the margin, order
is `OPEN`, account has no open orders when being deleted. On the batch path the read
under the lock *is* the guard, and the conditional write (`WHERE quota >= $1`,
`WHERE status = 'OPEN'`) is the assertion that the read was still true at the moment
of writing. A guard failure is a business answer, never a retry.

**Infra failure** — a database error that replaying can plausibly fix: serialization
(`40001`), deadlock (`40P01`), connection loss. Retried with jittered backoff; after
`RETRY_ATTEMPTS` the command is answered `FAILED`. Kept distinct from a guard
failure precisely because retrying a guard failure is pointless.

**Flush** — one batch's work in one partition worker: places, then closes, then
account commands, each in its own transaction. Ordering matters: a close whose order
was created in the same flush must be able to see it.

**Partition worker** — one engine consuming one partition of one command topic. The
unit of concurrency; every worker has its own queue, its own transactions and its
own view of what it answered.

**Broadcast** — how `fx.quotes` is consumed: every instance receives every quote
message, because a close must be priced from a price this process saw. Command
topics are the opposite — partitioned across instances.

## Deliberately not in this vocabulary

**Fee**, **commission**, **slippage** — the service has no such concept: opening a
position locks margin and moves nothing else.

**Margin call** — there is none. Balance and quota may go negative and nothing is
clamped; the risk engine decides, and says so with a `FORCE_CLOSE`.

**Ledger** — there is no ledger table. Idempotency comes from the natural keys of
the rows a command writes.

**Pre-check** — there is none, and there must not be one. The process holds no
account state, so no in-memory number can refuse an order the database would have
accepted, or accept one it would refuse (`docs/adr/0010`).

**User validation** — `user_id` is carried, stored and never checked against
anything: trading has no `users` table and does not know what a valid user is. See
`docs/adr/0009-trading-owns-its-database-and-never-validates-a-user.md`. The
user↔account *binding* lives in the gateway's `account_bindings` table, and the copy
here is the gateway's assertion about ownership, not a fact trading consults.
