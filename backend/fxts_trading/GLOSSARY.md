# Glossary

The vocabulary this service adds. Code, tests, docs and issue titles use these
words for these meanings — not synonyms.

The words the wire contract defines — Command, Command Envelope, Event, Command id,
Idempotency key, Source, Status, Code, Money, Amount, Scale, Side, Quote, Quote batch,
Topic, Dead letter, Schema version — are defined once in `fxts_common/GLOSSARY.md`, and
this file does not restate them. What follows is the trading-side meaning of a ledger,
the money arithmetic, and the batch.

## Trading

**Account** — a trading account owned by one `user_id`, identified by a
caller-supplied `account_id`. Holds `balance` and `quota`, and may hold open orders.
Soft-deleted, never hard-deleted. Its `status` is the whole state here: `ACTIVE`
accepts commands, `DELETED` accepts none and keeps every row it ever wrote. Who the
owner *is*, and whether that user exists, is the gateway's decision (`docs/adr/0009`).

**Read View** — one of `gateway_accounts`, `gateway_orders`, `gateway_closes`: the
only thing outside this service is allowed to read (`docs/adr/0012`). Money state
keyed by `account_id`, with no identity column and no translation — timestamps stay
Unix nanoseconds and statuses stay uppercase, because a view is a projection, not a
decision.

**Provisioning** — creating and funding an account, which this service never starts
on its own: it arrives as `CREATE_ACCOUNT`/`UPDATE_BALANCE` from `ACCOUNTCTL`, the
gateway's maintainer script.

**Balance** — the operator's number plus realized PnL. Opening a position does not
move it: margin is collateral, not a fee. May go negative when an operator withdraws
more than the account holds.

**Quota** — free margin: `balance` minus the margin still locked by open orders.
`PLACE_ORDER` is checked against quota and only ever moves quota. Stored rather than
summed per order, because the check is on the hot path.

**Margin** — collateral an open order locks: `price × amount / 10`, where the price is
the ask for a BUY and the bid for a SELL. Recorded on the order row so a close releases
exactly what was taken rather than recomputing it from a price that has moved.

**Order size** — the `amount` field of a `PLACE_ORDER` payload: integer units, greater
than zero, at most `wire.MaxAmount` (1e9). Not money, so never a decimal and never a
`wire.Amount` — the two share a name on the wire and nothing else, which is why the
word here is different.

**Order** — an open position, created by `PLACE_ORDER`. `status` is `OPEN` or `CLOSED`,
and that status is the close-once guard: a `CLOSED` order can never be closed again.

**Close** — the record of one position being closed, one row per order. Carries the
realized PnL (`balance_change`) — the PnL and nothing else, because the margin went
back to quota, not to balance.

**Realized PnL** — the move between the price the order opened at and the price it
closed at, times the amount, inverted for a short. This is the only thing a close adds
to balance.

## What this service decides about the wire's words

**Who mints an id** — the gateway mints `account_id` in its provisioning script and
`order_id`/`close_id` in `POST /orders`, and trading stores them. This service never
mints one, which is what makes a redelivered command collide with the row it already
wrote rather than write a second one.

**Where the answer comes from** — an event reports what the row says. A replay answers
`OK` from the stored numbers, not at today's price, and never a conflict
(`docs/adr/0001`).

**Who dead-letters** — this service, and only this service. It is the only process that
decides a message is unusable, so `wire.DLQTopic` names are only ever produced from
here; risk and gateway drop what they cannot parse and count it.

**Stale price** — a quote older than `QUOTE_MAX_AGE` is not a price to trade on, it is
no price: `QUOTE_STALE`. A symbol never seen is `NO_QUOTE`. Both are refusals, not
waits, because a close priced from a stale price is a decision about money that has
already moved (`docs/adr/0005`).

## Reliability

**Rollback** — a batch transaction that committed nothing because something it could
not diagnose went wrong: the guarded write affected no rows after the locked read
promised it would, a unique index the read did not see, a transaction timeout, or an
account-command guard. A refused order is *not* a rollback — the batch answers it
itself, inside a transaction that commits (`docs/adr/0010`).

**Drain** — replaying a rolled-back batch one item at a time, in arrival order, so
per-account event ordering survives the rollback and each item gets its own diagnosis.
A safety net for accidents, not the road a business refusal travels.

**Guard** — the condition a command must satisfy to apply, evaluated in SQL after the
row lock is held: account exists and is `ACTIVE`, quota covers the margin, order is
`OPEN`, account has no open orders when being deleted. On the batch path the read under
the lock *is* the guard, and the conditional write (`WHERE quota >= $1`,
`WHERE status = 'OPEN'`) is the assertion that the read was still true at the moment of
writing. A guard failure is a business answer, never a retry.

**Infra failure** — a database error that replaying can plausibly fix: serialization
(`40001`), deadlock (`40P01`), connection loss. Retried with jittered backoff; after
`RETRY_ATTEMPTS` the command is answered `FAILED`. Kept distinct from a guard failure
precisely because retrying a guard failure is pointless.

**Flush** — one batch's work in one partition worker: places, then closes, then account
commands, each in its own transaction. Ordering matters: a close whose order was created
in the same flush must be able to see it.

**Partition worker** — one engine consuming one partition of one command topic. The unit
of concurrency; every worker has its own queue, its own transactions and its own view of
what it answered.

## Deliberately not in this vocabulary

**Margin call** — there is none. Balance and quota may go negative and nothing is
clamped; the risk engine decides, and says so with a `FORCE_CLOSE`.

**Advisory view of an account** — trading holds none, and must not hold one: the guard
in the transaction is the only place quota is judged (`docs/adr/0010`). The shared word
for what the removed cache was (`fxts_common/GLOSSARY.md`, "Advisory view") describes a
number a process may consult and never decide with; here there is no such number.

**User validation** — `user_id` is carried, stored and never checked against anything:
trading has no `users` table and does not know what a valid user is. See
`docs/adr/0009-trading-owns-its-database-and-never-validates-a-user.md`. The
user↔account *binding* lives in the gateway's `account_bindings` table, and the copy
here is the gateway's assertion about ownership, not a fact trading consults.
