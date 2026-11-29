# 10. A batch validates before it writes

Status: accepted. Supersedes ADR-0005, amends ADR-0003, extends the lock order of ADR-0002.

## Context

Three rules were written down before anyone had to make them agree. ADR-0003: a batch is
transport, so a rolled-back batch drains item by item and answers each one. ADR-0002:
Postgres decides, and every guard is evaluated in SQL after the row lock. ADR-0005: an
in-memory account cache pre-checks quota, in one direction only — it may refuse a command
the database would have accepted, never accept one it would refuse.

Together they produced a machine with two places that decide the same question, and the
only difference between them was that one of them could be wrong. The cache was consulted
before the transaction; the transaction decided afterwards. A refused order that the cache
did not happen to catch cost a rolled-back batch plus one transaction per item, which is
the drain doing the work the guard had already known how to do. And the stale entry was not
a harmless conservatism: `DropAll` fires on a Kafka partition revocation and on nothing
else, so a Pulsar rebalance widens the window without invalidating anything, and there is
no TTL to close it. An account whose margin another instance had just released keeps being
refused by a number this process no longer has any right to trust — and that refusal is an
answer, so the offset commits and the command never comes back.

The pre-check also bought less than it cost. An order that succeeds pays for the locked
account read anyway, because the margin has to be taken from that row. The read the cache
avoided is only the read of an order that will be refused — and a refusal is the one case
where the transaction is cheap, provided the transaction can say so per item.

## Decision

Delete the account cache. Quota is decided where the money is: inside the batch's own
transaction, by SQL, before anything is written.

`ApplyPlace` and `ApplyClose` run read-decide-write:

1. Lock the account rows, ids sorted.
2. Lock the order rows the batch would write, ids sorted. `ApplyClose` reads the close
   history after them, unlocked — replay diagnosis does not need to block anything.
3. Decide every item from those rows. An item that cannot be written gets its own
   `REJECTED` answer with the code that names the reason: `ACCOUNT_NOT_FOUND`,
   `ACCOUNT_DELETED`, `INSUFFICIENT_QUOTA`, `ORDER_NOT_OPEN`, `ORDER_CONFLICT`,
   `NO_QUOTE`, `QUOTE_STALE`.
4. Write the accepted subset — one guarded `UPDATE accounts`, then `COPY` of the rows —
   and commit. Outcomes come back in arrival order, whatever the batch held.

A refusal commits. It costs no rollback and no drain, and it is the same answer the
one-at-a-time path gives, because both paths read the same rows under the same locks.

`model.ErrRollback` now means something narrower than a guard refusing:

- The guarded deduction affected no rows after the locked read promised it would — the
  read and the write disagree inside one transaction, which is an assertion, not a business
  answer.
- A write hit a unique index the read did not see: another worker committed between our
  read and our lock.
- A transaction timeout or an infrastructure error.
- The account-command batch (`CREATE_ACCOUNT`, `UPDATE_BALANCE`, `DELETE_ACCOUNT`), which
  still validates all-or-nothing.

Those roll back and drain, and the drain names each item. The drain is a safety net for
things the batch cannot diagnose, not a path business refusals travel.

Two rules decide what a batch may answer, and they are the only place batch composition
matters:

- **One account is judged against the whole demand this flush makes of it.** Three orders
  that would each fit a quota of 15 are all refused, not two accepted: accepting the ones
  that happened to arrive first would make an order's answer an artifact of the flush.
- **One id writes one row.** Two copies of one command in one flush — a redelivery that
  arrived together with itself — write one row, take margin once, and both copies report
  what the copy that wrote it reported. Copies that disagree about the fields are an id
  collision, which is `ORDER_CONFLICT` for both.

The account batch keeps ADR-0003's all-or-nothing shape. A conditional statement cannot
say *why* it refused an account — missing, deleted, or holding positions — and provisioning
commands are not the hot path, so the drain's diagnosis is worth the rollback there. The
asymmetry is deliberate: the batch answers per item where the rows it reads can explain a
refusal, and rolls back where they cannot.

## Consequences

- Nothing in memory can authorize a write Postgres would refuse. That is the whole point,
  and it is why the multi-instance gaps the cache had are not fixed but removed: there is
  no revoke hook to add to Pulsar, no TTL to tune, no `ACCOUNTS_MAX` to bound, and no
  `fxts_accounts_cached` to watch.
- A hopeless order costs one statement inside a transaction that commits, instead of a
  rolled-back transaction plus one per item. `fxts_trading_batch_rollbacks_total` and
  `fxts_trading_drain_items_total` now mean "the batch could not diagnose this", not "an order was
  refused". A run with thousands of `INSUFFICIENT_QUOTA` answers and zero rollbacks is the
  new normal; a rollback at all is the thing worth reading.
- `fxts_trading_rejections_total` counts answers, not attempts. A close is priced at validation,
  again inside the transaction, and a third time on the drain; the freshness check used to
  increment the counter at every lookup that failed, so one refused command was reported as
  two or three. It is now incremented where the `fx.trades` event is built, which is the
  only place that knows a command was actually answered — the counter and the events on the
  topic are then the same number, which is what makes the quota run's rows reconcile
  (`docs/fxts_trading/MEASUREMENT.md`, "What the rejection counters count").
- Every order pays for the locked account read it already paid for. Deleting the cache
  removes a lookup from the accepted path and a wrong answer from the refused one; it does
  not add a round trip. The measurement that matters is the quota-exhausted run in
  `docs/fxts_trading/MEASUREMENT.md`, which is the only run where the guard fires at all.
- Answers no longer depend on what else was in the flush, except by the two rules above.
  `TestQuotaIsJudgedAgainstTheWholeDemandForOneAccount` and
  `TestAPlaceBatchWritesWhatItCanAndAnswersTheRest` pin them.
- `ErrRollback` is an assertion about the transaction, so a test that expects a business
  refusal must never assert it. Where a rollback appears in the integration tests now, it
  is an account command or a deliberate race.
- Replays still answer from the stored row and still omit the post-state they did not read
  (`data.duplicate`, no `balance_after`), and a replayed command is excluded from the
  deduction it would otherwise double-count. ADR-0001 is untouched.
- The engine holds no account state at all. `internal/exec` decides nothing about money: it
  prices from the quote cache, which is the one piece of state it owns, and hands the rest
  down. `TestPlaceIsNotDecidedByAnythingTheEngineRemembers` is the shape of that claim.
