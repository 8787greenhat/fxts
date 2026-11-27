# 3. A batch is an optimization, not a semantic

Status: accepted, amended by [ADR-0010](0010-a-batch-validates-before-it-writes.md). The
principle stands; the mechanism in the second bullet below is what the amendment changed —
see "Amendment" at the end.

## Context

Thousands of requests per second against Postgres, one statement at a time, is
bounded by round trips. Batching turns ten or a hundred commands into one
transaction, which is the difference between meeting the SLO and not.

But batching has a cost that is easy to hide: a transaction either succeeds for
everything in it or for nothing, so a batch cannot answer per item. If one order in a
batch is short of quota, what does the other ninety-nine hear? The naive answers are
wrong in different ways — failing the whole batch punishes innocent commands, and
silently skipping the bad one leaves them unanswered forever.

## Decision

Batch, and treat a rolled-back batch as a temporary condition rather than an outcome:
resolve the batch in one transaction; if a guard refuses anything, roll back and
replay every item individually, in arrival order.

- A flush runs in three transactions, in this order: places, then closes, then
  account commands. Places first so a close whose order was created in the same
  flush can see it — `TestEnginePlacesBeforeItCloses` pins that.
- Guard failure and `pgx.ErrNoRows` are `model.ErrRollback`: no retry, straight to the
  drain, which names each item's own reason. *(This is the bullet ADR-0010 amended: a
  guard now refuses the item it read, inside the batch, and only what the batch cannot
  diagnose reaches the drain.)*
- Infra errors — `40001`, `40P01`, connection loss — are retried up to
  `RETRY_ATTEMPTS` with jittered backoff before anything is answered `FAILED`.
- The drain replays in arrival order, so a per-account sequence keeps its order in
  `fx.trades` after a rollback. That is why the drain exists even though a batch
  could be retried: ordering is a contract, not a preference.
- `BATCH_MAX_MSGS` and `BATCH_MAX_AGE` are the two flush triggers. `BATCH_MAX_AGE` is
  the deliberate latency cost of batching: a batch waits that long for more work
  before it commits.

## Consequences

- A rolled-back batch is slower than a successful one — one failed transaction plus
  N single transactions — so a rollback is an event to watch:
  `fxts_trading_batch_rollbacks_total` and `fxts_trading_drain_items_total`. A rollback rate that is
  not near zero means the pre-check is missing something, or the workload is not what
  the batching assumed. (ADR-0010 removed the pre-check, which is why that sentence
  no longer describes what a nonzero counter means; see the Amendment below.)
- Retrying a guard failure would be a lie, so the two error classes are kept apart in
  code (`exec.IsInfra`) and the distinction is tested with a fake that wraps
  `io.EOF`, because a plain error is deliberately *not* infra.
- The drain's per-item path is a complete implementation of every command, not a
  degraded one: it diagnoses `ACCOUNT_NOT_FOUND` versus `ACCOUNT_DELETED`, and
  `INSUFFICIENT_QUOTA` versus `ORDER_NOT_OPEN`. `TestEngineAnswersAMixedBatchWithRealDiagnosis`
  checks those answers against a real database — of the batch now, which produces them
  without a rollback, and of the drain, which produces the same ones for what it does
  have to roll back for.
- Item preparation happens before the transaction, so pricing and margin are decided
  once. Closes are the exception on purpose: their arithmetic comes from the order
  row inside the transaction, because that row is the only trustworthy source of the
  side, the amount and the price the order opened at.

## Amendment (ADR-0010)

The premise "a batch cannot answer per item" was about a batch that writes before it
reads. A batch that reads the rows it is about to write, under the locks it is about to
take them under, can answer per item and still commit what it can. So:

- Place and close batches now validate first, commit the accepted subset, and answer the
  refused items themselves. A refusal is a `REJECTED` event inside a transaction that
  committed; it is no longer a rolled-back batch.
- `model.ErrRollback` means what the drain cannot diagnose: the guarded write disagreeing
  with the locked read in the same transaction, a unique index the read did not see, a
  transaction timeout, or an account command — whose guard cannot say *why* it refused.
- The drain is unchanged in shape and in purpose, and narrower in reach. It is still the
  path that preserves arrival order per account, and still a complete implementation of
  every command; it now runs for accidents rather than for refusals.
- What a batch may decide is bounded by two rules, both stated in ADR-0010: an account is
  judged against the whole demand one flush makes of it, and one id writes one row however
  many copies arrive. Beyond those, what else is in the flush changes nothing — which is
  what "an optimization, not a semantic" was always claiming, now with tests that would
  fail if it were false.
- `fxts_trading_batch_rollbacks_total` and `fxts_trading_drain_items_total` therefore changed meaning.
  They were "the pre-check missed something"; they are now "the batch could not name this
  refusal". Near zero is still the expectation, but a run full of refusals is the run that
  proves it.
