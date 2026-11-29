# 18. A row carries when it was read, and when it committed

Status: accepted. Adds two nullable columns to `orders` and `closes`, and one
statement after every committed transaction that wrote rows.

## Context

A command's row recorded two times and could answer none of the questions anyone asks.
`created_at` is the envelope's timestamp — the producer's clock, which says when
`cmd/loadgen` or the gateway decided to send. `updated_at` is this process's clock at
the moment the write ran. Neither says how long the command sat on the broker before
this process read it, and neither says when its write became durable. Those are the
two numbers an operator asks for when a round trip looks slow: whether the service was
behind, or the database was.

`fxts_trading_command_latency_seconds` has always covered publish to `fx.trades`, so
the aggregate was there; what was missing was the per-row history — which commands for
this account sat, and which became durable slowly.

The awkward half is `commit_at`. No transaction can stamp the commit it is about to
make: Postgres exposes no per-row commit instant, and the value is only knowable once
`tx.Commit()` has returned — which is after every statement that could have carried it.
`recv_at` has no such problem, because the engine knows it before the transaction
starts.

## Decision

`recv_at` and `commit_at` are nullable `bigint` nanosecond columns on `orders` and
`closes` — the two tables a command creates a row in.

- **`recv_at` is written inside the transaction.** `exec.Handle` stamps it on the
  `model.Item` at the instant the broker handed over the message, and it travels to
  `repo` with the item, into the same `CopyFrom` and the same `INSERT` as the money.
- **`commit_at` is written after the commit.** Each transaction reports which rows it
  created; once `Commit` returns, one batched `UPDATE … WHERE id = ANY($1)` stamps
  them (`internal/repo/timing.go`). One extra round trip for a transaction that wrote
  rows, amortized over up to `BATCH_MAX_MSGS` commands, and none at all for a
  transaction that wrote none — a refused batch, a replay, or an account command.
- **A stamp belongs to the row its command created.** A close flips its order to
  `CLOSED` and does not restamp it; the pair reads with `created_at`, never with
  `updated_at`.
- **A command that wrote nothing writes no timing.** A replayed place or close echoes
  the stored row, so the original pair stands. Redelivery is routine (ADR-0001), and
  restamping would report a receive time for a command that created nothing.
- **The stamp write is a measurement, never a command's failure.** It runs on its own
  short deadline so a cancelled flush still records a commit that happened; a failure
  is logged and counted as `fxts_trading_commit_stamps_failed_total` and the outcome
  and the offset are untouched, as with a dropped status event (ADR-0008).
- **`NULL` means no measurement, and nothing is invented for it.** A zero receive time
  writes `NULL` rather than a clock reading nobody took, and rows written before these
  columns existed stay empty through `ALTER TABLE … ADD COLUMN IF NOT EXISTS`
  (ADR-0007) rather than being backfilled with the time of the migration.

## Consequences

- **`commit_at IS NULL` is not "not durable".** It means the stamp never arrived: a
  crash between the commit and the stamp, or a stamp the database refused. Durability
  is still what the offset commit and the row's presence say.
- **`accounts` gets no pair, deliberately.** An account row is state several commands
  move, so one pair would describe whichever command happened last — which is what
  `updated_at` says already. `UPDATE_BALANCE` and `DELETE_ACCOUNT` are timed by the
  metrics instead.
- **The views do not expose either column.** `gateway_*` are a published contract
  (ADR-0012, ADR-0013); a number that is sometimes NULL for reasons a reader cannot
  interpret does not belong in it. Adding table columns is safe precisely because the
  views list their columns.
- **A rejected command writes no row, so it has no timing.** Refusals stay a metric
  (`fxts_trading_rejections_total`) and an event; nothing here makes them queryable in
  SQL, and nothing should.
- **One more write per transaction that wrote rows.** It is one statement for the whole
  batch, it does not run when a transaction wrote nothing, and it cannot make a batch
  slower to answer: the outcome is published and the offset acknowledged after it, and
  the write is capped at its own short window.
- Rejected alternatives worth remembering: a `command_timing` table, which would cover
  account commands too but would have to be kept in step with rows that already
  describe themselves, and would exist only as a measurement — against the "no ledger
  or dedupe table" position in `docs/fxts_trading/DATABASE.md`; and metrics-only, which
  loses the per-row history that was the reason for the change.
