# 2. Postgres is the serialization point

Status: accepted.

## Context

Partitioning `fx.orders`, `fx.accounts` and `fx.trades` by `account_id` gives a
service that scales horizontally, and it also gives an intuition that one account is
handled by one worker at a time. That intuition is false in three separate ways:

- Partition ownership moves. A rebalance hands a partition to another process while
  the previous owner is still finishing a transaction.
- Pulsar's Key_Shared with `AutoSplit` deliberately splits one partition's keys
  across consumers to get throughput.
- One batch touches several accounts, so two batches from two workers can want the
  same two rows in opposite orders.

So something still has to decide what happens when two commands touch one account at
once. The candidates were an in-process lock per account, a distributed lock, or the
database.

An in-process lock cannot help across processes, which is the case that matters. A
distributed lock adds a second system whose failure mode is exactly the one we are
trying to survive, and buys latency on the hot path.

## Decision

Postgres decides. Every command's guard is evaluated in SQL after the row lock is
held, and no correctness decision is ever taken in memory.

- Lock order is fixed: the account rows first, ids sorted; then the order rows the batch
  touches, ids sorted; then, on the close path only, an unlocked read of the close
  history — replay diagnosis does not need to block a row it will not write. Same order
  on the batch path and the drain path, because two paths acquiring the same rows in
  opposite orders is precisely how `40P01` appears at thousands of requests per second.
  ADR-0010 extended the order to the rows a batch reads before it writes; the account row
  still comes first, which is what makes a batch close and a one-at-a-time close
  non-deadlocking.
- Isolation is the default `READ COMMITTED`. We do not need serializable: the guard
  is re-checked after the lock, and `SELECT ... FOR UPDATE` blocks until the
  competing transaction resolves and then reads the committed value.
- Partitioning is for ordering and locality, not for correctness. It makes a
  per-account sequence arrive in order, which is what `fx.trades` needs; it is not
  what stops two workers double-crediting an account.
- Trading's Postgres is its own container, its own database and its own credentials.
  It has no `users` table and never validates a `user_id` it receives: the id is
  stored as an opaque owner label and nothing else. See ADR-0009.

## Consequences

- Correctness is testable where it actually lives, without a load generator:
  several engines against one account and one database, batch path racing drain
  path, assert the invariant afterwards. `TestSeveralEnginesOnOneAccount` and
  `internal/repo/repo_integration_test.go` do exactly that.
- The invariant that must always hold:
  `quota == balance - Σ(margin of OPEN orders)` for every account. Every test that
  touches money asserts it, because that equation is what "no money duplicated or
  lost" means here.
- A real serialization conflict is possible and is normal: it is `40001`, classified
  as infra and retried with jittered backoff, not reported as a failure.
- Lock order is a rule with teeth. Changing it in one path and not the other
  reintroduces deadlocks that only show up under load — which is the load generator's
  job to find, and the concurrent integration test's job to prevent.
- The database is on the critical path of every command, so pool exhaustion shows up
  as latency rather than as correctness risk. `DB_MAX_CONNS` bounds it and
  `fxts_trading_db_acquire_waits_total` says whether workers are queueing on the pool.
- Since ADR-0010 the sentence "no correctness decision is ever taken in memory" is
  literally true: there is no account state in the process at all. What the batch reads
  under the lock is the decision; the conditional write (`WHERE quota >= $1`,
  `WHERE status = 'OPEN'`) is the assertion that the read was still true at the moment of
  writing, and a failure there is a race or a bug, never a business answer.
