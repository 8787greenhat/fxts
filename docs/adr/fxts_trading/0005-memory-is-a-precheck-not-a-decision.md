# 5. Memory is a pre-check, never a decision

Status: superseded by [ADR-0010](0010-a-batch-validates-before-it-writes.md). The cache
this describes is gone: `internal/state` no longer exists, and quota is decided only inside
the batch's transaction. The text is kept because the failure it was written to avoid — an
in-memory number accepting money that does not exist — is still the reason the decision
below is the one that replaced it.

## Context

The quota check is the hot path: every order asks whether an account has enough free
margin. Doing it purely in Postgres means every order pays for a `SELECT ... FOR
UPDATE` on the account row, whether or not it can possibly succeed — and an account
that has run out of quota will keep asking, thousands of times per second, for a
answer that is not going to change.

A cache of account state in memory is the obvious optimization, and the obvious
danger: an in-memory number that is wrong accepts a command the database would
refuse, which is money that does not exist.

## Decision

Keep a bounded in-memory account cache (`internal/state`) and use it only to rule
commands out, never to rule them in.

- The cache is populated exclusively from post-states the database returned, from
  committed transactions on this instance. Nothing writes a number into it that
  Postgres did not produce.
- It is consulted before the transaction, for two refusals only: a deleted account,
  and cached quota below the margin this order needs. Anything it cannot answer, it
  passes through.
- Directionality is the whole point: a stale entry can only refuse a command the
  database would have accepted. It can never accept one the database would refuse,
  because every guard is evaluated again in SQL after the row lock. See
  ADR-0002.
- It is bounded — an LRU of `ACCOUNTS_MAX`, default 100 000 — so a process cannot be
  OOM-killed by a workload that touches more accounts than it has memory for.
- `DropAll` runs when a broker revokes a partition. An entry for an account this
  process no longer owns is not evidence about that account.

## Consequences

- Every decision costs one lookup that is never wrong in the dangerous direction, and
  a run of hopeless orders stops reaching the database at all.
- The one-way error is real and must be named: a stale entry can answer
  `INSUFFICIENT_QUOTA` for an account that another instance had just freed margin for,
  and that refusal is an answer — the offset commits and the command is not retried.
  It is rare because partitioning keeps one account's commands mostly on one worker,
  and that worker updates the entry on every commit it makes. Rebalances widen the
  window, which is why revocation drops the entries.
- The cache is not observable state a caller may read. `accounts.quota` in Postgres is
  the truth; `/metrics` reports only how many entries are cached
  (`fxts_accounts_cached`).
- There is no cache invalidation protocol, and no reason to want one: invalidation
  would be a distributed-consensus problem, and the pre-check only needs to be
  conservative.
- Testing the real decision paths does not need the cache populated, so unit tests run
  against an empty cache and the database-backed integration tests are where quota
  behaviour is actually proved.

## What replaced it

The one-directional error was not as bounded as the argument above assumed. `DropAll` ran
on a Kafka partition revocation and on nothing else, so a Pulsar rebalance widened the
stale window without invalidating anything, and there was no TTL to close it. Meanwhile the
read the cache avoided was the read of an order that was going to be refused anyway — the
accepted path pays for the locked account read regardless — and a refusal the cache missed
cost a rolled-back batch plus the drain. ADR-0010 removed the second decider instead of
making it more nearly right.
