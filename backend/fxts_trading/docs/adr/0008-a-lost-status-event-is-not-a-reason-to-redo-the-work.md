# 8. A lost status event is not a reason to redo the work

Status: accepted.

## Context

The order of operations is: commit the transaction, publish the events, acknowledge.
That leaves a window where the money is durable and the status is not, and a broker
outage is exactly when it is most likely to happen. Three responses were on the table:

- Retry the publish until it succeeds — which stalls a partition worker on a broker
  problem and delays the offset commit of work that is already finished.
- Do not acknowledge, so the broker redelivers — which re-runs committed transactions
  during an outage, doubling database load precisely when the database is the thing
  keeping us alive. The natural keys make it safe (ADR-0001), but safe is not cheap.
- Put the status on a DLQ — a DLQ is for poison messages, and an event is not poison.

## Decision

Publish once. If it fails, log the batch, count it, drop the events, and acknowledge
anyway.

```
fxts_trading_produce_failures_total   events dropped, by nothing — the counter is the signal
```

- No retry, no DLQ, no blocking. The row in Postgres is the durable record of the
  trade; the event is a notification about it.
- Acknowledgment still happens after the commit, so durability never depends on a
  publish.
- Events get a short window of their own when the flush has already spent its
  shutdown budget (`answerGrace`, 2s) — enough to deliver an answer for work that is
  done, not enough to hold the process open.

## Consequences

- A consumer of `fx.trades` must tolerate a missing event, and can always recover the
  outcome by reading `orders` and `closes` — the natural keys mean the database knows
  what happened, keyed by the same ids the commands named.
- A broker outage costs status visibility, not correctness. `fxts_trading_produce_failures_total`
  going above zero is the alert, and it is a "status consumers are blind" alert, not a
  "money is wrong" alert.
- Duplicate events remain possible from redelivery, and every duplicate carries the
  same `command_id` and the same numbers. Consumers dedupe on `command_id`; see ADR-0001
  for why that is a fair thing to ask of them.
- Because we do not re-run committed transactions to get a status out, a batch's work
  happens once even when the broker is down. That is the whole reason this is the
  cheaper option under the failure that matters.
- The asymmetry is worth stating explicitly: an *unparseable* message goes to
  `<topic>.dlq` and is acknowledged, because it can never be answered, while a
  business rejection is answered on `fx.trades` and is never dead-lettered. A dropped
  rejection event and a dropped OK event are the same kind of loss, which is why
  neither is retried.
