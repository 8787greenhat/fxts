# 5. The service refuses to start rather than reporting readiness

Status: accepted

## Context

A risk engine that is up but blind is worse than one that is down: an operator sees a
running process and assumes accounts are being watched. The obvious design — a readiness
endpoint that reports stale quotes, a dead consumer or a failed reconcile — lets that
process stay up while it decides nothing.

## Decision

`/healthz` answers `200 ok` whenever the process is running, and nothing else. What
would have been readiness checks became startup requirements instead: trading's
Postgres must answer a ping, and `fx.orders`, `fx.quotes` and `fx.trades` must already
exist — auto-creation is off on the Kafka producer, and Pulsar's auto-creation is a
broker and namespace setting no client can change, so it is trading's stack that turns it
off and creates those topics — and the gate asks the admin API before anything subscribes,
so a missing topic is fatal rather than conjured into being (ADR-0006).
Anything else a future reader might want here lives in `/metrics` and the log, not in
the health response.

## Consequences

- Startup failure names what was missing and exits non-zero. The database ping is
  retried a bounded number of times, because a Postgres container still coming up is
  not a crash; a missing topic is fatal on the first look.
- Nothing can depend on the health body, so nothing can be broken by it getting more
  honest later. Build info is logged once at startup instead of being served.
- Runtime is deliberately softer than startup: a Postgres outage after startup does not
  stop the service. The snapshot plus `fx.trades` keep the view live, closes still
  publish over the broker alone, and `fxts_risk_sync_failures_total` plus a `WARN`
  per failed reconcile are how that shows. Stopping during a database blip would
  remove all protection to avoid deciding from a slightly older view.
- A terminal consumer error ends the process, since health can no longer report it and
  the restart is the only path back to a truthful view.
- Partition counts are not checked at startup. The topic must exist; how it is
  partitioned is the operator's business, and this service keys by `account_id` and
  tolerates whatever it finds.
