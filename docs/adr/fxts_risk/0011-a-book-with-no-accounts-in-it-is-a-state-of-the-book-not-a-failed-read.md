# 11. A book with no accounts in it is a state of the book, not a failed read

Status: accepted, superseding the fatal-empty-snapshot reading of
[ADR-0005](0005-the-service-refuses-to-start-rather-than-reporting-readiness.md) as it was
restated in this service's docs. ADR-0005's gate stands: a snapshot that *fails to read* is
still fatal at startup and still leaves the view held at runtime.

## Context

`gateway_accounts` is trading's `accounts` with no `WHERE` clause
(`backend/fxts_trading/internal/repo/schema.sql`), so zero rows means no account has ever
existed. That is the normal state of a stack that has just been brought up: trading creates
the views whether or not anything has been provisioned, and provisioning is
`cmd/accountctl` (`docs/adr/fxts_gateway/0001`), which no bring-up step runs.

`repo.Snapshot` treated zero rows as an error — `repo: gateway_accounts returned no rows` —
and that check sat inside `Snapshot`, not in the startup path. So it failed on every call:

- A fresh deployment exited until someone provisioned an account, and a restart cannot fix
  "nobody has provisioned yet": an exit whose remedy belongs to a different process.
- Every reconcile failed against a Postgres that was answering normally: `WARN` every
  `SYNC_INTERVAL` and `fxts_risk_sync_failures_total` climbing, which is how an operator tells
  a database outage apart from nothing being wrong.
- Holding the last view meant an account deleted out from under this process stayed watched:
  force closes kept publishing for it until trading answered each one permanently and
  `internal/risk/plan.go` dropped the position.

A read view is a projection, not a decision, so the question "is an empty book acceptable?"
was never the repository's to answer.

## Decision

- **`repo.Snapshot` returns an empty snapshot with `nil`.** The emptiness check is deleted.
  A failed read is still an error, and it is the only thing that one is.
- **An empty book is valid everywhere this service reads it**, not only at startup: the first
  snapshot installs an empty view and `/readyz` answers `200` with zero accounts, and a
  reconcile that reads nothing replaces the view with nothing and decides nothing.
- **Startup warns once** rather than exiting, and names the two things that produce an empty
  book — nothing provisioned with `cmd/accountctl`, or every account deleted — because what it
  replaces was an exit whose message named neither.
- **`fxts_risk_accounts_cached == 0` is the signal**, not a counter of failures. The metric
  table says an empty book is not a broken engine.

## Consequences

- `fxts_risk_sync_failures_total` keeps exactly one meaning — the read failed — which is the
  reason it exists (`ADR-0005`, "Runtime is deliberately softer than startup"). An empty book
  does not move it.
- A fresh deployment becomes ready before anyone provisions, and the warn is what tells an
  operator why the engine is deciding nothing.
- Deleting every account now empties the view at the next reconcile instead of holding phantom
  accounts and publishing closes for them until trading refuses each one.
- The softening is about size only. A view this process never built is still fatal: without a
  read at startup there is nothing to reconcile against, and `/metrics` would look healthy
  while nothing is watched.

## Considered Options

- **Keep the check in `repo` and swallow it at the call sites.** Two call sites today, and the
  repository would keep answering a legitimate state with an error — the reason the runtime
  path was wrong in the first place.
- **Warn on every reconcile while the count is zero.** A book that stays empty is one fact
  restated every `SYNC_INTERVAL`, and the gauge already says it continuously.
- **Softening at startup only.** Leaves the worse half: an empty book indistinguishable from a
  Postgres outage on the dashboard, and a view that never empties.
