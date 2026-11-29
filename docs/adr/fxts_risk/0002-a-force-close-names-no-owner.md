# 2. A FORCE_CLOSE names no owner

Status: accepted. The id this decision invented is now the contract's own:
`wire.UserUnknown` in `fxts_common/wire`, which stamps the field on every `FORCE_CLOSE`
this service publishes (`docs/adr/fxts_risk/0007`, `docs/adr/fxts_risk/0010`). The decision that nothing
records it is unchanged.

## Context

`FORCE_CLOSE` requires a `user_id` in its payload and rejects without one
(`fxts_common/wire/commands.go`), but nothing records it: `closes` has no
`user_id` column, `CloseData` does not carry it, and trading takes every number in
the close from the order row it locks. Meanwhile the `user_id` ↔ `account_id`
binding is owned by the gateway's `account_bindings` table and is deliberately absent
from trading's Read Views (`docs/adr/fxts_trading/0012`, `docs/fxts_gateway/adr/0002`).

## Decision

Publish a fixed zero UUID — `00000000-0000-0000-0000-000000000000`, named
`UserUnknown` — on every `FORCE_CLOSE`, and never look an owner up. This service acts
on `account_id` alone.

## Consequences

- Every `FORCE_CLOSE` is publishable without a second database, a read role in the
  gateway, or a `fx.accounts` consumer group whose offsets age out of retention.
- The zero UUID is already this family's spelling of "there is no one here"
  (`fxts_common/wire/events.go` uses it for an absent `account_id`), so it reads
  as *no owner was considered* rather than as a plausible one. A fabricated or derived
  id would imply a binding this service never read.
- Nothing can be reported as "who ordered this close". Attribution comes from
  `source: RISK_ENGINE` on the row in `closes`, which is what trading records and what
  `docs/adr/fxts_trading/0011` grants.
- If a future release starts recording or validating `user_id` on a close, this ADR is
  the thing to revisit: the cost then is an owner lookup at publish time, per close.
