# 11. Source names the publisher and grants nothing

Status: accepted.

## Context

`source` was a two-value enum, `USER` or `RISK_ENGINE`, and `USER` meant "a human
asked for this, through something". The gateway now publishes commands on behalf of
users, and it has two roles with different meanings — `user` and `admin` — plus a
provisioning script that creates accounts and funds them. Recording all three as
`USER` would leave `closes.source` unable to say who closed a position, and the
gateway's only durable record of who asked is this field: the gateway keeps no order
state of its own (see `docs/fxts_gateway/adr/0004`).

Renaming the enum is not cosmetic. `source` is trading's only authorization axis —
`FORCE_CLOSE` is honored from `RISK_ENGINE` and nothing else — so changing the
vocabulary changes the field a security rule reads.

## Decision

`source` is a five-value vocabulary that names the publisher, not a permission:

| Value            | Who                                                        |
| ---------------- | ---------------------------------------------------------- |
| `GATEWAY_USER`   | the gateway API, acting for a user with role `user`        |
| `GATEWAY_ADMIN`  | the gateway API, acting for a user with role `admin`       |
| `ACCOUNTCTL`     | `fxts_gateway/cmd/accountctl`, the provisioning script     |
| `RISK_ENGINE`    | the risk engine, the only source `FORCE_CLOSE` accepts     |
| `USER`           | retired; still accepted for commands already on the wire   |

- The gateway stamps `source` from the role in its own `users` row, read in the same
  query that checks account ownership. A client never sends `source`.
- `GATEWAY_ADMIN` grants nothing beyond `GATEWAY_USER`. The gateway has no route that
  can act on an account the caller does not own, and no route that can send
  `FORCE_CLOSE`. Admin is attribution for the audit trail, not a capability.
- `USER` stays in `KnownSources` and in the `closes.source` CHECK. Rows written before
  this change carry it, and `cmd/loadgen` still publishes it as a local test tool.
  Nothing in production produces it.
- Everything else is `VALIDATION`, and the rejection names the whole set.

## Consequences

- `docs/fxts_common/MESSAGES.md` documents the vocabulary, and `internal/repo/schema.sql` mirrors
  it in the `closes.source` CHECK; the two lists must be kept in step.
- The one authorization rule is unchanged and still about the publisher: `FORCE_CLOSE`
  requires `RISK_ENGINE`. A gateway role, however privileged, cannot reach it.
- Retiring `USER` without deleting it means one value has two meanings during the
  transition, which is the cost of accepting a message that is already on the wire.
  It is why the value is documented as retired rather than left undocumented.
- A gateway that changes a user's role mid-flight changes what the *next* command
  says, not what already ran. Nothing here rewrites history.
