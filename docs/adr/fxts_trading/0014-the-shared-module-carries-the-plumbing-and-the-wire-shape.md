# 14. The shared module carries the plumbing and the wire shape

Status: accepted.

## Context

Four things this service had written for itself are things two other services had
also written: the broker seam and its two adapters, the quote cache, the text logger,
and the operational server. A fifth — the wire shape — was not a copy but a
hand-written duplicate of a contract three services had to agree on, field by field,
code by code, topic by topic.

That duplication had already produced divergence rather than reuse. Risk's seam took a
batch and returned a `Commit`; trading's took one message at a time. Risk's events
carried `json.RawMessage` data, trading's a `map[string]any`. Risk required
`PULSAR_ADMIN_URL` and trading did not, which meant the same `MQ_KIND=pulsar` behaved
differently in two binaries. Nothing was wrong in isolation; the three of them drifted.

## Decision

`github.com/kurotail/fxts/backend/fxts_common` is a dependency of this module, pinned at a tag, and
the packages it owns are deleted here rather than wrapped:

| Gone from this repo       | Now                                        |
| ------------------------- | ------------------------------------------ |
| `internal/broker`         | `fxts_common/broker`, `…/broker/kafka`, `…/broker/pulsar` |
| `internal/quote`          | `fxts_common/quote`                        |
| `internal/logger`         | `fxts_common/logger`                       |
| `internal/debug`          | `fxts_common/debug`                        |
| `internal/model`'s envelopes, payloads, events, money, quotes | `fxts_common/wire` |
| the platform half of `internal/config` | `fxts_common/config.LoadPlatform`, with trading's own settings kept beside it |
| `promauto` against a hand-built registry | `fxts_common/metrics` (`metrics.Name("trading", …)`) |
| hand-rolled UUID and decimal conversion in `internal/repo` | `fxts_common/pguuid`, and `internal/repo/money.go` over `wire.Money` |
| the fake broker in tests  | `fxts_common/membroker`, and `fxts_common/itest` for the gate on integration runs |

`internal/model` survives as the database-side vocabulary only — `Kind`, `Item`,
`Outcome`, `QuoteAt`, `ErrRollback` — because those describe the apply seam, not the
wire. There are no compatibility shims: no type aliases to `wire`, no re-exported
`broker` package, no local `KindKafka` constants kept for old call sites.

`cmd/loadgen` builds its messages through `wire` too. It used to spell the shapes out a
second time so a contract change would show up as a generator failure; once the contract
is one type the rationale is gone, and a generator that drifts measures its own refusals
instead of the service's.

## Consequences

- `go.mod` requires `github.com/kurotail/fxts/backend/fxts_common` at a tag, so a fresh clone builds
  without a workspace file. franz-go and pulsar-client-go became indirect: this repo no
  longer imports them, only `broker/kafka` and `broker/pulsar` do.
- Both this module and `fxts_common` are `go 1.27.3` on the patched toolchain, where a
  bare `import "uuid"` is the standard library. A stock `golang:1.27` image cannot build
  either (`docs/adr/fxts_common/0001`), so a Dockerfile has to use the patched toolchain
  or none.
- `uuid.UUID` is the id type everywhere, including in `internal/repo`, which converts to
  `pgtype.UUID` at the driver boundary through `pguuid`.
- Money is `wire.Money` on both sides of the seam. `internal/repo/money.go` is the only
  place that encodes a `numeric` and `internal/repo/data.go` is the only place that
  builds an event's data block, because those are the two representations Postgres and
  `fx.trades` require that `wire` deliberately does not know about.
- Behaviour the move changed on purpose is recorded separately, because a migration that
  silently changes what operators see is the failure this whole change is meant to
  avoid: `docs/adr/fxts_trading/0015` (metric names), `docs/adr/fxts_trading/0016` (`/healthz`, `/readyz`,
  `DEBUG_PORT`), `docs/adr/fxts_trading/0017` (the broker gate and `PULSAR_ADMIN_URL`).
- `fxts_common`'s tests are the tests for the deleted code, so a shared-package change
  lands here as a dependency bump rather than as a local patch. That is the price of
  not forking, and it is cheaper than three caches with three staleness rules.
