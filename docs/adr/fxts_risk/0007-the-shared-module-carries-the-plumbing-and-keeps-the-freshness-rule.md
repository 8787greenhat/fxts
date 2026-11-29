# 7. The shared module carries the plumbing, and the questions it cannot answer stay here

Status: accepted.

## Context

Five things this service had written for itself are things the other two services had
also written: the broker seam and its two adapters, the quote cache, the text logger,
the operational server, and — least defensibly of the five — a hand-written duplicate
of the wire shape, field by field and code by code.

The copies had drifted in the ways that matter. Trading's seam took one message and
returned nothing, risk's took a batch and returned a `Commit`. Risk's events carried
`json.RawMessage` data, trading's a `map[string]any`. Risk required `PULSAR_ADMIN_URL`
and trading did not, so the same `MQ_KIND=pulsar` meant two different things in two
binaries. Risk's `/healthz` meant "alive", trading's meant "ready". Each copy was
reasonable alone; the three of them together were a family whose parts disagree.

Copying the parser was the more dangerous half of the duplication. Two decoders that
disagree about what a valid quote or a valid event is means this engine prices an
account from a price trading would have refused, and then liquidates against it.

## Decision

`github.com/kurotail/fxts/backend/fxts_common` is a dependency of this module, pinned at a tag, and
the packages it owns are deleted here rather than wrapped:

| Gone from this repo        | Now                                       |
| -------------------------- | ----------------------------------------- |
| `internal/broker` (both adapters and their fakes) | `fxts_common/broker`, `…/broker/kafka`, `…/broker/pulsar` |
| `internal/model`'s envelopes, payloads, events, money, quotes, codes | `fxts_common/wire` |
| `internal/quote`           | `fxts_common/quote`                       |
| `internal/logger`          | `fxts_common/logger`                      |
| `internal/debug`           | `fxts_common/debug`                       |
| the platform half of `internal/config` | `fxts_common/config.LoadPlatform("risk", config.WithDebugPort("8083"))`, with this service's settings beside it |
| `model.NoUser`             | `wire.UserUnknown` (`docs/adr/fxts_risk/0002`)      |
| a hand-built `prometheus.Registry` | `fxts_common/metrics` (`metrics.Name("risk", …)`) |
| hand-rolled UUID conversion in `internal/repo` | `fxts_common/pguuid`            |
| per-test "may I run?" checks and DSN defaults | `fxts_common/itest`              |
| `Dockerfile`, `compose.yaml` | nothing — see below                      |

What stays, because the shared module deliberately does not answer it:

- **The freshness rule.** `fxts_common/quote` answers what the newest price held is and
  how old the stalest one is; whether that is fresh enough to end a position is this
  engine's question. So `QUOTE_MAX_AGE` and `tooOld` are local, and the shared cache is
  handed only a clock-skew limit as a parameter (`quoteMaxSkew` in `internal/risk`).
- **The stop-out arithmetic and vocabulary.** Equity, Used Margin, Margin Level,
  `Unpriced`, `Unknown` and the close claim are this service's, and trading holds no
  opinion about any of them.
- **What a snapshot query is.** `internal/repo` reads two views in trading's database;
  the shared module has no database and no opinion about a read-only role.
- **`TRADING_DATABASE_URL`.** Another service's database, named as such, with no
  fallback — the shared platform config carries transports and ports, not someone else's
  DSN.
- **The retry policy and error classification** that decide a close is retried or
  dropped (`docs/adr/fxts_common/0008`).

There are no compatibility shims: no local aliases to `wire`, no re-exported `broker`,
no `internal/model` left behind. `internal/metrics` survives as this service's metric
declarations over the shared registry.

`Dockerfile` and `compose.yaml` are deleted rather than moved. This service's stack is
trading's — it needs no topics of its own and no database of its own — and the shared
module ships neither, on purpose: a compose file in a library would say which topology
a service is required to run, and the three services do not share one. `fxts_risk/README.md` is
the run instructions, and they are "run trading's stack, create its read-only role,
point `TRADING_DATABASE_URL` at it".

## Consequences

- `go.mod` requires `fxts_common` at a tag, so a fresh clone builds with no workspace
  file and no `.env`. franz-go and pulsar-client-go became indirect.
- Both modules are `go 1.27.3` on the patched toolchain, where a bare `import "uuid"` is
  the standard library; a stock `golang:1.27` image cannot build either
  (`docs/adr/fxts_common/0001`).
- The deleted code's tests are now `fxts_common`'s, including the Pulsar adapter's fake
  admin API and its real-broker integration tests. A shared-package change lands here as
  a dependency bump rather than as a local patch — that is the price of not forking, and
  it is cheaper than three caches with three staleness rules.
- The behaviour the move changed on purpose is recorded separately rather than folded in
  here: `docs/adr/fxts_risk/0008` (`/readyz`, `DEBUG_PORT`), `docs/adr/fxts_risk/0009` (the gate's verified
  topic set, and `PULSAR_ADMIN_URL`), `docs/adr/fxts_risk/0010` (what the contract refuses).
- What was already deliberate divergence stays local and visible: risk's integration
  tests keep `//go:build integration` while trading's are env-gated only, because this
  suite is run against trading's stack rather than against a stack this repo owns.
