# 9. The shared module owns the transport, the contract, and the operational core

Status: accepted. Changes what this repository contains, what its processes require
to be configured, and what the two streams answer with; [ADR-0010](0010-mq_kind-names-the-platform-topics-have-defaults-and-pulsar-is-asked-not-tried.md),
[ADR-0011](0011-a-second-port-answers-the-operator-not-the-caller.md),
[ADR-0012](0012-the-streams-decode-through-the-contract-and-four-refusals-got-stricter.md),
[ADR-0013](0013-metric-names-carry-the-service-and-the-gauges-are-refreshed-on-a-timer.md)
and [ADR-0014](0014-a-test-that-needs-infrastructure-says-so-and-the-sentence-is-the-same-in-all-three-services.md)
record each part that changed.

## Context

This service used to own four things that the other two services in the family also
owned, each in its own spelling:

- **A transport seam** — `internal/broker`, with its own `Message`, `Inbound`, `Job`,
  `Consumer`, gate and DLQ names, and two adapters written against them. Trading had
  a second copy of the same shape with `Message.Key` as a string, batches instead of
  single messages, and `Commit` on the job; risk had a third. Three copies meant a
  fix in one and a difference in all three, and the difference was load-bearing: the
  gateway's `Inbound` carried no key, so nothing on the read side could say which
  account a message came from.
- **The wire contract** — `internal/model/command.go` spelled the envelope, the
  result codes, the sources, and the topic names a second time, because this service
  is a producer and had to agree with trading's parser. Two spellings of one
  vocabulary is how a contract drifts.
- **A logger, a uuid-to-database translation, and a market buffer.** `internal/logger`
  was a second `slog` setup; `internal/repo` had its own uuid-to-text helpers; the
  hub's snapshot map had its own freshness ordering, which risk had also written.
- **Nothing for an operator.** There was no `/healthz`, no `/readyz`, no `/metrics`,
  and no counters: the only way to learn anything about a running gateway was its
  logs and a pprof endpoint bound to the same port as the caller API.

None of that made this service less itself. What it owns — who a caller may reach,
the per-instance fan-out, the order-rate ceiling, the dedupe ring, the HTTP dialect —
was never duplicated anywhere, and none of it moved.

## Decision

This repository depends on `github.com/kurotail/fxts/backend/fxts_common` at a pinned tag
(`go.mod`), and every dependency is resolved from the module proxy rather than a
local copy, so a fresh clone builds with nothing else on the machine.

**Deleted, because the shared module now answers it:** `internal/broker` (both
adapters, the gate, the DLQ name), `internal/logger`, `internal/model/command.go`,
and the uuid helpers in `internal/repo`. `internal/model` keeps only the two files
that are this API's dialect: `order.go` and `stream.go`.

**Adopted:** `wire` for commands, events, quote batches, result codes, sources, topic
names and money; `broker` and its `kafka`/`pulsar` adapters for the seam; `logger` for
the one `*slog.Logger`; `config` for the platform block; `env` for reading
environment variables; `debug` for the operational server; `metrics` for naming;
`pguuid` for uuid columns; `quote` for the market buffer; `itest` for the
infrastructure gate.

**Kept local, deliberately:**

- **`internal/mq`** — which adapter this process talks to, and the refusal when it
  cannot be built. It stayed here rather than in the shared module because the
  shared module is a library: a `newProducer` that reads this service's config is a
  wiring decision, and both binaries need the same one.
- **`internal/httplog`** — the access middleware, whose shape is this API's. It calls
  `logger.L`, so it is not the logger; it is what a request line says.
- **`internal/model/stream.go`** — the translation from the contract's dialect to
  what `GET /ws/trades` and `GET /ws/quotes` promise, and the two refusals that
  belong to a stream rather than to a contract. Decoding is the contract's; the frame
  is this file's ([ADR-0012](0012-the-streams-decode-through-the-contract-and-four-refusals-got-stricter.md)).
- **`internal/metrics`** — this service's metric set and the labels its own work can
  fill ([ADR-0013](0013-metric-names-carry-the-service-and-the-gauges-are-refreshed-on-a-timer.md)).
- **`cmd/server/stream.go`** — the per-stream reconnect loop and its `Pause`/`Resume`
  status frames. The hub is a fan-out; nobody in the shared module knows that a
  stream that stopped being read should say so.

Money is the contract's exact decimal (`wire.Money`, fixed at 10 decimal places on the
wire), and uuids are the toolchain's standard-library `uuid`, which is the shared
module's id type. `wire.UserUnknown` is now the named value for a row no caller owns,
where this service used to spell that uuid itself.

## Consequences

- The transport's behaviour is the shared module's, so two things changed: what an
  acknowledged message costs (see
  [ADR-0015](0015-a-stream-acknowledges-what-it-has-fanned-out.md)), and a
  `pulsar.Client` that is closed on shutdown rather than left to the process.
- Lag is measurable for the first time: `broker.Consumer.Lag` feeds the gauge in
  [ADR-0013](0013-metric-names-carry-the-service-and-the-gauges-are-refreshed-on-a-timer.md).
  For Kafka that number is the group's coordinator state, which only means something
  once offsets move at all — hence [ADR-0015](0015-a-stream-acknowledges-what-it-has-fanned-out.md).
- `internal/repo` no longer translates ids itself; each row type scans `pgtype.UUID`
  and marshals through `pguuid`. `::text` casts remain where a column holds money as
  text, because that is the contract's fixed-scale rendering, not a uuid
  ([ADR-0005](0005-one-user-id-used-as-is-on-both-sides.md) still describes which
  columns are text and why).
- The shared module ships no compose file, no `.env.example` and no scripts, so
  `compose.yaml` and `.env.example` stay here: infrastructure belongs to the deploy.
- A pinned tag means an upgrade is a deliberate act: change `go.mod`, run the gate,
  read the shared module's changelog. Nothing is quietly newer than the last deploy.
- The retry policy stays in this service. The shared module has no retry loop: the
  reconnect with `hub.Pause` is here, and it is the whole policy
  (`docs/adr/fxts_common/0008`).

## Amendment (2026-11-28)

The list above said `httpx` was adopted for the server shell. It was not, and this
repository imports nothing from that package: the server is built in
`cmd/server/main.go`, the request line is what `internal/httplog` says, and body
decoding is `internal/handler/respond.go`'s `decodeJSON` — whose refusals are what
this API publishes to a caller, and whose stricter ones
[ADR-0012](0012-the-streams-decode-through-the-contract-and-four-refusals-got-stricter.md)
decides. The shared module has since deleted `httpx`, on the rule that published
surface no service imports is deleted rather than kept
(`docs/adr/fxts_common/0010`); adopting it here would also have merged two refusals
this API answers differently — an absent body against a body that names no field.
What the rule now states is that no HTTP plumbing for a caller API lives in the
family's module, and `debug` is its only server.
