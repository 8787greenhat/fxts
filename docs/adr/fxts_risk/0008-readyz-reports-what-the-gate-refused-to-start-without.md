# 8. /readyz reports what the gate refused to start without, and the port is DEBUG_PORT

Status: accepted. Supersedes [ADR-0005](0005-the-service-refuses-to-start-rather-than-reporting-readiness.md)'s
second decision — the one that said there would be no readiness endpoint. The gate
itself stands unchanged.

Changes two published things: a new `/readyz` endpoint, and the environment variable
that names the operational port, which used to be `PORT`.

## Context

ADR-0005 argued that a readiness endpoint was pointless here: everything it would
report — broker reachable, topics present, database answering, grants present, first
snapshot loaded — is a reason this process already refuses to start, and stale quotes
are the market's state rather than the process's health. That argument was sound about
the thing it was about, and wrong about the thing an orchestrator actually needs.

Without a readiness endpoint, a deployment cannot tell "this riskd has finished
connecting" from "this riskd has been restarting for four minutes because the database
is not up". Trading conflated the two in the opposite direction: its `/healthz` answered
503 until the engine was consuming, which makes a restart policy punish a process that
is merely slow to start. Both positions were defensible for one service and wrong as a
pair, because an orchestrator's configuration has to be right for both.

The port had the same problem in a smaller shape. Both this service and trading called
it `PORT`, on services with no API — and `8082`, which a Pulsar deploy of this service
has to reach, is trading's Pulsar admin mapping, so `8081`/`8082` were already spoken
for. The shared module gives all three services one server with both paths and one name
for the port (`docs/adr/fxts_common/0006`).

## Decision

`fxts_common/debug` serves three paths on one mux, and this service uses all of them:

| Path      | Answers                                            |
| --------- | -------------------------------------------------- |
| `/healthz`| `ok` whenever the process is running — always      |
| `/readyz` | `ok` once the gate has been passed and the loop is running; `503 starting` before that |
| `/metrics`, `/debug/pprof/` | as before             |

`debug.SetReady(true)` is called after the errgroup has started the consumers and the
loop, which is the moment this process is watching the book rather than merely having
decided it could. The port comes from `DEBUG_PORT`, defaulted to `8083` by
`config.WithDebugPort` — not `8082`, which the Pulsar admin this process must reach
occupies, and not `8081`, which is trading's.

Readiness reports the gate's own fact and nothing else. A stale feed and `Unpriced`
accounts stay out of it, as ADR-0005 said: they are on `/metrics`, where `fxts_risk_quote_age_seconds`
and `fxts_risk_accounts_unpriced` can be alerted on, and a 503 on an endpoint an
orchestrator restarts on would replace a process that is watching a quiet market with a
process that has not started yet.

## Consequences

- A deployment that restarted this container on `/healthz` now restarts it only when it
  is actually wedged, and a rollout that waited on readiness has something to wait on.
  Nothing about startup became more permissive: a process that cannot reach Postgres or
  the broker still exits.
- `PORT` no longer configures this service; the variable is `DEBUG_PORT`, which is what
  the other two services read. A deploy file that still sets `PORT=8083` starts on `8083`
  anyway, because that is this service's default — the coincidence is harmless here,
  which is worth saying rather than leaving as a surprise.
- `HOST` keeps the default this service already had, `0.0.0.0`, and is now read by the
  shared platform config, which makes it the family's rule rather than this service's
  choice (`docs/adr/fxts_common/0006`). A deploy that wants the narrower bind sets it
  explicitly.
- The metrics now sit on `fxts_common/metrics`' registry, so `/metrics` also carries the
  process collector — CPU, memory, goroutines. The names this service declares are
  unchanged: they were already `fxts_risk_*`, and the namespace is the family's rule
  (`docs/adr/fxts_common/0007`), so no dashboard has to be rewritten.
