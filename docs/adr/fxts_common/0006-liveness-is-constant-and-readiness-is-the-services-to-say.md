# 6. Liveness is constant, readiness is the service's to say

Status: accepted.

## Context

The three services had reached three different answers about the same endpoint:

| | `/healthz` | operational port |
|---|---|---|
| `fxts_trading` | 503 until the engine is consuming, then 200 | `PORT` (8081), which is its only port |
| `fxts_risk` | constant 200 | `PORT` (8083), which is its only port |
| `fxts_gateway` | none | none — the API port is all it has |

Trading's version conflates two questions, and the conflation is actively harmful:
an orchestrator that reads `/healthz` to decide whether to restart a container
restarts a process that is slow to start, which makes startup worse rather than
better — trading's own comment says as much. Risk's version refuses to answer the
readiness question at all, with the reasoning that everything a readiness endpoint
would report is a startup requirement the process already refused to start without
(`docs/fxts_risk/adr/0005`), and that stale quotes are the market's state rather
than the process's health. Both positions are defensible; holding both at once in
one family is what makes an orchestrator's configuration wrong for one of them.

Gateway had neither, which means a container with a stalled stream database looked
healthy to anything that watches processes rather than responses, and an operator
had no `/metrics` and no pprof to look at.

Keeping them on the same port as the caller-facing API is its own problem: whatever
liveness check a load balancer reads is on the port real traffic reaches, and
pprof ends up reachable from the network callers use.

## Decision

One operational surface, in `debug`, on its own port:

- **`/healthz` is liveness**: a constant 200 while the process is running. Its only
  job is to answer "is this process alive, should it be restarted". Stale quotes,
  an Unpriced account, and lag are not the process's health, and a restart fixes
  none of them.
- **`/readyz` is readiness**: 503 before `debug.SetReady(true)` and 503 after
  `SetReady(false)`, 200 in between. It starts false — a process that never says it
  is ready is not ready. A service calls it once, at the end of startup, because
  only the service knows when the thing it needs exists.
- **`/metrics`** serves the gatherer the service was handed at `debug.New`, so what
  is published is exactly what that service declared, and a nil gatherer serves no
  `/metrics` at all (404) rather than Prometheus' default registry.
- **`/debug/pprof/`** stays on the same port, mounted from `DefaultServeMux`: at
  thousands of messages a second the answer to "why is p99 climbing" is a CPU
  profile of the live process, not a log line.
- The port comes from `config.Platform`: `DEBUG_PORT`, defaulting to 8090, with
  `config.WithDebugPort` letting a service keep the port its deployment already
  publishes. `HOST` defaults to `0.0.0.0`.
- `debug.Server.Serve` binds in `Serve`, not in `New`, so a port collision is
  reported by the code that can exit rather than by a goroutine nobody watches; and
  its shutdown context is its own, because a server that must keep answering
  `/metrics` for a moment cannot be built on an already-cancelled context.
- `debug.Observe` is the ticker for gauges nobody sets: pool size, cache size,
  consumer lag. A gauge nobody sets is indistinguishable from zero.

## Consequences

- Trading's `/healthz` changes meaning — it becomes constant 200 and readiness moves
  to `/readyz`. That is a behavior change on a running deployment, so
  `fxts_trading` records it in its own `docs/adr/fxts_common/` and its compose or orchestrator
  probes point at `/readyz` where they meant readiness.
- Gateway gains `/healthz`, `/readyz`, `/metrics` and pprof on `DEBUG_PORT` (8090).
  Nothing it published before changes, and its API port is now not the operational
  port.
- Trading's and risk's operational env name changes from `PORT` to `DEBUG_PORT`,
  with each service passing `WithDebugPort` its existing default (8081, 8083) so the
  port a compose file publishes does not move.
- `SetReady` is package-level state, not a field on a `Server`: a process has one
  readiness, and a second server on the same process would have to disagree about
  it otherwise.
- A service that never calls `SetReady(true)` answers 503 at `/readyz` forever. That
  is the intended failure direction; it also means a service must actually call it,
  which is visible in its `main` rather than inferred.
