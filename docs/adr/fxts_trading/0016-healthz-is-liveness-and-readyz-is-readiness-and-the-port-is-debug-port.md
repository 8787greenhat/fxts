# 16. /healthz is liveness, /readyz is readiness, and the port is DEBUG_PORT

Status: accepted. Changes two published HTTP endpoints and one environment variable name.

## Context

`internal/debug` had one endpoint, `/healthz`, and it answered readiness: 503 with
`starting` until `SetReady` was called after the database was reachable, the schema
applied and the broker clients built, then 200 with `ok`. That is the useful question for
a deployment check, and the wrong question for an orchestrator — a process that is alive
but still connecting should be left alone, not restarted, and a load balancer that reads
the same endpoint as the restart policy cannot tell the two situations apart.

Risk's `/healthz` was already the dumb one — 200 whenever the process runs — and risk had
no readiness endpoint at all, so nothing distinguished a risk process that had finished
connecting from one that had not. The gateway had neither endpoint. Both services called
the port `PORT`, which reads like an API port on a service that has no API — trading's is
`8081`, a number an operator would otherwise reserve for an endpoint that does not exist
here. The shared module gives all three one server with both paths and one name for the
port (`docs/adr/fxts_common/0006`), which means trading's `/healthz` stops being the
readiness answer it used to be and gains a sibling that is.

## Decision

The operational server is `fxts_common/debug`, and it serves:

| Path            | Answers                                                    |
| --------------- | ---------------------------------------------------------- |
| `/healthz`      | 200 `ok` whenever the process is running. Constant.         |
| `/readyz`       | 200 `ready` after `debug.SetReady(true)`, 503 `not ready` before and after |
| `/metrics`      | the registry this service declares (`docs/adr/fxts_trading/0015`)        |
| `/debug/pprof/` | CPU and heap profiles                                      |

`tradingd` calls `debug.SetReady(true)` once, after `build` has connected Postgres,
applied the schema and built both broker clients, and never flips it back: nothing here
degrades a running process into an unready one, so readiness is one-way and liveness says
nothing else.

The variable is `DEBUG_PORT`, defaulting to `8081` through
`config.LoadPlatform("trading", config.WithDebugPort("8081"))`. It is named for what it
is — the port nobody calls in order to trade — and the shared default is `8090`, so
`WithDebugPort` is how this service keeps the port its operators already have configured.
`HOST` still defaults to `0.0.0.0`.

## Consequences

- **A readiness probe aimed at `/healthz` now always passes.** Every k8s
  `readinessProbe`, every load-balancer health check and every `curl /healthz` that meant
  "is it consuming" must be repointed at `/readyz`. `scripts/measure.sh` was the only
  such caller in this repository and it now waits on `/readyz` for the body `ready`.
- The body strings changed: `starting` became `not ready` on `/readyz`, and `ok` on
  `/healthz` is now unconditional. Anything matching on a body has to match the new one.
- `PORT` is gone, and it fails quietly: a deployment that sets `PORT=9999` now sets
  nothing, and the server binds trading's own default, `8081`. Only a deployment that had
  configured `8081` keeps the port it meant — which is why this is a rename to check
  rather than one to ignore. `DEBUG_PORT` is what `docs/fxts_trading/DEPLOY.md`, `.env.example`,
  `.env` and `scripts/measure.sh` now carry, and the listen failure that names the address
  it bound is the loud version of getting this wrong.
- A `DEBUG_PORT` that is not a number is not rejected by config: `net.Listen` reports it
  at startup, and the log line states the address that was bound. `internal/config` does
  not check the same value twice.
- Readiness no longer means "the broker clients exist and are wired". It means the
  process finished building them. The lag and group checks in `docs/fxts_trading/DEPLOY.md`, step 5,
  are what prove consumption, as they were before.
