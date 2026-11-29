# 11. A second port answers the operator, not the caller

Status: accepted. Adds a listening port and three endpoints that did not exist, and
withdraws readiness during shutdown. It continues
[ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md);
the port rule is `docs/adr/fxts_common/0006`, and the metric names it carries are
[ADR-0013](0013-metric-names-carry-the-service-and-the-gauges-are-refreshed-on-a-timer.md).

## Context

Until this change, the only way to learn anything about a running gateway was its log
and a request that happened to fail. There was no `/healthz`, no `/readyz`, no
`/metrics` and no pprof — `docs/fxts_gateway/TODO.md` had the metric set as an open item, and
`docs/fxts_gateway/DEPLOY.md` told an operator to verify a deployment by reading the startup log.

That was cheap while the service had one thing to go wrong. It stopped being cheap
for two reasons the adoption made visible:

- **A stream that stopped being read looks like a market with nothing in it.** The
  consumer's reconnect loop logs, but an orchestrator cannot read a log line, and a
  quote stream whose topic is not being consumed answers a snapshot and then silence.
  Nothing about the process said so.
- **`fxts_trading` and `fxts_risk` already answered `/healthz` on the port callers
  reach.** Those endpoints describe the service that owns the money, which is a
  different question from whether this gateway can hold a socket open on behalf of a
  caller. A gateway that answered readiness the same way would be reporting the state
  of something it does not own — and it would be answering it on the port nginx routes.

The hazard of putting operational endpoints on the caller's port is concrete rather
theoretical here: this port is the one a browser talks to, it carries the login
endpoints, and `/debug/pprof` on it is a heap profile of every session token this
process holds. `docs/fxts_gateway/PRODUCTION.md` already tells an operator to put a proxy in front
of it.

## Decision

The process listens twice, and `cmd/server` is the only binary that does:

| Address | What is on it | Who may reach it |
| --- | --- | --- |
| `HOST:PORT`, default `0.0.0.0:8080` | the API: `/auth/*`, `/users/*`, `/accounts/*`, `/orders/*`, `/ws/trades`, `/ws/quotes` | callers, through the proxy |
| `HOST:DEBUG_PORT`, default `0.0.0.0:8084` | `/healthz`, `/readyz`, `/metrics`, `/debug/pprof/*` | the orchestrator and the operator, on the cluster network |

Both come from `debug.New(host, port, metrics.Registry)` and `debug.Serve`, so the
endpoint set is the same one `fxts_trading` and `fxts_risk` answer (`fxts_common/debug`).

- **`/healthz` answers 200 whenever the process is running**, with no fields. A
  liveness check here could only report a startup requirement — which the process
  already refused to start without — or the market's state, which restarting cannot
  fix.
- **`/readyz` answers once `debug.SetReady(true)` has been said**, which happens after
  both databases answered, the broker gate confirmed the topics, both consumers were
  started, and the API is listening. It is withdrawn first thing on SIGTERM, before
  the drain window, so an orchestrator rolling this process stops sending it work
  while its streams are still open.
- **`DEBUG_PORT` defaults to `8084`**, chosen so a stack that runs all three services
  on one host has no collision: `8080` is this API, `8081` is `fxts_trading`'s
  operational port, `8082` is where trading's compose maps Pulsar's admin API — which
  is what `PULSAR_ADMIN_URL` points at in that stack, so a Pulsar-configured gateway
  would otherwise collide with the admin it has to reach — and `8083` is
  `fxts_risk`'s operational port.
- **A failure of the operational port ends the process.** It is not the API, but a
  process nobody can read is a process nobody can debug, and leaving one running with
  a silent operator surface is the worse failure.
- **Nothing operational sits on `PORT`.** No readiness endpoint, no metrics, no pprof:
  `handler.Routes` does not register them and nothing else listens there.

## Consequences

- A deployment now has two ports to publish, and only one of them should reach the
  public interface. `docs/fxts_gateway/DEPLOY.md` and `docs/fxts_gateway/PRODUCTION.md` say which one the proxy
  routes, and a compose mapping or a firewall rule that used to expose "the gateway"
  must not expose `DEBUG_PORT`.
- `/debug/pprof` exists for the first time, which is what makes the hub's fan-out and
  the per-connection queues measurable on a live process rather than reconstructed
  from a log line. It also means a heap profile contains session tokens, so the
  address it listens on matters — `HOST` is honoured for both servers.
- Readiness is a real state rather than a constant: a gateway started with a topic the
  gate refuses never reaches `SetReady`, and the process exits instead
  ([ADR-0010](0010-mq_kind-names-the-platform-topics-have-defaults-and-pulsar-is-asked-not-tried.md)).
  A container that starts and then exits has now told an orchestrator why.
- A stream outage is still not unready, deliberately: a trade topic that stops being
  read makes every caller's socket stale, but restarting this process would not make
  the topic produce again. It reports through the metrics in
  [ADR-0013](0013-metric-names-carry-the-service-and-the-gauges-are-refreshed-on-a-timer.md)
  and the `status` frames in `docs/fxts_gateway/API.md` instead.
- Shutdown has an order now: withdraw readiness, end the hub so each caller gets a
  close frame, then `server.Shutdown`, all inside the same 10-second window. A caller
  mid-frame sees a close frame rather than a socket that vanished.
- `cmd/accountctl` still listens on nothing: it publishes one command and exits, so it
  has no operational surface to expose and no `DEBUG_PORT` to collide with.
