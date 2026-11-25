# Production notes

How this process behaves once it is serving real traffic, and what that means for the thing
in front of it. `docs/DEPLOY.md` is how to point it at a PostgreSQL and a message queue you
already run; this file is about behaviour, not setup.

## The edge

Nginx terminates TLS and forwards plain HTTP. The gateway binds `0.0.0.0:8080` by default,
so the port is only as private as the interface it is bound to — keep it reachable from
nothing but the proxy.

The gateway never reads `X-Forwarded-*`. That is a decision rather than an omission: a
header a client can set cannot be the input to a decision, and nothing here makes a
decision from a client address. Two consequences:

- **Rate limiting for login and signup belongs in nginx**, because it is the only thing that
  can see a client address. Until it is there, `POST /auth/login` and `POST /users` are a
  cheap CPU-amplification target: each costs a bcrypt comparison at `DefaultCost` — 41 ms on
  a local run — and an unauthenticated caller can ask for as many as nginx lets through.
  `DB_MAX_CONNS` bounds database pressure, not CPU (`docs/TODO.md`, Rate limiting).
- **No log line or row carries a client address.** "Who changed this alias, from where?" has
  no answer today (`docs/TODO.md`, Audit trail).

Two more things the proxy has to do on this service's behalf, because the process does not:

- **Request and write timeouts.** `http.Server` sets no `ReadHeaderTimeout`, `ReadTimeout`
  or `WriteTimeout`, so until `docs/TODO.md` closes that, `client_body_timeout` and
  `proxy_read_timeout` are the only bounds on a slow or idle connection.
- **Nothing else about size.** Bodies are capped at 1 MiB by `http.MaxBytesReader`, which
  answers `400 malformed_json` in the usual envelope. Set nginx's `client_max_body_size` at
  that same value rather than lower: a lower one answers nginx's own `413` HTML page before
  the request arrives, and a client that switches on `error.code` sees neither.

A sketch of what the proxy owes this service:

```nginx
# in the http block, with a zone sized for the traffic you expect:
limit_req_zone $binary_remote_addr zone=logins:10m rate=5r/m;

location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    client_max_body_size 1m;
    client_body_timeout 10s;
    proxy_read_timeout 15s;                        # above the 5s Pulsar send timeout
    limit_req zone=logins burst=5 nodelay;         # POST /auth/login, POST /users
}
```

`proxy_read_timeout` has to outlast the slowest legitimate request: a login costs a bcrypt
comparison, and a Pulsar publish can wait up to its 5-second `SendTimeout` when the
producer's queue is full. The ten-second drain is a shutdown fact, not a request budget, but
keeping the two near each other keeps a stopped instance from leaving proxies hanging.

## What is limited, and where

| Endpoint | Limited by | Ceiling | What a refusal guarantees |
|---|---|---|---|
| `POST /auth/login`, `POST /users` | nginx | whatever nginx is configured with | Nothing yet — this is the gap `docs/TODO.md`, Rate limiting, describes. And the answer is nginx's own `429` HTML page, not the gateway's envelope, so a client switching on `error.code` sees a different shape from that one limit than from every other. |
| `POST /orders` | `internal/handler`, in memory | `ORDER_RATE_PER_USER_PER_SEC` (default 5), burst of the same size, **per instance** | Nothing was published: the bucket is spent as soon as the token verifies, so an over-limit request is refused before its body is decoded and before trading's database is read. |

The order limit lives here rather than in nginx because a runaway client on that endpoint is
not costing this service CPU — it is publishing commands another service executes with money
behind them — and nginx cannot tell which user a token belongs to. The bucket is in-process
on purpose: the alternative is a database write per request, which turns a rate limiter into
the thing that limits throughput. The honest consequence is that N instances multiply one
user's ceiling by N (`docs/DEPLOY.md`, "How many instances").

A refusal answers `429 too_many_requests` in the usual envelope, and the limiter itself logs
nothing: a runaway client is exactly the moment this endpoint gets many requests a second, and
a dedicated line per refusal would make the guard the thing that costs the CPU. What remains
is the ordinary request line, so a rate-limited client shows up as a burst of them:

```
2026-11-25T17:04:40.730+08:00 INFO POST /orders status=429 duration=143.19µs
```

No user id, and no line saying a bucket was the reason. Which user was refused, and how often,
is what the `429` counter in `docs/TODO.md`, Metrics, would add.

## Shutdown

SIGINT and SIGTERM drain in-flight requests for up to ten seconds, which is how podman and
systemd stop a container or a unit; `TimeoutStopSec` has to be above it
(`docs/DEPLOY.md`). The refresh-token purge finishes the batch already running — one batch,
with the same ten-second budget as an in-flight request — starts no new one, and the process
joins the worker before closing either pool, so no statement ever reaches a closed pool.

Drain protects the request path, not the publish. A request cut off mid-publish may or may
not have reached the broker: publishing is at most once, with no retry and no outbox
(`docs/adr/0003`), and the client has no command id to ask with (`GLOSSARY.md`,
"Command id"). Roll instances when order traffic is low.

## Two clocks

`fxts_trading` rejects a command older than 30 seconds or stamped more than 5 seconds ahead,
so the host publishing them needs NTP: a gateway host 30 seconds behind answers `202 pending`
for every order and the order never appears in `GET /orders`, because trading rejected it as
stale and nothing here counts that (`../fxts_trading/docs/DEPLOYING.md`).

The gateway's own token checks use its clock for `exp` and `iat`, with a one-second leeway,
and the refresh purge compares against the same clock that wrote `expires_at` — never
Postgres's. A host ahead of its clients refuses tokens it just issued; a host behind honours
them past their expiry.

## The read pool's ceiling

The read pool's real ceiling is the `fxts_gateway` role's own connection limit (20) rather
than `TRADING_DB_MAX_CONNS`, which defaults to 5. So `instances × TRADING_DB_MAX_CONNS` has
to stay under 20, and the startup `Ping` needs only one connection — which is why an
over-scaled deployment starts fine and fails later:

- `GET /accounts` and `GET /orders` answer `503 trading_unavailable`, and that is all a
  request reveals: the Postgres error behind it is wrapped with its reason by
  `internal/repo` and never logged, so check the role with `psql` rather than the log.
- That role's limit is the first thing to check, and the fix is above the pool rather than
  inside it: `ALTER ROLE … CONNECTION LIMIT`, or a pooler in front of Postgres. Raising
  `TRADING_DB_MAX_CONNS` past the grant buys nothing — the server refuses the connection
  either way.

There is no cache (`GLOSSARY.md`, "Cache"), so every one of those reads reaches trading, and
trading's database being slow or down is visible here as a `503` immediately rather than
answered from stale data. That is the intended shape: an outage must not look like "you have
nothing".

## Secrets

`JWT_KEY` and `JWT_REFRESH_KEY` are hex, at least 64 characters, and have no default — the
server refuses to start without them, because a committed secret would let anyone mint an
access token. Only the first 64 characters are used, so an over-long secret is not the one
in the tokens (`docs/DEPLOY.md`, "The whole environment"). They travel only in the process
environment: the binary never opens `.env`, so under systemd the file is an
`EnvironmentFile`, 0600, owned by the service user.

Two properties worth stating for anyone handling an incident:

- **Nothing stores a refresh token**, only its `jti`. A database dump therefore contains
  nothing an attacker can present — but it does contain every bcrypt hash and the whole
  `account_bindings` table, so it is still secret material.
- **Rotating either key is a mass logout.** Tokens carry no `kid`, so `JWT_KEY` invalidates
  access tokens for up to 15 minutes and `JWT_REFRESH_KEY` invalidates every session started
  in the last 7 days (`docs/TODO.md`, Key rotation). Treat the rotation as an outage window,
  not a config change.

`LOG_LEVEL=debug` dumps request bodies with `password`, `current_password`, `new_password`,
`access_token` and `refresh_token` redacted, so a debug log does not leak credentials — but
`info` already logs one line per request, so a busy deployment should expect log volume
proportional to traffic and run `info` rather than `debug`. No request id reaches the log, so
a line cannot be quoted back to a client (`docs/TODO.md`, HTTP surface).

## What you cannot see

No `/metrics`, no `/healthz` (`docs/TODO.md`, Metrics). What is observable is the log, in the
form `<ts> <LEVEL> <message> key=value`:

```
2026-11-25T16:56:00.276+08:00 INFO POST /auth/login status=401 duration=59.002777ms
2026-11-25T16:55:46.665+08:00 INFO server: publishing order commands kind=kafka topic=fx.orders
```

The lines worth alerting on, in the order they matter:

| Signal | What it means |
|---|---|
| `ERROR` at startup, then exit 1 | A dependency it refuses to serve without: a missing variable, an unreachable database, missing `gateway_*` views, a missing topic. Restart rather than page — the alternative is a service that answers `202` and publishes nothing. |
| `503 trading_unavailable` in the request log | The read pool could not answer, and the request line is all you get. The Postgres error behind it — a connection refusal, the role's connection limit, a `42501` from a grant that is wrong — is wrapped by `internal/repo` with its reason, but `ErrTradingDown` is answered from the mapping table and never logged, so tell them apart with `psql` as `fxts_gateway`. |
| `ERROR service: publish failed` plus `503 order_publish_failed` | The command did not reach the broker and exists nowhere. The client must not assume it was accepted, and cannot retry it with an id. |
| `WARN sweep: cannot purge expired refresh tokens` | A purge tick failed; the next tick tries again. A database that is down is already visible in the request logs, so this line matters when the request logs are fine. |
| `WARN sweep: batch cap reached, more may remain until the next tick` | More than 50 000 expired rows in one tick. The rest wait for the next tick; the number says `TOKEN_SWEEP_INTERVAL` is too long, not that anything is broken. |
| `WARN service: ADMIN_USERNAME/ADMIN_PASSWORD not set; no admin account seeded` | No admin exists. Intentional or forgotten, and nothing else distinguishes them (`docs/TODO.md`, Configuration). |
| `WARN accountctl: not provisioned yet; the command is published and the account is bound` | Trading's consumer had not reached the command inside `provisionWait` (10 s). Nothing is lost: the binding exists, so the account appears in `GET /accounts` once the consumer catches up. Lag is over there, not in this process. |
| `WARN auth: stale refresh token presented` | Someone presented a refresh token that is not the current one — a client that was logged out, or a second holder of the same token. This is the only line that says anything about a replay (`docs/TODO.md`, "Refresh-token replay detection"). |
| `429` on `POST /orders` | One user over their per-second budget on this instance: a burst of request lines and nothing naming the user or the bucket. |

The one line worth having rather than alerting on is the publish itself — topic, command id,
type, source, user and account:

```
INFO service: command published topic=… command_id=… command_type=… source=… user_id=… account_id=…
```

That is the only record a publish leaves. `command_id` is written here and nowhere else, so
"what did this user publish at 14:03?" is a log search and not a query
(`docs/TODO.md`, "Correlating a published command").

Everything deliberately absent is in `docs/TODO.md`, and the vocabulary for what is present is
`GLOSSARY.md`.
