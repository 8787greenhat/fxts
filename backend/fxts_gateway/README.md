# fxts_gateway

A small HTTP gateway that owns user accounts: signup, login, and a per-user
session. It speaks plain HTTP behind nginx, stores accounts in Postgres, and
issues a short-lived access token with one refresh token per user.

It is also how a user reaches trading. `GET /accounts` and `GET /orders` read
`fxts_trading`'s database through three views, as a role that can write nothing;
`POST /orders` publishes a command to its topic and answers `202`. The gateway
never writes trading's database and never decides what money is (`docs/adr/0002`).

Two of those endpoints are websockets: `GET /ws/trades` streams a user's own order
events as trading answers them, and `GET /ws/quotes` streams every quote batch. That
is where this service first consumes from the broker rather than only publishing to it
(`docs/adr/0007`, `docs/adr/0008`).

Nothing here is a framework. `net/http` and the standard library `http.ServeMux`
do the routing; the packages under `internal/` do the rest.

## What it does

Fourteen endpoints. Five of them need a scope as well as a token, and two of them are
websockets: they upgrade and then stream, rather than answering once (`docs/API.md`).

| Endpoint                   | Needs                                   | Answers              |
| -------------------------- | --------------------------------------- | -------------------- |
| `POST /users`              | nothing (public signup)                 | `201`                |
| `GET /users/me`            | access token                            | `200`                |
| `PATCH /users/me`          | access token                            | `200`                |
| `PUT /users/me/password`   | access token + current password         | `200`                |
| `DELETE /users/me`         | access token                            | `204`, `409`         |
| `POST /auth/login`         | username + password                     | `200`                |
| `POST /auth/refresh`       | refresh token                           | `200`                |
| `POST /auth/logout`        | refresh token                           | `204`                |
| `GET /accounts`            | access token + `accounts:read`          | `200`                |
| `PUT /accounts`            | access token + `accounts:write`         | `200`, `409`         |
| `GET /orders`              | access token + `orders:read`            | `200`                |
| `POST /orders`             | access token + `orders:write`           | `202`                |
| `GET /ws/trades`           | access token + `orders:read`            | `101`, then frames   |
| `GET /ws/quotes`           | access token, no scope                  | `101`, then frames   |

There is no `POST /accounts`. A trading account is created by `cmd/accountctl`, an
operator's command, because its id has to reach `fxts_trading` on a topic and its
seed balance is a policy decision rather than a request field (`docs/adr/0001`).

The two `/ws/` endpoints are one-way: they take no inbound frame, and the token is the
`Authorization` header of the upgrade request and nowhere else. That header is not
something a browser's `WebSocket` can set, so these endpoints are for services and
clients that control their own headers, not for pages (`docs/AUTH.md`).

Every failure is the same JSON envelope, so a client can switch on a stable
code:

```json
{"error": {"code": "duplicate_email", "message": "email already taken"}}
```

A stream answers a refusal that way too — before the upgrade, as a status rather than
a `101` that then streams nothing. Once a socket exists, the failure shape is a close
code and, when there is something to say, a `status` frame (`docs/API.md`).

## Where to look

| Question                                      | Read                    |
| --------------------------------------------- | ----------------------- |
| What can I call, and what does it answer?     | `docs/API.md`           |
| How do I deploy it against existing services? | `docs/DEPLOY.md`        |
| How does it behave under real traffic?        | `docs/PRODUCTION.md`    |
| How do the tokens and scopes work?            | `docs/AUTH.md`          |
| What is stored where, and read from where?    | `docs/DATABASE.md`      |
| What is deliberately not built yet?           | `docs/TODO.md`          |
| What do the words mean?                       | `GLOSSARY.md`           |
| Why was a decision made this way?             | `docs/adr/0001…0008`    |
| What does `fxts_trading` promise?             | `../fxts_trading/docs/` |

## Layout

```
cmd/server/         entrypoint: config, two databases, broker probe, routes, two consumers, purge worker
cmd/accountctl/     provisions a trading account: binding, alias, CREATE_ACCOUNT, verify
internal/handler/   HTTP surface: decode, the field rules, one error envelope, per-user order limit, the sockets
internal/stream/    the fan-out: who sees what, each connection's bounded queue, the quote snapshot
internal/service/   what only a read can decide, with no http types in sight
internal/repo/      Postgres: two pools, schema.sql, users, refresh tokens, bindings, views
internal/broker/    publishing and consuming: Kafka/Redpanda or Pulsar, chosen by MQ_KIND
internal/model/     request, response, token, scope, command, and stream frame types
internal/config/    environment reading; secrets have no fallback
internal/logger/    text logging, request line, secret redaction
compose.yaml        this service's Postgres; the broker comes from fxts_trading
```

The dependency arrow points one way: handler → service → repo, handler → stream →
broker, and service → broker. The service layer takes the raw `Authorization` header
rather than an `http.Request`, which is why it can be tested without a server, and
`internal/broker` is the only package that knows which message system is behind
it — `MQ_KIND` picks one, exactly as `fxts_trading` does. `internal/stream` sits between
a broker handler and the socket and knows about neither: it is handed messages and
decides who sees them, which is why the fan-out is testable without a network or a
broker. Nothing about a request's shape is decided below the handler: a request that
could not have been accepted is answered before the service is called at all
(`docs/adr/0006`).

## Run it locally

The gateway needs three things: its own Postgres, `fxts_trading`'s Postgres with the
views its read-only role can see, and a broker. The broker is trading's — the gateway
publishes to whatever `fxts_trading` consumes from, so running a second one would
mean publishing commands nobody reads (`compose.yaml` explains why there is no
broker service here).

```bash
# this service's database
podman compose up -d

# trading's database and broker, from the trading repository
cd ../fxts_trading
podman compose up -d postgres
podman compose --profile kafka up -d
go run ./cmd/server            # applies trading's schema, including the gateway_* views
psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' -f scripts/readonly-role.sql
```

`scripts/readonly-role.sql` creates the `fxts_gateway` role; change its password
before running it, and use the same password in `TRADING_DATABASE_URL`.

Then start the gateway. `JWT_KEY` and `JWT_REFRESH_KEY` are 64 hex characters each,
and there is no default for either — the server refuses to start without them,
because a committed secret would let anyone mint an access token.

```bash
cd ../fxts_gateway
cp .env.example .env
openssl rand -hex 32   # twice, for the two keys
set -a; . ./.env; set +a
go run ./cmd/server
```

The server also refuses to start when it cannot reach trading's database, when the
`gateway_*` views are missing, or when `TOPIC_ORDERS`, `TOPIC_TRADES` or `TOPIC_QUOTES`
does not exist on the broker: an endpoint that answers `202`, or a socket that answers
`101`, and then delivers nothing would be worse than no endpoint. `.env.example`
documents every variable.

The schema is applied at startup from `internal/repo/schema.sql`, and every
statement is idempotent, so restarting against an existing database is a no-op.

A background worker also purges refresh tokens whose seven days have passed,
every `TOKEN_SWEEP_INTERVAL` (default `5m`, `0` turns it off). It deletes rows
five seconds past expiry, so it can never remove the row under a token a client
could still refresh with, and it changes nothing about verification: the token's
own `exp` claim is still the only gate.

The streams need a consumer, so `cmd/server` starts one per topic and reads from the
latest offset under a group name that carries this instance's id (`docs/adr/0007`).
Nothing in `fxts_trading` publishes `fx.quotes` — its `cmd/loadgen` does, at about five
batches a second — so a quote stream against an idle topic opens, answers one empty
snapshot, and then says nothing. That is the honest answer about a market nobody is
quoting, and `docs/DEPLOY.md` says how to tell it apart from a broken consumer.

## Provision an account, then trade

Nothing creates a trading account over HTTP. An operator runs:

```bash
set -a; . ./.env; set +a
go run ./cmd/accountctl -username alice -alias "Main account"
```

It checks the user, mints the account id, records the binding — refusing a duplicate
alias and an unknown user before anything is published — sends `CREATE_ACCOUNT` to
`TOPIC_ACCOUNTS`, and then watches `gateway_accounts` for ten seconds to report
whether `fxts_trading` has applied it. A `201` over HTTP could not make that
promise, which is why this is a command (`docs/adr/0001`).

After that, a client sees the account's balance and quota on `GET /accounts`, places
on `POST /orders`, and reads the result from `GET /orders` once trading has consumed
the command — or sees it arrive on `GET /ws/trades`, which is the same information
delivered instead of polled. `docs/API.md` has the curl sequence.

## Test it

```bash
go test ./...
```

Handler, service and stream tests run against in-memory fakes and need nothing. The
two stream endpoints are tested over a real socket on a real port — the upgrade, the
ping and the close frame are the parts no `ResponseRecorder` can be asked about — and
the fan-out is tested by handing it the messages a broker would have handed it. The
repository tests drive real SQL and skip unless their DSNs are set:

```bash
DATABASE_URL="postgres://fxts:fxts@127.0.0.1:5432/fxts?sslmode=disable" go test ./internal/repo/
```

`internal/repo/views_test.go` needs three, because it seeds `fxts_trading` as its
owner and reads the result back as `fxts_gateway` — including the assertion that the
read-only role cannot write:

```bash
DATABASE_URL="postgres://fxts:fxts@127.0.0.1:5432/fxts?sslmode=disable" \
TRADING_DATABASE_URL="postgres://fxts_gateway:gateway-read@127.0.0.1:5433/fxts_trading?sslmode=disable" \
TRADING_DATABASE_URL_ADMIN="postgres://fxts:fxts@127.0.0.1:5433/fxts_trading?sslmode=disable" \
  go test ./... -race
```

`TRADING_DATABASE_URL_ADMIN` is for tests only, and the gateway never reads it: a
DSN with trading's owner would give this service writes it must not have.

`gofmt -l .` and `go vet ./...` are both clean, and that is the whole style gate:
no linter config, no Makefile.

## Deploying it

`docs/DEPLOY.md` covers running this against a PostgreSQL and a broker you already
operate — two DSNs, the read-only grant on trading's views, the topics, the consumer
groups the two streams read and what the broker owes them, the whole environment, and
how to verify a deployment without a health endpoint.
`docs/PRODUCTION.md` covers how it behaves once it is serving traffic: what the
proxy owes it, including the block an upgrade needs, what is limited and where,
shutdown, and what stays invisible.
