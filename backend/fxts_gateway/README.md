# fxts_gateway

A small HTTP gateway that owns user accounts: signup, login, and a per-user
session. It speaks plain HTTP behind nginx, stores accounts in Postgres, and
issues a short-lived access token with one refresh token per user.

Nothing here is a framework. `net/http` and the standard library `http.ServeMux`
do the routing; the packages under `internal/` do the rest.

## What it does

Six account endpoints and three auth endpoints, with no path prefix:

| Endpoint                   | Needs                                   | Answers      |
| -------------------------- | --------------------------------------- | ------------ |
| `POST /users`              | nothing (public signup)                 | `201`        |
| `GET /users/me`            | access token                            | `200`        |
| `PATCH /users/me`          | access token                            | `200`        |
| `PUT /users/me/password`   | access token + current password         | `200`        |
| `DELETE /users/me`         | access token                            | `204`        |
| `POST /auth/login`         | username + password                     | `200`        |
| `POST /auth/refresh`       | refresh token                           | `200`        |
| `POST /auth/logout`        | refresh token                           | `204`        |

Every failure is the same JSON envelope, so a client can switch on a stable
code:

```json
{"error": {"code": "duplicate_email", "message": "email already taken"}}
```

`docs/API.md` lists every endpoint, status, and error code. `docs/AUTH.md`
explains the token rules. `docs/DATABASE.md` explains the schema.
`docs/TODO.md` collects what is deliberately not built yet.

## Layout

```
cmd/server/         entrypoint: config, database, routes, purge worker, shutdown
internal/handler/   HTTP surface: decode, validate, one error envelope
internal/service/   the rules, with no http types in sight
internal/repo/      Postgres: pool, schema.sql, users, refresh tokens
internal/model/     request, response, and token types
internal/config/    environment reading; secrets have no fallback
internal/logger/    text logging, request line, secret redaction
compose.yaml        Postgres for local development
```

The dependency arrow points one way: handler → service → repo. The service layer
takes the raw `Authorization` header rather than an `http.Request`, which is why
it can be tested without a server.

## Run it locally

Start the database:

```bash
podman compose up -d
```

Then point the gateway at it. `JWT_KEY` and `JWT_REFRESH_KEY` are 64 hex
characters each, and there is no default for either — the server refuses to start
without them, because a committed secret would let anyone mint an access token.

```bash
cp .env.example .env
set -a; . ./.env; set +a
go run ./cmd/server
```

`.env` is git-ignored and holds the keys plus `DATABASE_URL`. To generate a key:

```bash
openssl rand -hex 32
```

The schema is applied at startup from `internal/repo/schema.sql`, and every
statement is idempotent, so restarting against an existing database is a no-op.

A background worker also purges refresh tokens whose seven days have passed,
every `TOKEN_SWEEP_INTERVAL` (default `5m`, `0` turns it off). It deletes rows
five seconds past expiry, so it can never remove the row under a token a client
could still refresh with, and it changes nothing about verification: the token's
own `exp` claim is still the only gate.

## Test it

```bash
go test ./...
```

Handler and service tests run against in-memory fakes and need nothing. The
repository tests drive real SQL and skip unless `DATABASE_URL` is set:

```bash
DATABASE_URL="postgres://fxts:fxts@127.0.0.1:5432/fxts?sslmode=disable" go test ./internal/repo/
```

`gofmt -l .` and `go vet ./...` are both clean, and that is the whole style gate:
no linter config, no Makefile.

## Production notes

Nginx terminates TLS and forwards plain HTTP; the gateway binds `0.0.0.0:8080`
by default and never reads `X-Forwarded-*`. Rate limiting belongs in nginx, which
is the only thing that can see a client address. SIGINT and SIGTERM drain
in-flight requests for up to ten seconds, which is how podman stops a container.
