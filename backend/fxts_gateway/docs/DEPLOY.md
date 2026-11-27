# Deploying

How to run `fxts_gateway` against a PostgreSQL server and a message queue you already
operate. `compose.yaml` is a development convenience — this service's Postgres container
and nothing else — and everything in it is replaceable. The gateway's three dependencies
all live outside this repository: a database it owns, `fxts_trading`'s database read
through its published views, and the broker `fxts_trading` consumes from. A deployment
that already runs Postgres and Kafka/Redpanda or Pulsar needs no container from either
compose file, and running two brokers is the one thing it must not do: the gateway
publishes to whatever `fxts_trading` consumes from, so a second broker means commands
nobody reads.

What is quoted below was run on 2026-11-25 against the local stack — two PostgreSQL 17
instances on 5432 and 5433, and a single-node Redpanda on 9092 with
`auto_create_topics_enabled=false` and the topics its one-shot created — and the quoted
lines are the ones that came out.

## What the process needs

| | |
|---|---|
| One binary, plus its operator's tool | `go build ./cmd/server` and `go build ./cmd/accountctl`. Both Kafka and Pulsar drivers are compiled in; `MQ_KIND` picks one at startup, so the artifact deployed to either broker is the same artifact. Both read the same environment. |
| A PostgreSQL it can write | `DATABASE_URL`, no default. It applies `internal/repo/schema.sql` on every start and owns three tables: `users`, `refresh_tokens`, `account_bindings`. |
| A PostgreSQL it can read as a role that cannot write | `TRADING_DATABASE_URL`, no default. `fxts_trading`'s database, three `gateway_*` views, one role (`docs/adr/0002`). |
| A broker it can produce to | `KAFKA_BROKERS` or `PULSAR_URL`, plus `TOPIC_ORDERS` — and `TOPIC_ACCOUNTS` for `cmd/accountctl`. Nothing is consumed: there are no groups, no offsets, and no lag of ours. |
| A clock that agrees with `fxts_trading` | The command envelope is stamped here and judged there; token `exp` and `iat` are judged here. |
| One port | `HOST:PORT`, plain HTTP, behind nginx. There is no `/healthz` and no `/metrics` (`docs/TODO.md`, Metrics), so "Verifying a deployment" is the startup log plus requests. |

With a signing key, either DSN, `MQ_KIND`, or `TOPIC_ORDERS` missing, the process exits at
startup rather than guessing. Three starts, three reasons, each exit 1:

```
2026-11-25T16:54:51.254+08:00 ERROR config: JWT_KEY is not set
2026-11-25T16:54:51.317+08:00 ERROR config: DATABASE_URL is not set
2026-11-25T16:55:16.334+08:00 ERROR config: MQ_KIND must be "kafka" or "pulsar", got "redpanda"
```

That is deliberate. A gateway that starts without a broker answers `GET /orders` correctly
and `POST /orders` with `503` forever, which is worse than a process that is not running.

Build from a pinned commit and record it in your deployment metadata: the command envelope
is `fxts_trading`'s wire contract (`../fxts_trading/docs/MESSAGES.md`), and a gateway built
from a different commit than the trading it publishes to is a contract question you will
answer from log lines.

## Pointing it at an existing PostgreSQL

### Give it a database or a schema of its own

`schema.sql` is embedded in the binary and applied at every start. Every statement is
`CREATE TABLE IF NOT EXISTS`, so it is additive: it will not reconcile a table that already
exists with a different shape, and it will never drop anything.

Its three names — `users`, `refresh_tokens`, `account_bindings` — are unqualified and
generic, and `users` in particular is what every other application in a shared database
already calls its accounts table. `IF NOT EXISTS` means the DDL finds someone else's
`users` and adds nothing; what makes the mistake visible is the unique index on
`lower(email)`, which PostgreSQL cannot build on a table that has no such column. This is
what a shared database says, from a real run:

```
2026-11-25T17:11:31.762+08:00 ERROR repo: cannot apply schema.sql: ERROR: column "email" does not exist (SQLSTATE 42703)
exit=1
```

So the rule is the one trading's deployment doc states — whatever `search_path` resolves
to must be either empty of those names or already this gateway's — and an SQLSTATE that
names someone else's table is a cheaper way to learn that than a request path that
serves it. Checking first is cheaper still:

```sql
SELECT to_regclass('users'), to_regclass('refresh_tokens'), to_regclass('account_bindings');
```

Run it through the DSN you are about to hand the process, before its first start. Three
`NULL`s is a clean database; three names is a database this gateway already owns, which is
what a restart against an existing deployment looks like:

```
 users | refresh_tokens | account_bindings
(1 row)
```

Anything else is a deployment pointed at the wrong database, and the fix is the DSN, not
the table.

**A dedicated database** — the simplest thing, and the shape `docs/DATABASE.md` assumes:

```sql
CREATE ROLE fxts_gateway_app LOGIN PASSWORD '…';
CREATE DATABASE fxts OWNER fxts_gateway_app;
```

`DATABASE_URL=postgres://fxts_gateway_app:…@db-host:5432/fxts?sslmode=require`

A role that owns the database can create tables in `public`, because on PostgreSQL 15+
`public` is owned by `pg_database_owner`. A role that does not own the database gets
`permission denied for schema public` — so for a shared database:

**A dedicated schema** — same service, on a database shared with other applications:

```sql
CREATE ROLE fxts_gateway_app LOGIN PASSWORD '…';

-- In the database the gateway will use, run as that database's owner:
CREATE SCHEMA gateway AUTHORIZATION fxts_gateway_app;
```

`CREATE SCHEMA` needs `CREATE` on the database, so either run it as the database's owner
once, or grant that `CREATE` to whoever deploys. Owning the schema is enough from then on:
it is what lets the app role create and alter its own three tables without `CREATE` on
`public` and without another application being able to alter them.

Put the schema in the DSN, because `schema.sql` does not qualify its own names — the same
`to_regclass` check above then resolves inside that schema:

```
DATABASE_URL=postgres://fxts_gateway_app:…@db-host:5432/fxts?options=-c%20search_path%3Dgateway&sslmode=require
```

URL-encode the space (`%20`) and the `=` (`%3D`), or the parameter arrives split. Note that
this is the *write* pool: the read pool's DSN carries trading's database and whatever
schema trading published its views in, not this one.

**TLS and authentication** are the DSN's business, not the service's: `sslmode`, `scheme`,
`service`, `.pgpass` and the standard `PG*` variables are read by pgx. The server side is
ordinary `pg_hba.conf` — `hostssl … scram-sha-256` is enough.

### Size the pool against the server

`DB_MAX_CONNS` is the ceiling on this service's own pool (default 10) and
`TRADING_DB_MAX_CONNS` on the read-only one (default 5). Both are per instance:

```
Postgres max_connections ≥ instances × (DB_MAX_CONNS + TRADING_DB_MAX_CONNS) + headroom
```

The read pool has a second ceiling the server cannot raise for you — the role's own
connection limit, below.

Nothing here opens a transaction: the DDL is one multi-statement `Exec`, and token rotation
is a single statement (`docs/DATABASE.md`, "Queries"). So no session state is held across
statements and the server settings that matter are the cluster-wide ones:

| Setting | What to make sure of |
|---|---|
| `statement_timeout` | Not so low that a purge batch is killed. The largest statement this service writes is a bounded `DELETE` of 1000 rows every `TOKEN_SWEEP_INTERVAL`; a paged `GET /orders` read is the other one. Nothing here sets its own deadline, so the cluster's applies. |
| `idle_in_transaction_session_timeout` | Irrelevant: there is nothing in a transaction to idle in. |
| `max_connections` | Sized as above; `DB_MAX_CONNS` is not a suggestion to the server. |

A login costs a bcrypt comparison at `DefaultCost` — 41 ms on the run quoted below — and
that is CPU, not database time, so a busy login endpoint is not a reason to raise
`DB_MAX_CONNS`.

**A connection pooler in front of Postgres needs one extra setting.** pgx prepares and
caches statements by default, which is per-session state a transaction-mode pooler does not
preserve. Either deploy straight to Postgres, use a pooler in session mode, or turn
prepared statements off in the DSN:

```
DATABASE_URL=postgres://…/fxts?default_query_exec_mode=simple_protocol&sslmode=require
```

That value is read by pgx (`cache_statement`, `cache_describe`, `describe_exec`, `exec`,
`simple_protocol`). Checked on 2026-11-25 with that DSN: the startup reached its broker probe,
which happens after `ApplySchema`, so the multi-statement DDL goes over the simple
protocol — and the read pool needs the same setting if it sits behind the same pooler.

### Grant the read on trading's database

The three views are created by `fxts_trading`'s schema at its startup, so the grant runs
after trading has started at least once against that database:

```bash
psql 'postgres://<trading-owner>@db-host:5432/fxts_trading' -f ../fxts_trading/scripts/readonly-role.sql
```

That script is idempotent and creates `fxts_gateway` with `CONNECT`, `USAGE` and `SELECT`
on `gateway_accounts`, `gateway_orders` and `gateway_closes` — no `SELECT` on `accounts`,
`orders` or `closes`, and no write privilege anywhere. That is enough because trading's
views are `WITH (security_invoker = false)`: they run as their owner, so the role needs no
grant on the base tables — which is also why those views expose exactly the columns the
gateway is allowed to see, and nothing else. Replace the script's `replace-me` password
before running it, or afterwards with `ALTER ROLE fxts_gateway WITH LOGIN PASSWORD '…'`;
`TRADING_DATABASE_URL` is what carries the real one.

The grant survives trading's restarts: trading re-applies the views with
`CREATE OR REPLACE VIEW`, and privileges belong to the view rather than to its definition.
Checked on 2026-11-25 by replacing `gateway_accounts` with its own definition and reading
it again as the role — the `SELECT` grant was still there and the count still came back.

In a dedicated-schema deployment, grant it by hand against that schema:

```sql
CREATE ROLE fxts_gateway WITH LOGIN PASSWORD '…' CONNECTION LIMIT 20;
GRANT CONNECT ON DATABASE fxts_trading TO fxts_gateway;
GRANT USAGE ON SCHEMA trading TO fxts_gateway;
GRANT SELECT ON trading.gateway_accounts, trading.gateway_orders,
                trading.gateway_closes TO fxts_gateway;
```

Verify it the way the gateway will see it — as the role, on the views, and then a base
table it must not reach:

```
$ psql 'postgres://fxts_gateway:…@127.0.0.1:5433/fxts_trading' -c 'SELECT count(*) FROM gateway_accounts'
 count
-------
   141

$ psql 'postgres://fxts_gateway:…@127.0.0.1:5433/fxts_trading' -c 'SELECT count(*) FROM orders'
ERROR:  permission denied for table orders
```

The second must fail. If it succeeds, the role has more than the read contract gives it.

```
TRADING_DATABASE_URL=postgres://fxts_gateway:…@db-host:5432/fxts_trading?sslmode=require
TRADING_DB_MAX_CONNS=5
```

**The role's `CONNECTION LIMIT 20` is the ceiling most likely to be hit first**, and it is
a grant, not a pool setting: `TRADING_DB_MAX_CONNS` cannot exceed it. Instances × that pool
ceiling must stay under 20 — four instances at the default 5 is exactly 20, and a fifth
instance is a deployment that fails only under load, because the startup `Ping` needs a
single connection. `503 trading_unavailable` is the only thing a request shows — the
Postgres error behind it is never logged — so `psql` as the role is how you tell this
ceiling apart from a wrong grant, and `docs/PRODUCTION.md` says which of the two to take.

```sql
SELECT count(*) FROM pg_stat_activity WHERE usename = 'fxts_gateway';
```

is the headroom check, and `ALTER ROLE fxts_gateway WITH CONNECTION LIMIT …` is the
bigger-grant option.

Two things the deployed process does **not** need:

- No writes anywhere in trading's database, and no `gateway_*` table standing in for a
  view: `repo.RequireViews` accepts `relkind` `v` or `m` only, so a copied table is a
  startup failure rather than a silent drift (`docs/DATABASE.md`).
- No `TRADING_DATABASE_URL_ADMIN`. That variable exists for `internal/repo/views_test.go`,
  which needs trading's owner to seed rows it then reads back as `fxts_gateway`. The
  deployed process never reads it, and putting it in a production environment file buys
  nothing while advertising a DSN that could write.

## Pointing it at an existing Kafka or Redpanda

The gateway produces and consumes: order commands and account provisioning go out, and
the two live streams read `fx.trades` and `fx.quotes` back (`docs/adr/0007`). Four topics
matter, and all four belong to trading's contract
(`../fxts_trading/docs/MESSAGES.md`):

| Topic | Variable | Partitions | Who consumes it |
|---|---|---|---|
| `fx.orders` | `TOPIC_ORDERS` | 6 | `fxts_trading`, shared group |
| `fx.accounts` | `TOPIC_ACCOUNTS` | 6 | `fxts_trading`, shared group |
| `fx.trades` | `TOPIC_TRADES` | 6 | this gateway, one group **per instance** (`docs/adr/0007`) |
| `fx.quotes` | `TOPIC_QUOTES` | 1 | this gateway and `fxts_trading`, each per instance |

Names are configurable, so an existing cluster can use its own naming; trading must be
configured with the same names, because it consumes the two command topics and its own
`cmd/loadgen` is what produces `fx.quotes` (`../fxts_trading/docs/MESSAGES.md`).

**Create the topics yourself, with trading's counts, and turn auto-creation off.** The
Kafka client is built without `kgo.AllowAutoTopicCreation()`, so a missing topic is a
startup error that names it instead of a topic created at the cluster default — which for
a command topic means one partition, silently capping how commands spread:

```bash
rpk cluster config set auto_create_topics_enabled false
rpk topic create fx.orders fx.accounts fx.trades --partitions 6 --replication-factor 3
rpk topic create fx.quotes --partitions 1 --replication-factor 3
```

Verified on 2026-11-25 against a cluster with auto-creation disabled, pointing
`TOPIC_ORDERS` at a name that did not exist:

```
2026-11-25T16:56:18.808+08:00 ERROR broker: topic does not exist: "fx.nope"; create it with the partition count fxts_trading was deployed with
exit=1
```

The probe is a metadata request, so a topic that exists but has no partitions is also a
failure rather than a publish that never lands.

**Ask for a replication factor.** `Publish` waits for the broker's ack (`ProduceSync`),
which is what makes a `202` mean something to the caller — but "the leader acked it" is not
"it survived a leader loss". At replication factor 1, losing that leader loses a command a
client was told was accepted, and trading's deduplication can only make a duplicate
harmless: it cannot invent a command that never arrived (`docs/adr/0003`). Retention on the
command topics has to outlast trading's consumer lag, since offsets there are committed
only after trading's write committed.

**The partition count is part of the partitioner.** Both this service and `fxts_trading`
hash the message key — the account id — with FNV-32a and take the remainder of the
partition count, reproduced rather than negotiated so a key's partition is the same
whichever client produced it. Two deployment consequences:

- Growing a command topic's partitions re-maps every key, so an account's commands can
  then land on two partitions and one account's order spread moves between workers. Do it
  as a coordinated change with trading, or not at all.
- Do not assume Kafka's default murmur2 partitioner. A third producer using it would
  spread the same keys differently from both of these.

**TLS and credentials are not configured.** `newKafka` sets seed brokers, the partitioner
and `DisableIdempotentWrite()` and nothing else — no SASL, no `ssl://`, no token. Idempotent
writes being off is deliberate: a retried publish can reach the broker twice and trading
answers the duplicate from its primary key rather than double-executing. The transport has
to be protected where it runs — a private network, a VPC, or a TLS-terminating proxy in
front of the broker.

**A broker that is not reachable stops the process**, with the reason:

```
2026-11-25T16:55:16.221+08:00 ERROR server: cannot check whether topic "fx.orders" exists: broker: metadata request for fx.orders: unable to dial: dial tcp 127.0.0.1:9092: connect: connection refused
exit=1
```

A crash loop here is the correct behaviour, and it is the reason an orchestrator should
restart rather than page on a startup failure: the alternative is a service answering `202`
while publishing nothing. During a request, a publish failure answers
`503 order_publish_failed` and nothing is retried or stored: the command exists nowhere
(`docs/adr/0003`), and the client has no id to retry it with (`GLOSSARY.md`, "Command id").

## Pointing it at an existing Pulsar

`MQ_KIND=pulsar` with `PULSAR_URL=pulsar://broker:6650`. Topic names go to the client
verbatim, so the tenant and namespace are part of what you configure, and trading has to be
configured with the same names:

```
TOPIC_ORDERS=persistent://fx/trading/fx.orders
TOPIC_ACCOUNTS=persistent://fx/trading/fx.accounts
```

**Auto-creation must be off, or the startup check means nothing.** The Go client exposes no
`TopicExists`, so the probe opens a producer and reads `TopicNotFound` as "missing"
(`internal/broker/pulsar.go`). A broker with `allowAutoTopicCreation=true` answers that as
"exists" for any name: the check passes and the broker creates the topic at its default
type, which is `non-partitioned` — and a partitioned topic's count cannot be changed after
it exists, so the quiet outcome is a topic that can never be widened. Per-account ordering
does not depend on the partition count (`Key_Shared` dispatches on the message key at the
consumer, as `../fxts_trading/docs/DEPLOYING.md` explains), but the spread across brokers
does. Create everything partitioned first, then disable auto-creation:

```bash
pulsar-admin --admin-url http://broker:8080 tenants create fx
pulsar-admin --admin-url http://broker:8080 namespaces create fx/trading
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.orders -p 6
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.accounts -p 6
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.trades -p 6
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.quotes -p 1
pulsar-admin --admin-url http://broker:8080 namespaces set-auto-topic-creation \
  --disable fx/trading
```

The namespace's other policy is the one this service can be hurt by: a namespace with
`delete_when_no_subscriptions` removes a command topic that `fxts_trading` has not
subscribed to yet — before trading has started, or after it has been stopped for long
enough. That is a startup failure naming the topic rather than an outage, and trading's
`DEPLOYING.md` is where the two policies and their measurements are argued.

**Producers are cached per topic for the life of the process**, built on first use. The
client closes a producer whose topic the broker reports gone, and the gateway drops its
cached handle so the next publish builds a fresh one — so recreating a topic the broker
deleted is enough, without restarting anything.

**A full producer queue waits instead of dropping** (`MaxPendingMessages` 1000, 1 ms and
100-message batching, `DisableBlockIfQueueFull: false`): the caller is an HTTP request that
has not answered yet, and waiting beats losing a command a client is waiting on.
`SendTimeout` is 5 seconds, so a broker that stops answering shows up as
`503 order_publish_failed` after up to five seconds rather than as a hung request.

The Pulsar client is built with no `Authentication` and no TLS, exactly as trading's is:
same rule as the Kafka section, protect the transport where it runs.

## Consuming the two live streams

`GET /ws/trades` and `GET /ws/quotes` are the first place this service reads from the
broker instead of only writing to it. `cmd/server` starts one consumer per topic, from the
same `MQ_KIND` and the same endpoint as the producer — a deployment cannot publish to
Kafka and consume from Pulsar — and refuses to start if either topic is missing.

**The group names are per instance, and that is the whole fan-out.** `GROUP_TRADES` and
`GROUP_QUOTES` default to `fxts-gateway-<stream>-<INSTANCE_ID>`, with `INSTANCE_ID`
defaulting to the hostname and to `0` when the hostname is not usable. Every instance must
receive every message, because a trade stream is filtered by ownership afterwards: an
instance holding half the topic can only ever stream half of a user's events. Pulsar has no
broadcast subscription, so a distinct subscription name per instance is the mechanism, and
Kafka gets the same shape from a distinct group per instance (`docs/adr/0007`).

Two consequences of that naming:

- A group name in trading's namespace is refused at startup — joining `fxts-trading-quotes-…`
  would consume *trading's* messages and stream a partial feed while looking healthy:

  ```
  2026-11-27T13:02:37.904+08:00 ERROR config: GROUP_TRADES must not start with "fxts-trading-": that namespace belongs to fxts_trading's own consumers, and joining it consumes their messages
  ```

- Every retired instance leaves a subscription behind on Pulsar. `pulsar-admin topics
  unsubscribe <subscription> persistent://fx/trading/fx.trades` is an operator's job after
  an instance is gone for good: the alternative is a cursor and a backlog on a topic
  nobody reads, which is how a retention policy looks effective while it is not.

**Both topics start from the latest offset, and nothing is committed.** A gateway that
started from the earliest offset would replay a whole retention window into sockets that
have no use for it — a quote batch from an hour ago is not a price, and an order event from
yesterday is already in `GET /orders` (`docs/adr/0008`). On the way out:

| Driver | Offsets | What the broker sees |
|---|---|---|
| Kafka | never committed (`DisableAutoCommit`, and `Commit` is a no-op) | a group that stores nothing, so there are no offsets to describe and no lag to read |
| Pulsar | acknowledged after the frame is queued | a real cursor, whose backlog is worth watching |

So Kafka's two groups are not a lag you can monitor, and Pulsar's are. That asymmetry is
the price of "live only": neither driver is asked to remember anything for us.

**Retention still has a floor, and it belongs to trading.** `fx.trades` and `fx.quotes` are
retained for trading's consumers and for whoever is debugging, not for a reconnect: a
gateway that was down for ten minutes misses those ten minutes however long the topic is
kept, because there is nothing to read them from (`docs/adr/0008`). Keep retention past
trading's worst lag plus the window you want to be able to read by hand.

**A consumer that dies does not take the sockets with it.** The process goes back to the
broker with a backoff from 250 ms to 10 s, and each open connection is told, once per
outage:

```
WARN stream: stopped reading, going back to the broker stream=quotes error=… retry_in=250ms
WARN stream: cannot start reading stream=quotes error=…
INFO stream: reading stream=quotes
```

Between the first two lines a caller gets `{"type":"status","reason":"stream_paused"}` and
then `stream_resumed`, with the gap in between unrecoverable. Closing the sockets instead
would make a caller re-authenticate and re-choose its accounts for an outage lasting one
retry (`docs/adr/0007`).

Verified on 2026-11-27 against the local stack — PostgreSQL on 5432 and 5433, Redpanda on
9092, `INSTANCE_ID` left unset so the hostname is the instance. The two startup lines that
name this instance's groups are in "Verifying a deployment" above, and these two are what
follows them:

```
2026-11-27T13:03:24.823+08:00 INFO stream: reading stream=trades
2026-11-27T13:03:24.823+08:00 INFO stream: reading stream=quotes
```

They are the only proof that the streams have a broker at all: an absent one is a startup
failure, and a consumer that stops later is a `WARN` rather than an exit.

A missing stream topic is fatal in the same words as a missing command topic:

```
2026-11-27T13:02:37.805+08:00 ERROR broker: topic does not exist: "fx.nope"; create it with the partition count fxts_trading was deployed with
2026-11-27T13:02:37.858+08:00 ERROR config: TOPIC_TRADES is not set
```

**An idle quote topic is not a broken consumer.** Nothing in `fxts_trading` produces
`fx.quotes` except its `cmd/loadgen`, so on a deployment with no generator a quote stream
opens, answers one snapshot with an empty `quotes` array, and then says nothing forever. The
startup lines above are what tells those two apart: `stream: reading stream=quotes` plus an
empty snapshot is an idle topic, and `stream: cannot start reading` is the broker.

## How many instances

The process is stateless: no leader election, no coordination, nothing to route, and
nothing in it that a second instance has to know about the first. Two things are per
instance rather than per deployment, and both are worth knowing before scaling:

- **The order limit.** `ORDER_RATE_PER_USER_PER_SEC` is an in-memory token bucket held by
  `internal/handler`, so N instances let one user publish N × the ceiling. `docs/TODO.md`
  has the shared-counter option and why it is not built.
- **The refresh-token purge.** Every instance sweeps every `TOKEN_SWEEP_INTERVAL`. One row
  per user makes the duplicate work trivial and the delete is idempotent, but N instances
  means N sweeps a tick; `TOKEN_SWEEP_INTERVAL=0` on all but one is the quiet option, and it
  says so out loud at startup —
  `server: refresh-token sweep disabled, TOKEN_SWEEP_INTERVAL=0` — which is the honest way to
  record that a process does not sweep.

- **The stream ceilings.** `WS_MAX_CONNECTIONS` and `WS_TRADES_MAX_PER_USER` are held in
  this process's memory, so N instances allow N × `WS_TRADES_MAX_PER_USER` trade streams for
  one user. They are memory ceilings, not politeness: every connection is a goroutine pair
  and a queue of up to `WS_SEND_QUEUE_MAX` frames.
- **The consumer group names.** `INSTANCE_ID` has to be unique per process, not per host
  (`docs/adr/0007`). Two instances that resolve the same name read as one consumer, and each
  then streams part of the topic while looking healthy. A rolling deploy that overlaps an
  old and a new instance on one host is exactly that situation, so give each process its own
  `INSTANCE_ID` rather than relying on the hostname.

Add the connection ceilings from the Postgres section:
`instances × (DB_MAX_CONNS + TRADING_DB_MAX_CONNS)` against `max_connections`, and
`instances × TRADING_DB_MAX_CONNS` against the read role's 20.

A restart is not an event for the request path — SIGINT and SIGTERM drain in-flight
requests for ten seconds, and the purge finishes the batch already running before the pools
close — but drain does not make a rolling deploy lossless. A request cut off mid-publish may
or may not have reached the broker, and the client has no id with which to ask
(`docs/adr/0003`). Roll when order traffic is low rather than claiming the swap is free.

## The whole environment

Everything the process reads. Nothing guessable has a default; everything tunable does.
`.env.example` is the same list with local values in it, plus one variable a deployment
should not have — `TRADING_DATABASE_URL_ADMIN`, under the read grant.

| ---                                 | ---                                 | ---                                                                                                                                                                                                                     |
| ----------------------------------- | ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `JWT_KEY`                           | —                                   | Hex, signs access tokens. Fatal if unset, under 64 characters, or not hex — and only the **first 64 characters** are used, so a 96-character secret is not the secret you think you deployed.                           |
| `JWT_REFRESH_KEY`                   | —                                   | Same rule, signs refresh tokens. Keys are per token type so an access token cannot verify as a refresh token — nothing checks that the two differ, so keep them distinct deliberately.                                  |
| `DATABASE_URL`                      | —                                   | libpq-style DSN; TLS, pooler and exec-mode options go here.                                                                                                                                                             |
| `DB_MAX_CONNS`                      | 10                                  | Pool ceiling on this service's own database, per instance.                                                                                                                                                              |
| `HOST` / `PORT`                     | `0.0.0.0` / `8080`                  | Bind address. nginx terminates TLS and proxies to this.                                                                                                                                                                 |
| `TOKEN_SWEEP_INTERVAL`              | 5m                                  | How often expired refresh tokens are purged. A Go duration; `0` turns the purge off and logs a warning.                                                                                                                 |
| `ADMIN_USERNAME` / `ADMIN_PASSWORD` | —                                   | Optional seed pair, used only when no admin exists yet. Both must be set; a malformed pair fails the deploy in that case and an existing admin makes the pair a no-op whatever it says (`docs/TODO.md`, Configuration). |
| `LOG_LEVEL`                         | `info`                              | `debug`, `info`, `warn`, `error`, anything else being `info`. `debug` dumps request bodies with credential and token fields redacted.                                                                                   |
| `TRADING_DATABASE_URL`              | —                                   | `fxts_trading`'s database, as the read-only role. TLS options here too.                                                                                                                                                 |
| `TRADING_DB_MAX_CONNS`              | 5                                   | Ceiling on that pool, per instance. The role's own limit of 20 bounds it further.                                                                                                                                       |
| `MQ_KIND`                           | —                                   | `kafka` or `pulsar`. Fatal if unset or misspelled; the server and `cmd/accountctl` both require it.                                                                                                                     |
| `KAFKA_BROKERS`                     | —                                   | Comma-separated seed brokers. The client refreshes metadata itself, so seeds are only how it finds the cluster.                                                                                                         |
| `PULSAR_URL`                        | —                                   | Pulsar service URL, when `MQ_KIND=pulsar`.                                                                                                                                                                              |
| `TOPIC_ORDERS`                      | —                                   | What `POST /orders` publishes to. No default: guessing a name publishes into a topic nobody reads. Required by the server.                                                                                              |
| `TOPIC_ACCOUNTS`                    | —                                   | What `cmd/accountctl` publishes to. Required by it, and it does not care about `TOPIC_ORDERS`.                                                                                                                          |
| `ORDER_RATE_PER_USER_PER_SEC`       | 5                                   | Per-user ceiling on `POST /orders`, per instance. `0` refuses every order command — a deployment that means to stop them.                                                                                               |
| `TOPIC_TRADES`                      | —                                   | What `GET /ws/trades` reads. No default, and required by the server: a socket that answers `101` and then delivers nothing is worse than no socket.                                                                     |
| `TOPIC_QUOTES`                      | —                                   | What `GET /ws/quotes` reads, same rule. Nothing in `fxts_trading` produces it except `cmd/loadgen`, so an idle topic is a normal deployment rather than a broken consumer.                                              |
| `INSTANCE_ID`                       | hostname, else `0`                  | Names this instance's consumer groups. Unique per **process**, not per host: two instances that resolve one name split the topic between them (`docs/adr/0007`).                                                        |
| `GROUP_TRADES`                      | `fxts-gateway-trades-<INSTANCE_ID>` | Group or subscription for `fx.trades`. Set it only to match a name the broker already has; `fxts-trading-…` is refused at startup.                                                                                      |
| `GROUP_QUOTES`                      | `fxts-gateway-quotes-<INSTANCE_ID>` | Same for `fx.quotes`. A Pulsar subscription left by a retired instance is unsubscribed by hand.                                                                                                                         |
| `WS_MAX_CONNECTIONS`                | 1000                                | Open streams on this instance; above it an upgrade answers `503 stream_limit`. A memory ceiling, since each socket is a goroutine pair and a queue.                                                                     |
| `WS_TRADES_MAX_PER_USER`            | 4                                   | Trade streams one user may hold here; above it, `429 too_many_streams`. Per instance, so N instances allow N times this.                                                                                                |
| `WS_SEND_QUEUE_MAX`                 | 256                                 | Frames that may wait behind one slow socket before the oldest is dropped. The consumer never blocks on a socket.                                                                                                        |
| `WS_PING_INTERVAL`                  | 30s                                 | How often each socket is probed. A peer that never pongs is closed. Must be positive: no value means "never probe".                                                                                                     |
| `WS_QUOTE_MAX_AGE`                  | 1s                                  | How old a price may be and still appear in the snapshot a new quote stream gets. Older symbols are left out, not shown.                                                                                                 |
| `WS_QUOTE_MAX_SKEW`                 | 5s                                  | How far ahead of this process a quote batch may be stamped. Beyond it the batch is neither broadcast nor kept — that is a producer's clock, not a price.                                                                |

Configuration comes from the process environment and nothing else: the binary never opens
`.env`, and `compose.yaml` does not either — that file is a convenience for the shell, and
the documented way to use it is `set -a; . ./.env; set +a` (`README.md`, `docs/API.md`).
Sourcing it *overwrites* whatever was exported in that shell, so an exported variable only
wins if you do not source the file. Under systemd, use `EnvironmentFile` and keep the two
apart.

## Clocks are part of the deployment

Every command this service publishes carries a nanosecond timestamp from this process's
clock, and `fxts_trading` refuses one older than `CMD_MAX_AGE` (30 s) or stamped more than
`CMD_MAX_SKEW` (5 s) ahead. So NTP or chrony on this host, as on trading's hosts. What a
host that is 30 seconds behind looks like from here: every `POST /orders` answers `202
pending`, the client polls `GET /orders`, and the order never appears — because trading
rejected the command as stale. Nothing here counts those rejections; trading's
`fxts_rejections_total{code="STALE_COMMAND"}` is the only place the failure is visible
(`../fxts_trading/docs/DEPLOYING.md`).

The gateway's own token checks use the same clock: `exp` and `iat` with a one-second
leeway, and the refresh purge compares against the clock that wrote `expires_at` — never
Postgres's. A host ahead of its clients answers `401 token_expired` on tokens it just
issued; a host behind lets a token outlive its `exp` by the difference plus that leeway.

## Running it under systemd

```ini
[Unit]
Description=fxts gateway
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=fxts-gateway
EnvironmentFile=/etc/fxts/gateway.env
ExecStart=/usr/local/bin/gateway
Restart=always
RestartSec=2s
TimeoutStopSec=15s
MemoryMax=1G

[Install]
WantedBy=multi-user.target
```

`TimeoutStopSec` above the ten-second drain, so the process is not killed while a request is
still answering or a purge batch is still running. Keep the environment file 0600 and owned
by the service user: it holds both signing keys, and `docs/PRODUCTION.md` says what those
keys are worth to anyone who reads them.

Keep `HOST` on an interface only nginx can reach. The gateway never reads `X-Forwarded-*`,
so nothing can spoof its way into a decision here — but that also means nothing here can
tell a real client address, which is why the edge rules in `docs/PRODUCTION.md` are nginx's
job.

## Verifying a deployment

There is no `/healthz` and no `/metrics` (`docs/TODO.md`, Metrics), so the checks are the
startup log and the API, in this order — each one covering something the previous one cannot.

1. **The startup log.** Everything the process refuses to serve without is checked before it
   listens: both pools pinged, trading's three views present as views rather than tables, and
   all four topics present on the cluster — the two it publishes to and the two it reads. Real
   output from a run against PostgreSQL on 5432 and 5433 and Redpanda on 9092:

   ```
   2026-11-27T13:03:24.807+08:00 INFO config: JWT_KEY loaded
   2026-11-27T13:03:24.807+08:00 INFO config: JWT_REFRESH_KEY loaded
   2026-11-27T13:03:24.822+08:00 WARN service: ADMIN_USERNAME/ADMIN_PASSWORD not set; no admin account seeded
   2026-11-27T13:03:24.822+08:00 INFO server: publishing order commands kind=kafka topic=fx.orders
   2026-11-27T13:03:24.822+08:00 INFO server: streaming trade events kind=kafka topic=fx.trades group=fxts-gateway-trades-omarchy max_connections=1000 trades_per_user=4 send_queue=256 ping=30s
   2026-11-27T13:03:24.822+08:00 INFO server: streaming quote batches kind=kafka topic=fx.quotes group=fxts-gateway-quotes-omarchy quote_max_age=1s
   2026-11-27T13:03:24.822+08:00 INFO server: sweeping expired refresh tokens interval=5m0s
   2026-11-27T13:03:24.822+08:00 INFO server: listening addr=127.0.0.1:18080
   2026-11-27T13:03:24.823+08:00 INFO stream: reading stream=trades
   2026-11-27T13:03:24.823+08:00 INFO stream: reading stream=quotes
   ```

   The two `streaming` lines name the group this instance reads under, which is the only place
   that answer is written down (`docs/adr/0007`); the two `reading` lines come after
   `listening` because a stream is a goroutine rather than a gate, and they are what says the
   topics have a broker at all.

   That `WARN` is the true state of a deployment that set neither pair, and it is the one
   startup line not to ignore (`docs/TODO.md`, Configuration). Failure modes are exit 1 with
   the reason, quoted above: an unset variable, an unreachable database, missing views, a
   missing topic.

   ```
   2026-11-25T16:55:16.286+08:00 ERROR repo: fxts_trading's database has no view gateway_accounts, gateway_orders, gateway_closes; start fxts_trading once and run its scripts/readonly-role.sql
   ```

2. **An unauthenticated request answers the envelope**, which proves the HTTP layer and the
   error shape without touching a database:

   ```
   $ curl -i http://127.0.0.1:18080/users/me
   HTTP/1.1 401 Unauthorized
   Content-Type: application/json

   {"error":{"code":"missing_authorization","message":"Authorization: Bearer <token> is required"}}
   ```

   A wrong method answers `405 method_not_allowed` with the same body and the mux's `Allow`
   header intact — the check that nginx and this service agree on the routing tree.

3. **A login with wrong credentials** answers `invalid_credentials` and spends a bcrypt
   comparison (`duration=41.5ms` in the run above, and the same cost for an unknown
   username, deliberately, so timing does not list accounts). It reaches the write pool and
   the `users` read: repeat it when you suspect the pool rather than the password.

   ```
   {"error":{"code":"invalid_credentials","message":"username or password is incorrect"}}
   ```

4. **A real token, then `GET /accounts`.** Signup answers `201` with the user and **no
   tokens**, so get the token from `POST /auth/login` (or from the seeded admin), then call
   with it. `200` and an empty list means the read pool, the three views and the ownership
   filter all worked — this is the one check that reaches trading's database:

   ```
   {"items":[]}
   ```

   `GET /orders` is the same shape with a cursor: `{"items":[],"next_cursor":null}`. A
   `503 trading_unavailable` is trading's database, not the caller.

5. **Publish through it.** `cmd/accountctl` mints an account id, records the binding,
   publishes `CREATE_ACCOUNT`, and then watches `gateway_accounts` for ten seconds to report
   whether trading applied it — the publish path plus trading's consumer, reported rather
   than assumed (`docs/adr/0001`). Then `POST /orders` answers `202` with the gateway's own
   order id and `{"status":"pending"}`, and `GET /orders` shows the order once trading has
   consumed the command. There is no `command_id` in that body to retry with (`docs/adr/0003`),
   so what trading did with the command is not in the response either way; `GET /ws/trades` is
   how to see it while it happens, which the next step does. `docs/API.md` has the curl
   sequence.

6. **Open both streams**, because the checks above cannot reach them: they need a client that
   speaks websocket frames, and nothing in this repository is one. What a refusal looks like
   from curl is in `docs/API.md`; what an accepted one looks like is here:

   ```
   frame {"type":"trade_event","account_id":"01a21b5e-545c-7f6c-8955-2b88383c5686","command_type":"place_order","timestamp":"2026-11-27T05:00:25.39970822Z","status":"ok","data":{"order_id":"01a21b60-4ba5-7a3f-b623-b1e12b964f95","symbol":"EURUSD","side":"buy","amount":1000,"order_quote":"1.2002400000","margin":"120.0240000000"}}
   ```

   ```
   frame {"type":"quote_batch","timestamp":"2026-11-27T05:01:18.546623688Z","quotes":[{"symbol":"EURUSD","ask":"1.20024","bid":"1.19976"},{"symbol":"GBPUSD","ask":"2.23879","bid":"2.23789"},{"symbol":"USDJPY","ask":"3.26534","bid":"3.26404"},{"symbol":"AUDUSD","ask":"2.20762","bid":"2.20674"},{"symbol":"USDCAD","ask":"1.35199","bid":"1.35144"},{"symbol":"NZDUSD","ask":"2.76042","bid":"2.75932"},{"symbol":"USDCHF","ask":"2.41741","bid":"2.41644"},{"symbol":"EURGBP","ask":"1.76750","bid":"1.76680"}]}
   ```

   Both are from the same local run. The batch holds eight symbols because that is what
   `cmd/loadgen` produces; the `quote_snapshot` frame that comes first holds whatever this
   process has seen for each symbol within `WS_QUOTE_MAX_AGE`, which at the default 1s means
   the batch from the last second — so a snapshot with eight entries says the producer is
   running, and an empty one on an idle topic says the same thing about nobody publishing.

   Four things this proves that no request check does: the token reached the upgrade through
   whatever is in front of the gateway, the consumer is reading the topic the startup line
   named, the fan-out shows this user's events and nobody else's, and `fx.quotes` is being
   produced by something rather than sitting empty. An empty `quotes` array on the snapshot
   frame is the last case and not a broken consumer, and the startup lines say which
   (`docs/adr/0007`).

   A deployment where step 5 publishes an order and this step shows nothing has a working HTTP
   path and a broken consumer, and `GET /orders` cannot tell those apart.

7. **Check the grant and the topics by eye**, since neither is visible from a request:
   the read role must be refused a base table (the pair of `psql` calls above), and
   `rpk topic list --brokers …` should show `fx.orders`, `fx.accounts` and `fx.trades` at 6
   partitions and `fx.quotes` at 1.

8. **Check the read role's headroom before load**, with the `pg_stat_activity` query above.
   Startup needs one connection; load needs `TRADING_DB_MAX_CONNS` per instance.

There is no load generator in this repository. `../fxts_trading/cmd/loadgen` publishes
straight to the topics — which exercises trading and bypasses this service's per-user
limit, nginx, and the publish path entirely, so it is not a way to test `POST /orders`.
It is, however, the only thing that feeds `fx.quotes`: without it running, a quote stream
opens and says nothing forever (`docs/adr/0007`).

## What deployment cannot fix

- **No metrics and no health endpoint.** Publish failures, rate-limit refusals and trading
  read latency are log lines only (`docs/TODO.md`, Metrics).
- **No TLS or credentials on either broker client** — Kafka or Pulsar, same answer. The
  network is the only thing protecting the topic.
- **No migrations.** `schema.sql` is additive, so a column change is a database recreate,
  not an upgrade (`docs/TODO.md`, Migrations). A deployment plan that assumes an in-place
  schema change is a plan that fails on the first one.
- **No key rotation.** Tokens carry no `kid`, so changing `JWT_KEY` invalidates every access
  token issued in the last 15 minutes, and changing `JWT_REFRESH_KEY` logs out every user who
  logged in within the last 7 days. Deploying either key is a user-visible event; plan it as
  one, or build the key set first (`docs/TODO.md`, Key rotation).
- **No read or write timeouts.** `http.Server` sets a 10-second `ReadHeaderTimeout`;
  `ReadTimeout` and `WriteTimeout` are unset, so bodies are capped at 1 MiB but connections
  are not (`docs/TODO.md`, Request and write timeouts). Until that is fixed, those timeouts
  have to be nginx's — and when they are set here, they must spare `/ws/`: a `WriteTimeout`
  ends a stream mid-broadcast and a `ReadTimeout` ends it between frames.
- **A stream answers "what just happened", not "what happened an hour ago".** `GET /ws/trades`
  now carries trading's rejections, so a rejected order and an unconsumed one are no longer the
  same answer while a caller is watching. They are still the same answer after the socket
  closes: nothing stores the outcome, so an order from an hour ago is only what `GET /orders`
  says (`docs/TODO.md`, "What happened to an order", `docs/adr/0008`). No deployment step can
  tell you which one a client is complaining about once its stream has gone.

For how the process behaves once it is serving real traffic — the edge, what is limited and
where, shutdown, the read pool's ceiling, secrets — see `docs/PRODUCTION.md`.
