# fxts_trading

A trading service that consumes commands from a message broker, applies them to
Postgres, and publishes the outcome of every command. It is built for thousands of
commands per second across several machines, with both Kafka and Pulsar compiled
into the same binary and `MQ_KIND` choosing one at startup.

Nothing here is a framework. `pgx`, one broker seam, and the standard library do the
work; the packages under `internal/` do the rest.

## What it does

| Topic          | Direction | Contents                                     |
| -------------- | --------- | -------------------------------------------- |
| `fx.orders`    | consumes  | `PLACE_ORDER`, `CLOSE_ORDER`, `FORCE_CLOSE`  |
| `fx.accounts`  | consumes  | `CREATE_ACCOUNT`, `UPDATE_BALANCE`, `DELETE_ACCOUNT` |
| `fx.quotes`    | consumes  | price batches: `bid`/`ask` per symbol        |
| `fx.trades`    | produces  | one status event per command, OK or refused  |
| `<topic>.dlq`  | produces  | messages we cannot parse or do not recognize |

Every command carries a caller-supplied UUIDv7 id, and those ids are the primary
keys. That is the whole idempotency mechanism: a redelivered command re-runs and
the database says "already done" instead of trading twice.
`docs/adr/0001-at-least-once-with-natural-key-idempotency.md`.

Each command is answered on `fx.trades` once per delivery — a redelivered command is
answered again, with identical numbers, so consumers dedupe on `command_id`:

```json
{
  "schema_version": 1,
  "command_id": "0198…",
  "command_type": "PLACE_ORDER",
  "source": "USER",
  "account_id": "0198…",
  "timestamp": 1750000000000000000,
  "status": "OK",
  "data": { "order_id": "0198…", "symbol": "EURUSD", "side": "BUY", "amount": 10,
            "order_quote": "1.0851200000", "margin": "1.0851200000" }
}
```

Money on the wire is a string with exactly 10 decimals, never a JSON number. A refusal
is the same envelope with `status: "REJECTED"` and an `error_code`.
`docs/MESSAGES.md` is the wire contract; `docs/DATABASE.md` the schema; `GLOSSARY.md`
the words this service uses for its money; `ARCHITECTURE.md` the shape of the system
and why it is that shape.

## Layout

```
cmd/tradingd/       entrypoint: config, database, broker choice, engines, shutdown
cmd/loadgen/        fixed-rate generator + fx.trades round-trip percentiles
internal/broker/    the transport seam — Kafka and Pulsar implementations
internal/exec/      the batch engine: validate, price, apply, drain, publish, ack
internal/repo/      Postgres: pool, schema.sql, batch applies, one-at-a-time apply
internal/model/     the wire contract: envelopes, payloads, quotes, events
internal/quote/     the price snapshot every worker reads
internal/state/     the account pre-check cache
internal/metrics/   what a batch looked like and why commands were refused
internal/config/    environment reading; nothing guessable has a default
internal/logger/    text logging, same shape as fxts_gateway
internal/debug/     /healthz, /metrics, /debug/pprof
docs/adr/           the decisions, and why
```

The dependency arrow points one way: `cmd` → `exec` → `repo`. `exec` never imports
`repo`; it talks to an `Applier` interface, which is what lets the whole engine be
tested without a database.

## Four things worth knowing before reading the code

**Delivery is at-least-once, and the ids absorb the duplicates.** Offsets are
committed after the transaction commits, so a crash between the two replays the
batch. Replays are answered from the row that already exists.

**Postgres is the serialization point.** `quota >= margin`, "this order is OPEN",
and "this position has not been closed" are all re-checked by PostgreSQL after it
holds the row lock. In-memory state is an optimistic pre-check that can only refuse
something the database would have allowed. Batching is an optimization, never a
semantic: a rolled-back batch is replayed one command at a time, in arrival order.

**Quotes fan out as broadcast.** Every instance consumes the whole quotes topic —
Kafka through a per-instance consumer group, Pulsar through a per-instance
subscription name — because a close must be priced from a price this process saw.

**Money is fixed-point.** `shopspring/decimal` in Go, `numeric(38,10)` in
Postgres, decimal strings on the wire. No float64 anywhere near a balance: batched
`quota -= margin` over thousands of orders drifts on a binary float.

## Run it locally

The stack runs on podman:

```bash
podman compose --profile kafka up -d      # postgres + redpanda + topics
cp .env.example .env
set -a; . ./.env; set +a                  # podman reads .env itself; Go does not
go run ./cmd/tradingd
```

`config` reads the process environment and nothing else, on purpose — the same
convention `fxts_gateway` uses. An exported variable beats a `.env` file, so a partial
`.env` left in the directory cannot silently win. Without `MQ_KIND`, the broker
endpoint or `DATABASE_URL` the process exits at startup rather than guessing.

For Pulsar, `podman compose --profile pulsar up -d` and `MQ_KIND=pulsar`
(`PULSAR_URL=pulsar://127.0.0.1:6650`). Only one broker profile at a time.

Then drive it:

```bash
go run ./cmd/loadgen -rate 2000 -duration 30s -accounts 1000
```

which prints the rate it actually published, round-trip percentiles from publish to
`fx.trades`, the rejection breakdown by code, and how much of what it sent was
answered. Publishing runs from a pool of workers (`-workers`, default 4) so the
generator's ticker stays the clock; if it cannot publish what it issued, the report
says so rather than reporting the rate it intended. Each account belongs to exactly
one worker, so a close never leaves before the place it names — a generator that
reorders its own workload measures its own queue, not the service.

The SLO is p99 ≤ 50ms at 2 000 commands per second, measured on a separate machine —
a laptop running broker, database and generator in containers measures podman, not
the service. Measuring on this machine is still worth doing, but only against a clean
state: one instance, and topics holding nothing from an earlier run.

```bash
scripts/measure.sh            # reset, verify-ready, run, snapshot metrics, check the ledger
DURATION=3s scripts/measure.sh quick 200 20 4 4   # one short run: name rate accounts symbols workers
```

It is destructive: it deletes every topic, truncates the trading tables, and kills any
running `tradingd`. To do the same by hand:

```bash
podman exec fxts-trading-redpanda rpk topic delete fx.orders fx.accounts fx.quotes fx.trades \
  fx.orders.dlq fx.accounts.dlq fx.quotes.dlq
podman compose --profile kafka up -d topics          # recreate at the contracted partitions
podman exec fxts-trading-postgres psql -U fxts -d fxts_trading -c 'truncate accounts cascade'
```

A second instance in the same consumer group takes half the partitions, and a
`fx.trades` that still carries an earlier run's answers makes this run's answers look
late. Neither is the service, and both move the numbers. `podman compose` also reads
`.env`, but the Go process does not: `set -a; . ./.env; set +a` exports it, and an
exported variable beats a stale file.

To see the dead-letter path, which the generator deliberately cannot exercise (it only
emits well-formed commands), publish garbage and read it back:

```bash
printf '{"command_id":"not-a-uuid","command_type":"PLACE_ORDER","source":"USER","timestamp":1}\n' \
  | podman exec -i fxts-trading-redpanda rpk topic produce fx.orders -k dead1 --brokers 127.0.0.1:9092
podman exec fxts-trading-redpanda rpk topic consume fx.orders.dlq -n 1 --brokers 127.0.0.1:9092
podman exec fxts-trading-redpanda rpk group describe fxts-trading-orders -t --brokers 127.0.0.1:9092
```

The message comes back from `fx.orders.dlq` with the original payload unchanged and
headers `error_code=VALIDATION`, `error` (why) and `source_topic=fx.orders`, and the
group's lag stays at zero: a partition never stalls on garbage. An unknown
`command_type` is the other kind of dead letter and arrives as `UNKNOWN_COMMAND`.

### What a laptop can prove

`scripts/measure.sh` runs the protocol: it deletes every topic and recreates it at its
contracted partition count, truncates the trading tables, kills any running instance,
and refuses to measure until `/healthz` answers, the consumer group has exactly one
member and lag is zero. Then it takes the metrics before and after each window and
checks the ledger afterwards. It is destructive on purpose — every number below came
from that protocol, recorded 2026-11-23 on one laptop with broker and database in
containers, `DB_MAX_CONNS=16`, `redpanda --smp=1`, 20s windows at a 50% close ratio.

| Offered           | Achieved | Answered      | Round trip p50 / p99 / max      | Ledger after the run                        |
| ----------------- | -------- | ------------- | ------------------------------- | ------------------------------------------- |
| 200/s, 100 acc, 4 workers  | 200/s    | 4 099 / 4 099 | 8.06 ms / 13.40 ms / 22.17 ms   | 100 accounts, 2 240 orders (481 open), 1 759 closes |
| 500/s, 100 acc, 4 workers  | 500/s    | 10 099 / 10 099 | 15.49 ms / 29.24 ms / 37.29 ms  | 100 accounts, 5 413 orders (827 open), 4 586 closes |
| 2 000/s, 1 000 acc, 12 workers | 1 157/s | 24 134 / 24 134 | 856.74 ms / 1 466.12 ms / 1 506.27 ms | 1 000 accounts, 13 427 orders (3 720 open), 9 707 closes |

Every published command was answered `OK` — zero rejections, zero `FAILED`, zero
unanswered — and the ledger accounts for all of it. Orders plus closes equals the
commands published inside the window in each run: 2 240 + 1 759 = 3 999, 5 413 + 4 586
= 9 999, 13 427 + 9 707 = 23 134; the seeded account creations (100, 100, 1 000) make
up the difference to `published`. `quota = balance − Σ(open margins)` had no violating
row, no order was closed twice, no close named another account's order, and consumer
lag was zero five seconds after each window.

None of the failure paths fired: `fxts_batch_rollbacks_total`, `fxts_drain_items_total`,
`fxts_infra_retries_total`, `fxts_produce_failures_total` and `fxts_dlq_total` were all
still zero, and the instance logged no `WARN`. That is the more useful half of the
table: a laptop can prove the ledger and the happy path, while the failure taxonomy is
proved by the integration tests against a real database
(`internal/repo/*_integration_test.go`).

The 2 000/s row cannot say anything about the service's latency, and both halves of
that claim are measured rather than assumed.

- **Inside the service.** At 2 000/s offered, batches filled to 98.5 commands and
  waited 0.15ms for their flush trigger, a transaction took 4.09ms on average, and 479
  transactions spent 2.0s of database work in a 20s window. At 200/s, batches were
  age-triggered instead (2.0 commands, 5.40ms of age, 1.25ms per transaction) and the
  service's own latency averaged 8.46ms. `fxts_db_acquire_waits_total` moved by one
  across all three runs, so no worker ever queued on the pool.
- **The publish path, with the service stopped.** This generator tops out near 1.6k
  publishes/s on this machine whatever it tries: 1 567/s with redpanda on one core and
  1 595/s on four, 1 588/s with 24 publish workers and 1 606/s with 48. Rootless podman
  proxies host-to-container TCP through `pasta`, in user space. So 2 000 commands per
  second cannot actually be offered here, and everything above the ceiling queues in
  the generator — which is why the report prints the rate it achieved instead of the
  rate it was asked for, and why the round trip in that row is 0.86s of queue rather
  than service work.

Two more things have to be true of any measurement on this machine, and neither is the
service: **one instance**, because a second member of the group takes half the
partitions and whichever one you scrape is doing half the work; and **empty topics**,
because an `fx.trades` still carrying an earlier run's answers makes this run's answers
look late and an earlier backlog on a command topic gets consumed as `STALE_COMMAND`.

So the p99 ≤ 50ms at 2 000 commands per second target is a load-platform measurement.
What a laptop shows is p99 13.4ms at 200/s and 29.2ms at 500/s, under the target with
the ledger exact. If a single containerized database becomes the limit on the load
platform, the levers are more instances (partition workers split across processes) and
`DB_MAX_CONNS` raised together with the number of workers — `fxts_db_acquire_waits_total`
says whether workers are queueing on the pool or on the broker.

Operational surface, on `PORT` (8081 by default):

| Path             | What                                   |
| ---------------- | -------------------------------------- |
| `/healthz`       | ready once consuming, 503 while starting |
| `/metrics`       | Prometheus: batch size, tx duration, rejections by code, queue depth, pool state |
| `/debug/pprof/`  | CPU and heap profiles                  |

## Tests

```bash
go test ./...                 # unit: engine against a fake Applier, money, caches
INTEGRATION=1 go test ./...   # needs the compose stack: real Postgres + broker
```

The unit tests cover what a fake can decide — batch splitting, the drain path,
idempotent replay, quote staleness, per-account ordering. The integration tests
cover what only Postgres can decide: two workers racing the same account, a close
that lands twice, and the invariant `quota == balance - Σ(open margins)`.

## Deliberate limits

- A `fx.trades` publish that fails is logged and counted, not retried. The row in
  Postgres is the durable record; a consumer can recover the outcome from it.
- There is no margin call and no clamping. Balance and quota may go negative — that
  is the owner's decision, expressed through `UPDATE_BALANCE`.
- Leverage is fixed at 10 for every symbol. A per-symbol leverage needs a symbols
  table, which is a different service's job.
- `user_id` is never validated. Trading does not know what a user is; the gateway
  does, and trading has no database that could tell it otherwise.
