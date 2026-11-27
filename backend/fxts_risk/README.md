# fxts_risk

The risk engine. It holds the account book in memory, prices every open position
from `fx.quotes`, and publishes `FORCE_CLOSE` on `fx.orders` for any account whose
Margin Level has fallen to or below the stop-out level. `fxts_trading` executes the
close and records it; this service never writes to anyone's database.

Nothing here is a framework: `pgx`, two broker client libraries behind one seam, and
the standard library. The packages under `internal/` are the service.

## What it reads and what it writes

| Source            | Direction | Contents                                        |
| ----------------- | --------- | ----------------------------------------------- |
| `fx.quotes`       | consumes  | price batches: `bid`/`ask` per symbol           |
| `fx.trades`       | consumes  | one status event per command, OK or refused     |
| `fx.orders`       | produces  | `FORCE_CLOSE`, `source: RISK_ENGINE`            |
| `gateway_accounts` (Postgres, read-only) | reads | `account_id`, `balance`, `quota`, `status` |
| `gateway_orders`  (Postgres, read-only)  | reads | open positions: symbol, side, amount, quote, margin |

Those two views live in **trading's** database, under a role that can only `SELECT`
them. The gateway's own database is never opened: reading a second copy of the book
would mean liquidating against balances that moved somewhere else.

## Five rules the code insists on

- **A position is never priced at zero or priced stale.** A symbol with no quote, or
  one older than `QUOTE_MAX_AGE`, makes the account `Unpriced`, and `Unpriced` decides
  nothing. Liquidating against a market the feed stopped reporting is the failure this
  service most needs to avoid.
- **The view is a pre-check, not the decision.** Margin Level is computed here, and
  trading re-decides the close inside its own transaction against the row it locks. A
  stale view produces a refused command, not a wrong liquidation (`docs/adr/0001`).
- **Nothing is acknowledged before the publish is.** A pass that cannot publish
  leaves its records uncommitted — nacked, on Pulsar — so the broker redelivers them
  and the same decision is made again from the same state. Committing first loses the
  decision.
- **One pass, one burst.** Every close a pass produces goes out in a single `Produce`,
  unordered: when an account is below the stop-out level, the order in which its
  positions close changes which one dies first, and no ordering is defensible.
- **Exactly one instance, in its own groups.** `fx.trades` is consumed under
  `fxts-risk-trades`, `fx.quotes` under a per-instance group so every price is seen
  (`docs/adr/0004`). Those are the subscription names on Pulsar as well, where
  `fx.trades` is `Key_Shared` on `account_id` and `fx.quotes` is broadcast by being a
  subscription nobody else uses (`docs/adr/0006`). This service never joins
  `fxts-trading-orders` or `fxts-trading-accounts`.

## Where to read next

| Question | Where the answer is |
| ------------------------------------------ | -------------------------- |
| What do the words mean here — Equity, Used Margin, Margin Level, Unpriced? | `GLOSSARY.md` |
| What is the shape of the system, and why that shape? | `docs/ARCHITECTURE.md` |
| What is on the wire? | `fxts_trading`'s `docs/MESSAGES.md` — this service copies that contract rather than defining its own |
| Why was a decision made this way? | `docs/adr/0001…0006` |
| What is deliberately missing? | `docs/ARCHITECTURE.md`, "What is deliberately not here" |

## Layout

```
cmd/riskd/          entrypoint: the startup gate, two consumers, the loop, shutdown
internal/risk/      the decision loop: one pass, the evaluation, the close plan
internal/state/     the account view: positions, balances, claims, the symbol index
internal/quote/     the price cache: last-wins, skew-drop, age-checked on read
internal/model/     quotes, events, money, the FORCE_CLOSE envelope — copied from trading
internal/broker/    the seam; kafka/ and pulsar/ behind it, MQ_KIND picks one (docs/adr/0006)
internal/repo/      Postgres, read-only: the two gateway views, in two queries
internal/config/    environment reading; nothing guessable has a default
internal/debug/     /healthz, /metrics, /debug/pprof on one port
internal/logger/    text logging, same shape as fxts_trading
docs/adr/           the decisions, and why
```

## Run it

`config` reads the process environment and nothing else, so an exported variable
beats a `.env` file and a partial `.env` cannot silently win — the same convention
`fxts_trading` uses.

```bash
cd ../fxts_trading && podman compose --profile kafka up -d   # postgres + redpanda + topics
psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' -f scripts/readonly-role.sql
cd ../fxts_risk
cp .env.example .env
set -a; . ./.env; set +a                                     # podman reads .env itself; the Go process does not
go run ./cmd/riskd
```

`readonly-role.sql` creates the `fxts_risk` role and its grants; it has to run after
trading has applied its schema at least once, because the views are trading's.

For `MQ_KIND=pulsar`, start trading's `--profile pulsar` stack instead — it publishes
the broker on `127.0.0.1:6650` and its admin API on `127.0.0.1:8082`, which is what
`PULSAR_URL` and `PULSAR_ADMIN_URL` point at. That profile's own one-shot creates the
topics at the contract's partition counts and disables auto-creation on the namespace, so
the three topics this service waits for exist by the time the broker reads healthy. That
order is the contract rather than a convenience: this service never creates a topic, and
a namespace still on auto-creation answers a publish by making a one-partition topic
nobody publishes to — `docs/adr/0006` measures that on `pulsar-client-go` v0.21.0, which
has no auto-creation option to decline.
`fx.quotes` needs a producer too — trading's `cmd/loadgen`, or any feed of quote batches —
because nothing else writes that topic, and with no price for a symbol every account
holding it reads `Unpriced`.

A stopped process is not a lost cursor: subscriptions survive the restart, so a stack
that ran while this service was down shows a lag that drains from where it stopped
rather than a replay from the beginning.

Startup is a gate, not a readiness report (`docs/adr/0005`). The broker must answer,
the three topics must already exist, the database must answer, the role must hold its
grants, and the first snapshot must load. Failing any of those exits with a message an
operator can act on, rather than starting a process that looks healthy while deciding
nothing. On Pulsar the topics are checked through the admin API rather than by
subscribing, because a subscribe would create the very topic the gate is asking about
(`docs/adr/0006`). The names the gate confirmed become the topic set every producer and
consumer in the process is built with, so a name outside it is refused locally before a
request reaches a broker that might invent one — on either transport. A publish refuses
the whole `FORCE_CLOSE` burst rather than the unverified message inside it, so an account
is never half-liquidated. Learning a new topic name means creating it in trading's stack
and restarting this service, which is the same gate reporting it one process later.

On `PORT` (8083 by default; `8081` is trading's and `8082` is trading's Pulsar admin
API, which this process has to reach under `MQ_KIND=pulsar`):

| Path            | What                                        |
| --------------- | ------------------------------------------- |
| `/healthz`      | `ok` whenever the process is running        |
| `/metrics`      | Prometheus: prices held and the age of the stalest one, accounts cached and unpriced, accounts evaluated and below the level per tick, closes published and pending, refusals by code, clock faults, state drift, sync failures, consumer lag, queue depth |
| `/debug/pprof/` | CPU and heap profiles                       |

`/healthz` says nothing about the market. Stale quotes and `Unpriced` accounts are the
market's state, not this process's health, and they are on `/metrics` where they can be
alerted on rather than guessed at from a status code.

The log is quiet in the same way: `risk.evaluate` is written when a pass plans a close,
cannot publish one, or sees a count move — accounts it could not decide, accounts below
the level — plus the first line at startup and one heartbeat per `SYNC_INTERVAL`. A price
feed on its own writes nothing: running against a feed sending five batches a second, the
service wrote one line per `SYNC_INTERVAL` rather than one per batch
(`docs/ARCHITECTURE.md`, "What it says out loud").

## Tests

```bash
go test ./...                        # unit: the loop against fakes, money, the price cache, the view, both adapters
go vet ./...
INTEGRATION=1 go test -tags integration ./...                     # needs the stack: real Postgres + Kafka
# the same loop against trading's Pulsar profile, needing only Pulsar and Postgres:
INTEGRATION=1 MQ_KIND=pulsar go test -tags integration ./internal/broker/pulsar ./internal/risk
```

The unit tests cover what a fake can decide: the boundary at Level exactly `0.5`, a
missing or stale price deciding nothing, an account whose balance is unknown deciding
nothing, one burst per pass, nothing acknowledged until a publish succeeds (Kafka
commits, Pulsar acks, both only after it), a claim retried under the same `close_id`
with a fresh `command_id`, attempts exhausted, a permanent refusal dropping the
position, a reconcile replacing the view without losing live claims, a quote queue that
drops the oldest rather than blocking, and a summary line a price feed cannot force.
Neither adapter needs a broker to prove it will not create a topic: a producer refuses to
be built without the set the gate verified, a publish refuses a whole burst containing an
unverified name, and a consumer refuses its topic list.

The Pulsar adapter's unit tests drive it against a fake broker admin API: a bare name
asked about as `persistent://public/default/…`, the gate refusing an admin it cannot
reach without calling any topic missing — including a topic the broker has reported as
deleted — a subscription the broker never named being absent from lag rather than zero,
a partitioned topic's backlog summed across the partitions the broker serves, one `Job`
per message acknowledged only by `Commit`, a failed handler nacking so the broker
resends, a failed receive reconciling once and carrying on, and a producer rebuilt only
when the client gave up on it.

The integration tests cover what only real infrastructure answers: that a `FORCE_CLOSE`
survives a broker with its key and header intact, that a group resumes from committed
offsets rather than replaying close deltas, that the `fxts_risk` role can read the two
views and nothing else, and — in `internal/risk` — the whole loop: an open position read
from the view, a close published the way the engine publishes it, trading's answer on
`fx.trades`, and the book afterwards agreeing with the event. That last test really
closes a position, so it only runs when `INTEGRATION=1` says so, and it follows
`MQ_KIND` — the same loop, on either broker. Each adapter also runs the no-create rule
against its broker: an unverified name is refused, and the topic list is re-read
afterwards and found unchanged, which is the half a fake cannot check.

Against a real Pulsar broker they also pin what a fake could only assert: that a
`Key_Shared` subscription routes one account's events to one consumer in the order they
were written, that an acknowledged message does not come back and a nacked one does, and
that the backlog the admin API reports is the number `fxts_risk_consumer_lag` shows. Each
names a subscription unique to its run and deletes it afterwards through the admin API,
because the client cannot unsubscribe a shared cursor and a leftover subscription keeps
retaining messages for a consumer that never arrives. They ignore messages they did not
publish: a live trading puts its own events on `fx.trades`, and a count that included
them would fail depending on whether anyone was trading.

## What is deliberately not here

One stop-out threshold and no margin-call warning; no partial closes; no user or owner
anywhere — a `FORCE_CLOSE` names an `account_id` and no owner (`docs/adr/0002`); no
second instance, no leader election, no sharding (`docs/adr/0004`); no database of its
own; no per-account or per-symbol metric labels; no bound on the price cache, because the
book is bounded by trading rather than by a number someone has to keep correct.
`docs/ARCHITECTURE.md` has the reasons.
