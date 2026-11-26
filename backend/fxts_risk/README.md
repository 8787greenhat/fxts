# fxts_risk

The risk engine. It holds the account book in memory, prices every open position
from `fx.quotes`, and publishes `FORCE_CLOSE` on `fx.orders` for any account whose
Margin Level has fallen to or below the stop-out level. `fxts_trading` executes the
close and records it; this service never writes to anyone's database.

Nothing here is a framework: `pgx`, one broker seam, and the standard library. The
packages under `internal/` are the service.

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
- **Offsets commit after the publish is acknowledged.** A pass that cannot publish
  leaves its records uncommitted, so Kafka redelivers them and the same decision is
  made again from the same state. Committing first loses the decision.
- **One pass, one burst.** Every close a pass produces goes out in a single `Produce`,
  unordered: when an account is below the stop-out level, the order in which its
  positions close changes which one dies first, and no ordering is defensible.
- **Exactly one instance, in its own groups.** `fx.trades` is consumed under
  `fxts-risk-trades`, `fx.quotes` under a per-instance group so every price is seen
  (`docs/adr/0004`). This service never joins `fxts-trading-orders` or
  `fxts-trading-accounts`.

## Where to read next

| Question | Where the answer is |
| ------------------------------------------ | -------------------------- |
| What do the words mean here — Equity, Used Margin, Margin Level, Unpriced? | `GLOSSARY.md` |
| What is the shape of the system, and why that shape? | `docs/ARCHITECTURE.md` |
| What is on the wire? | `fxts_trading`'s `docs/MESSAGES.md` — this service copies that contract rather than defining its own |
| Why was a decision made this way? | `docs/adr/0001…0005` |
| What is deliberately missing? | `docs/ARCHITECTURE.md`, "What is deliberately not here" |

## Layout

```
cmd/riskd/          entrypoint: the startup gate, two consumers, the loop, shutdown
internal/risk/      the decision loop: one pass, the evaluation, the close plan
internal/state/     the account view: positions, balances, claims, the symbol index
internal/quote/     the price cache: last-wins, skew-drop, age-checked on read
internal/model/     quotes, events, money, the FORCE_CLOSE envelope — copied from trading
internal/broker/    the transport seam; Kafka is the only adapter (docs/adr/0003)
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

Startup is a gate, not a readiness report (`docs/adr/0005`). The broker must answer,
the three topics must already exist, the database must answer, the role must hold its
grants, and the first snapshot must load. Failing any of those exits with a message an
operator can act on, rather than starting a process that looks healthy while deciding
nothing.

On `PORT` (8082 by default; `8081` is trading's):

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
go test ./...                        # unit: the loop against fakes, money, the price cache, the view
go vet ./...
INTEGRATION=1 go test -tags integration ./...   # needs the stack: real Postgres + Kafka
```

The unit tests cover what a fake can decide: the boundary at Level exactly `0.5`, a
missing or stale price deciding nothing, an account whose balance is unknown deciding
nothing, one burst per pass, offsets committed only after a publish, a claim retried
under the same `close_id` with a fresh `command_id`, attempts exhausted, a permanent
refusal dropping the position, a reconcile replacing the view without losing live
claims, a quote queue that drops the oldest rather than blocking, and a summary line a
price feed cannot force.

The integration tests cover what only real infrastructure answers: that a `FORCE_CLOSE`
survives a broker with its key and header intact, that a group resumes from committed
offsets rather than replaying close deltas, that the `fxts_risk` role can read the two
views and nothing else, and — in `internal/risk` — the whole loop: an open position read
from the view, a close published the way the engine publishes it, trading's answer on
`fx.trades`, and the book afterwards agreeing with the event. That last test really
closes a position, so it only runs when `INTEGRATION=1` says so.

## What is deliberately not here

One stop-out threshold and no margin-call warning; no partial closes; no user or owner
anywhere — a `FORCE_CLOSE` names an `account_id` and no owner (`docs/adr/0002`); no
Pulsar adapter (`docs/adr/0003`); no second instance, no leader election, no sharding
(`docs/adr/0004`); no database of its own; no per-account or per-symbol metric labels;
no bound on the price cache, because the book is bounded by trading rather than by a
number someone has to keep correct. `docs/ARCHITECTURE.md` has the reasons.
