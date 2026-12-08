# A2 DB-only runner

`fxts_a2` replays the A2 KRM tape through the existing Risk decision loop,
Trading batch engines and PostgreSQL. Bounded in-process queues replace
Kafka/Pulsar. Orders are distributed over six Trading workers by account key,
using the same FNV-1a mapping as the Kafka producer. A successful queue handoff
is local to this run; the relay does not emulate broker durability or retries.

## Run

Use a **disposable** PostgreSQL database seeded with only the experiment data
and zero closes. Both connection URLs must point to the same database.
`A2_DATABASE_URL` is the Trading connection. `A2_RISK_DATABASE_URL` is its
read-only Risk connection, with the same views as `riskd`. Nothing starts or
stops PostgreSQL for you.

```sh
go -C experiments/a2 build -o /tmp/fxts-a2 .
/tmp/fxts-a2 -replay-csv /path/to/replay_30m.csv -from 10m -to 20m -out /tmp/a2-dbonly-run
```

Supply the usual replay CSV (`offset_ms,pair,bid,ask`) with one KRMUSD quote
every 100 ms across the selected half-open window. Use a new output directory.
For the three-position smoke, restore the smoke seed and use
`-from 14m55s -to 16m02s`.

- `quotes.csv` holds the published KRM quotes with original replay offsets
  and Unix nanosecond timestamps.
- `triggers.csv` holds the first attempted force close per order, the
  decision time, the quote timestamp, and the price and side the Risk code
  actually used. `BOTH` means Bid and Ask have the same value.
- `closes.csv` contains the final KRM long positions joined to Trading's
  settlement rows. Positions that remain open are included.

For a Kafka/Pulsar A2 run, set `A2_TRIGGER_CSV` on `riskd` to a new file in the
run directory. Stop Risk gracefully to flush the file. In each run join the
trigger and close data by `order_id`, keeping the replay's first market
crossing separate from Risk's actual decision.

This first runner covers the liquidation path and evidence capture. The
general-account background order driver is still needed for formal A2.
Before comparing results, use the same restored seed and pricing revision in
all three arms, and confirm the Bid/Ask contract from issue #4.
