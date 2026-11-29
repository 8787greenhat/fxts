# 8. The streams are live only, and store nothing

Status: accepted.

## Context

`docs/fxts_gateway/TODO.md` parked one question for years: what happened to an order. `POST /orders`
answers `pending` from the publish ack and nothing comes back, so a refusal —
`insufficient_quota`, `no_quote`, `quote_stale`, `account_deleted` — is
indistinguishable from a command nobody consumed. Trading answers every command on
`fx.trades` (`GLOSSARY.md`), so a consumer here can close that gap.

The consumer then has to decide what it owns. Options that were available:

- **A gateway-side store of submitted commands**, updated from `fx.trades`, so
  `GET /orders` can report a status for an order trading never opened. `docs/fxts_gateway/TODO.md`
  already names the cost: a second copy of trading's state, a staleness window, and a
  retention rule — with `docs/fxts_gateway/TODO.md` also recording that there are no migrations, so
  the table's shape cannot be altered later without recreating the database.
- **Replay from the broker.** Retention on `fx.trades` is the only replay lever that
  exists, and it belongs to trading's namespace, not to this service. Reading from the
  earliest offset would also hand a newly connected user events from before they
  connected.
- **Live delivery, nothing stored.** The stream answers the question while the caller
  is connected, and the record of the past stays where it already is.

## Decision

The streams deliver and forget. A message is acknowledged once it has been handed to
the connections that wanted it; no offset is committed, nothing is written to this
service's database, and no per-connection history is kept.

- A connection receives what its bindings say it owns, read once when the connection
  opens. Nothing can unbind an account today, so that snapshot cannot go stale while
  the connection lives.
- A caller that was disconnected during an event has missed it. It reads the past from
  `GET /orders` and `GET /accounts`, which are trading's views and were always the
  record.
- Both topics are read from the latest offset. Replaying retained `fx.trades` would be
  history, and replaying retained `fx.quotes` would be discarded anyway by the
  freshness window that gates the quote snapshot.
- A connection ends when its access token expires, so a stream never outlives the
  session that opened it.
- The `command_id` of a delivered event is used, with its outcome, to quiet an exact
  duplicate, and is never stored or sent (`docs/adr/fxts_gateway/0003` is unchanged).

## Consequences

- `pending` ends when the trade event arrives, and only for a caller that opened the
  stream. A caller that never connects still cannot tell a refusal from a dropped
  command, which `docs/fxts_gateway/API.md` states rather than implies.
- Trading publishes at most once per event (`docs/adr/fxts_trading/0008`), so a
  dropped event is also invisible here. `FAILED` followed by `OK` for one command is
  legal, and the last event is the truth — the stream forwards both.
- No replay means no dedupe ledger that survives a restart: the duplicate ring is
  per-process and bounded, so an event that ages out of it can be delivered twice
  again. Duplicates on the same `command_id` carry identical numbers, which is why the
  ring keys on the id and its outcome together: a different outcome for one id is a
  second truth rather than a duplicate.
- The correlation table in `docs/fxts_gateway/TODO.md` stays unbuilt, and so does its justification
  of "nothing can fill in a result": a status now arrives, it just arrives at a live
  connection instead of a row.
- Nothing in these streams is a source of truth. A quote snapshot and a duplicate ring
  are broadcast buffers; every answer about money still comes from trading's views
  (`docs/adr/fxts_gateway/0002`), and a trading outage is still visible immediately.
