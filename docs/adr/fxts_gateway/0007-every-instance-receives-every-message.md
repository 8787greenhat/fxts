# 7. Every instance receives every message, under its own group name

Status: accepted.

## Context

`/ws/trades` answers one caller's own trade events and `/ws/quotes` broadcasts every
quote batch. Both are fed by one consumer per process that hands each message to the
connections that want it. That shape collides with how a consumer group works: a Kafka
group *divides* the topic between its members, so `fx.trades` with six partitions gives
six instances roughly one partition each and the seventh nothing at all.

The failure that produces is the worst kind. A user connected to instance A places an
order whose `account_id` hashes to a partition assigned to instance B. Instance B
receives the trade event and has no connection to send it to; instance A has the
connection and never sees the event. The stream is silently partial — no error, no
`503`, just a user who is never told their order was rejected. Trading's own quotes
consumer already faces the identical problem and already solves it this way
(`docs/adr/fxts_trading/0004`, `GROUP_QUOTES=fxts-trading-quotes-<INSTANCE_ID>`).

Options that were available:

- **One shared group, and accept partial streams.** Correct only for a deployment of
  one instance, and it degrades invisibly the moment there are two.
- **One shared group plus fan-out between instances.** Then this service has to
  discover its peers, route messages between them, and survive a peer leaving — a
  cluster of its own, built to work around a partitioning rule.
- **One group per instance.** Every instance reads every message, and the split into
  connections stays in one process.

## Decision

Each instance consumes `fx.trades` and `fx.quotes` under names that are unique to it —
`fxts-gateway-trades-<INSTANCE_ID>` and `fxts-gateway-quotes-<INSTANCE_ID>`, with
`INSTANCE_ID` defaulting to the hostname and `"0"` when there is none, which is
`fxts_trading`'s rule. Pulsar gets the same shape as a distinct subscription name per
instance, because its Go client has no broadcast consumer.

The id has to be unique per **process**, not per host. Two instances that resolve the same
name read as one consumer: Kafka splits the topic's partitions between them and Pulsar
splits its shared subscription, so each streams part of the feed and neither says so. Set
`INSTANCE_ID` when more than one instance runs on a host, or when a rolling deploy overlaps
old and new on the same host.

Fan-out is entirely in-process: one consumer per topic, a registry of connections
keyed by what they can be shown, and a bounded queue behind each connection. Nothing
is routed between instances.

The group names are refused at startup if they begin `fxts-trading-`. That namespace
is trading's, and a gateway instance configured into `fxts-trading-quotes-<hostname>`
would compete with trading's own instances for quote batches — a deployment that
streams a fraction of the market while looking healthy.

## Consequences

- Broker traffic grows with instance count: N instances read N copies of every
  message. That is the price of a stream that cannot be partial, and it is the same
  price `fxts_trading` pays for quotes.
- Ordering is only per account. `fx.trades` is keyed by `account_id`, so two accounts'
  events interleave, and no frame promises a global order.
- Duplicate events are expected on a restart (`docs/adr/fxts_trading/0001`), so the
  gateway quiets an exact repeat — the same `command_id` with the same outcome — in a
  bounded per-process ring. It never sends that id, and it never suppresses a `failed`
  followed by an `ok` for the same command.
- Offsets are never committed (`docs/adr/fxts_gateway/0008`), so Kafka stores nothing per group and
  a retired instance leaves no offset garbage to expire. Pulsar does leave a cursor
  per subscription, and `docs/fxts_gateway/DEPLOY.md` says the operator unsubscribes it when an
  instance is retired.
- Because there is no commit, a restarted instance starts at the latest offset: it
  resumes nothing, which is the behaviour `docs/adr/fxts_gateway/0008` chose rather than a side
  effect.
