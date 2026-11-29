# 4. Quote fan-out is broadcast, not partitioned

Status: accepted.

## Context

A close has to be priced. The price lives in `fx.quotes`, the order lives in
Postgres, and the command that asks for the close arrives on `fx.orders` — which is
partitioned across instances by `account_id`. So a worker can be asked to close a
position in a symbol whose quotes went to a different instance, where they are
useless.

Partitioning `fx.quotes` by symbol and routing by lookup would need either a shared
cache — a second system on the hot path of every command, with its own latency and
its own outage — or a routing layer that knows which instance holds which symbol.
Both are more machinery than the problem deserves: there are tens of symbols, not
millions, and the whole snapshot fits in a few kilobytes.

## Decision

Every instance receives every quote message, and prices commands from what it has
seen locally.

- Kafka: a per-instance consumer group, `fxts-trading-quotes-<INSTANCE_ID>`
  (`GROUP_QUOTES` overrides, `INSTANCE_ID` names it, hostname by default). Command
  topics keep shared group names, so they are partitioned and quotes are not.
- Pulsar: a per-instance subscription name on `fx.quotes`. Command topics use
  `Key_Shared` with `AutoSplit`, which is what lets one partition's keys be worked
  by several consumers.
- The cache is copy-on-write behind an `atomic.Pointer`: reads are lock-free, and the
  single quote consumer replaces the map wholesale a few times a second. That trades
  a handful of map copies per second for removing the one lock every command path
  would otherwise take thousands of times a second.
- Last-wins by timestamp, so a reordered or replayed batch cannot overwrite a newer
  price. A batch stamped more than `CMD_MAX_SKEW` ahead of our clock is dropped whole:
  a producer with a broken clock must not be able to pin a price that never expires.
- Freshness is enforced where the command is priced: a quote older than
  `QUOTE_MAX_AGE` is `QUOTE_STALE`, and a symbol we have never seen is `NO_QUOTE`. A
  stale price is not a cheap price, it is no price.
- The quote queue is a drop-oldest ring (`QUOTE_QUEUE_MAX`, default 512). A
  superseded quote is worthless, so the quote path must never block and must never
  backlog. Command queues are bounded the other way (`QUEUE_MAX_MSGS`), so pressure
  there shows up as consumer lag rather than as memory.

## Consequences

- A just-started instance answers `NO_QUOTE` until the next batch arrives. That is
  correct, not a bug: it refuses to trade on a price it has not seen, and it resolves
  within one feed interval.
- Memory is proportional to symbols, not to traffic, and every instance holds the same
  snapshot. Duplicated quotes across instances are the intended cost of removing the
  shared cache.
- Quote lag is invisible as backlog and visible as refusals: watch
  `fxts_trading_quote_discarded_total` and `QUOTE_STALE` rejections, not consumer lag, on
  `fx.quotes`.
- Partition counts are part of the contract: 6 for the command topics and
  `fx.trades`, 1 for quotes and the DLQs. A local topic with one partition cannot
  reproduce a same-account race that spans two workers, which is why the compose stack
  creates them with `rpk` rather than letting auto-creation decide.
- Broadcast is per instance, not per process-wide guarantee: two instances can hold
  different prices for a moment. Since quotes move constantly and every price used is
  stamped and bounded by `QUOTE_MAX_AGE`, that is the same tolerance the market itself
  has.

## Amendment (2026-11-29)

The drop-oldest ring above is the rule, not the mechanism the code uses today.
`QUOTE_QUEUE_MAX` is now the quote consumer's per-poll cap, and the same bound written
in Jobs on its waiting queue — five of them at the defaults. Nothing is discarded from
that queue: the handler applies each batch into the cache and acknowledges the job, and
the discard happens there, where last-wins refuses a price that is not newer than the one
held. So "a superseded quote is worthless" is enforced by the cache rather than by a
ring, and the reason the path does not backlog is that a batch costs one map copy and one
commit. The consequence above stands: watch `fxts_trading_quote_discarded_total` and
`QUOTE_STALE`, not lag, on `fx.quotes`.
