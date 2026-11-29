# 13. Metric names carry the service, and the gauges are refreshed on a timer

Status: accepted. Adds the metric set that
`docs/fxts_gateway/TODO.md` had listed as open, and fixes its naming before the first series was
written. It continues
[ADR-0011](0011-a-second-port-answers-the-operator-not-the-caller.md), which is where
`/metrics` is served; the naming convention is `docs/adr/fxts_common/0007`.

## Context

This service had no metrics, so the questions an operator asks about a gateway were
unanswerable except by reading logs: how close is this process to `WS_MAX_CONNECTIONS`,
is a quote stream quiet because the market is quiet or because the consumer stopped
being handed messages, how many frames did a slow client lose, and how many commands a
caller was told "pending" for never reached the broker.

`fxts_trading` and `fxts_risk` already publish `fxts_trading_*` and `fxts_risk_*`
series (`docs/adr/fxts_trading/0015`, `docs/fxts_risk/adr/0009`), so a gateway naming
its own after its own internal identifiers — `ws_slots`, `dropped_frames` — would have
put a third naming scheme in the same Prometheus instance, where the useful queries are
the ones that span services: what is every service's refusal rate right now.

The other decision the set forces is cardinality. A gateway holds sockets on behalf of
many users and reads two databases; a label per user, account or symbol would make
`/metrics` the thing that runs out of memory, which is a worse failure than not knowing
which client drifted.

## Decision

`internal/metrics` declares the set over `metrics.NewRegistry()` from `fxts_common`, and
every name is built with `metrics.Name("gateway", …)` — `fxts_gateway_<metric>`. Nothing
registers on Prometheus' default registry, so a dependency's collector cannot appear on
this `/metrics` and a metric declared twice in a test binary cannot panic at import.

The set is what this service alone can see:

| Series | What it answers |
| --- | --- |
| `fxts_gateway_commands_published_total{type,outcome}` | did the broker take the command; `published` and `failed` are counted separately, because a failure is a caller that was told nothing about the outcome ([ADR-0003](0003-a-posted-order-is-answered-from-the-publish.md)) |
| `fxts_gateway_order_rate_rejections_total` | how often the per-user ceiling on `POST /orders` said no |
| `fxts_gateway_stream_rejections_total{reason}` | why an upgrade was refused: `slots_full`, `trades_per_user`, `shutting_down` |
| `fxts_gateway_streams_open{stream}` | open sockets per endpoint |
| `fxts_gateway_stream_slots_used` / `…_slots_max` | how close `WS_MAX_CONNECTIONS` is to refusing the next caller |
| `fxts_gateway_frames_dropped_total{stream}` | frames lost because one client stopped reading |
| `fxts_gateway_messages_received_total{topic}` / `…_messages_refused_total{topic}` | whether a quiet stream is a quiet market or a producer nobody can read |
| `fxts_gateway_events_duplicated_total` | trade events quieted as duplicates ([ADR-0008](0008-the-streams-are-live-only-and-store-nothing.md)) |
| `fxts_gateway_quote_symbols` / `…_quote_age_seconds` | what the snapshot can answer with, and how old the oldest entry is |
| `fxts_gateway_consumer_lag{topic}` | messages this instance has not been handed |
| `fxts_gateway_db_pool_in_use{pool}` / `…_db_pool_max{pool}` | the two pools, labelled `gateway` and `trading` |

- **No per-user, per-account or per-symbol labels.** The ceiling that refuses a socket
  is per-process, the rate limiter is per-user but its refusal count is all an operator
  needs, and which client drifted is a log line with a user id in it, not a series.
- **Gauges are refreshed on a timer, not incremented as things happen.** `debug.Observe`
  calls `hub.ObserveMetrics` and the pool and lag readers every `metricsInterval` (5s).
  A per-event increment on a gauge derived from a map — open sockets, slots spent,
  symbols held — needs the hub's lock on every connect and disconnect, and a missed
  decrement is a permanently wrong number nobody can detect. Reading the state once per
  interval means the value reported is the current truth.
- **Counters move with the work**, because they have no state to drift: a frame dropped
  is counted inside `conn.enqueue`, which already knows how many it lost, and a refused
  message is counted where it is refused.
- **The two pools are one series with a label.** `GET /orders` answers from both
  databases, so "the pool is full" is a question with two answers, and
  `TRADING_DB_MAX_CONNS` is bounded by the read-only role's own ceiling in
  `fxts_trading`'s `scripts/readonly-role.sql` — the label is where that ceiling shows
  up as a number.
- **What nginx already counts is not counted again.** Response codes per endpoint are
  visible to the proxy that terminates them (`docs/fxts_gateway/PRODUCTION.md`); these series are the
  decisions only this process can see.

## Consequences

- A stream outage is now a query rather than an inspection: `messages_received_total`
  flat while `consumer_lag` grows says the topic is producing and this instance is not
  being handed it; both flat says the producer is not publishing; `messages_refused_total`
  rising against a flat `frames_dropped_total` says the messages are arriving and this
  service cannot use them ([ADR-0012](0012-the-streams-decode-through-the-contract-and-four-refusals-got-stricter.md)).
- `consumer_lag` means something different here than in `fxts_trading`, and deliberately
  so: this service's groups are per-instance ([ADR-0007](0007-every-instance-receives-every-message.md)),
  so the number is "how far behind is *this* gateway", not "how far behind is the
  topic". Comparing two instances' lag is how a partial stream is found. It needs
  committed offsets, which is [ADR-0015](0015-a-stream-acknowledges-what-it-has-fanned-out.md),
  and on Pulsar it needs `PULSAR_ADMIN_URL`, which is why that variable is required
  ([ADR-0010](0010-mq_kind-names-the-platform-topics-have-defaults-and-pulsar-is-asked-not-tried.md)).
- Gauges lag by up to one interval. A slot reached at the start of an interval is
  refused immediately and counted immediately; the gauge catches up within 5 seconds.
  Nothing alarms on a gauge delta that fast.
- `/metrics` is on the operational port only, so the set is not readable by a caller
  ([ADR-0011](0011-a-second-port-answers-the-operator-not-the-caller.md)).
- `docs/fxts_gateway/TODO.md`'s Metrics item is closed, and `docs/fxts_gateway/DEPLOY.md` now describes the
  endpoints rather than telling an operator to read the startup log.
- The names are the family's convention, so a query that spans services works without a
  per-service translation, and a rename would be a breaking change for whoever's
  dashboards read them — which is why they are declared once, in this package.
