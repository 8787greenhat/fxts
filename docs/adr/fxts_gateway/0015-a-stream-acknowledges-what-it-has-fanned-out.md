# 15. A stream acknowledges what it has fanned out

Status: accepted. Changes what happens to a gateway's Kafka group position, and what a
restarted instance hands a caller that connects after the restart. It continues
[ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md);
it revises one consequence of
[ADR-0008](0008-the-streams-are-live-only-and-store-nothing.md) and is what makes
`fxts_gateway_consumer_lag` possible
([ADR-0013](0013-metric-names-carry-the-service-and-the-gauges-are-refreshed-on-a-timer.md)).

## Context

The old seam acknowledged differently on each transport, and only on one of them:

- **Pulsar** acked each message after the hub had handed it to the connections on that
  topic — the only way to stop a redelivery of something already streamed.
- **Kafka** committed nothing, on purpose. `kgo.DisableAutoCommit()` was written down
  with the reasoning that franz-go would otherwise advance the group's position the
  moment it fetched, and a position this service had no use for would become something
  it had to keep true. Groups were named per instance, and each consumer started at the
  topic's end.

"That position has no use" stopped being true when the metric set landed. A consumer
that stopped being handed messages is this service's quietest failure — a trade stream
that answers a snapshot and then silence looks exactly like a market with nothing to say
— and the only number that distinguishes it from a quiet market is how far behind the
group is. With nothing ever committed, a Kafka group has no stored position to be behind
from, so `fxts_gateway_consumer_lag{topic}` would report nothing on the transport most
deployments use, and would report a real number on Pulsar: a metric that is a lie on one
platform and honest on the other is worse than no metric.

## Decision

The hub commits each job after it has fanned the job out, in both handlers, via
`defer commit(job)` on the shared `broker.Job.Commit` — the handler's decision, not the
adapter's (`docs/adr/fxts_common/0002`).

- **Committing is per job, after the work**, which is what Pulsar already did per
  message. A message refused by the edge — undecodable, not a trade, names no account —
  is committed like any other: retrying a message no decode will ever accept holds the
  topic behind it, and a poison message on a stream has no retry that helps.
- **Nothing is committed on a path that did not read.** A handler whose context is
  already cancelled returns before fanning anything out; the deferred commit still runs,
  so those messages are acknowledged without being forwarded. That is the honest failure
  of a process on its way out: its connections are being closed in the same window
  ([ADR-0011](0011-a-second-port-answers-the-operator-not-the-caller.md)), and there is
  nobody left to receive them.
- **Kafka starts at the topic's end and Pulsar subscribes from the latest position**,
  both only when the group or subscription has no position — which is what
  `FromEarliest: false` says in `cmd/server/stream.go`. A gateway that replayed a topic
  on every start would flood every caller with old events, and `docs/fxts_gateway/API.md` promises no
  catch-up.
- **The group names stay per-instance** ([ADR-0007](0007-every-instance-receives-every-message.md)).
  Committing a position does not make the group shared: each instance has its own
  position on its own group, which is what makes the lag number mean "this gateway is
  behind" rather than "the topic is behind".

## Consequences

- **A restarted instance resumes where it stopped**, on Kafka. The group now has a
  committed position, so franz-go's start-at-the-end applies only to a group that has
  never committed: a gateway that restarts on the same `INSTANCE_ID` joins a group with a
  position and reads what the topic has retained since it. A caller who connects a second
  later can therefore be handed events published during the gap, bounded by the topic's
  retention — which is the topic's memory, not this service's
  ([ADR-0008](0008-the-streams-are-live-only-and-store-nothing.md) still holds: nothing
  is stored here, and no endpoint offers catch-up on request). The dedupe ring quiets the
  part of that which a still-open connection has already seen; a connection that opened
  after the gap sees it once.
- **`consumer_lag` is meaningful on both transports.** On Kafka it is the group's
  coordinator state, which exists because offsets move; on Pulsar it is read over the
  admin API, which is why `PULSAR_ADMIN_URL` is required
  ([ADR-0010](0010-mq_kind-names-the-platform-topics-have-defaults-and-pulsar-is-asked-not-tried.md)).
  The number is per-instance, for the reason above.
- **A Pulsar redelivery after a crash is unchanged**: what was acked stays acked, and
  what was not is delivered again. A command's status event may reach a caller twice
  after a crash and never twice within one process, where the dedupe ring covers it.
- **A gateway that dies and is replaced by one with a different `INSTANCE_ID` starts at
  the tail**, as before, because a fresh group has no position. Setting `INSTANCE_ID`
  deliberately is therefore what decides whether a restart catches up or not —
  `docs/fxts_gateway/DEPLOY.md` says so where it says why the group names carry the id.
- **Refusing to commit is no longer an option this service can choose** by doing
  nothing: `Job.Commit` exists on both adapters, so it is either called or deliberately
  not, and the reason for not is this file.
- **A poison message costs a counter, not the topic.** `messages_refused_total{topic}`
  rising while `consumer_lag` stays flat says the producer is writing something this
  service cannot use ([ADR-0012](0012-the-streams-decode-through-the-contract-and-four-refusals-got-stricter.md)),
  which is a different problem from a stream that is not being fed and needs a different
  fix.
