# 3. The broker gate refuses a topic it cannot confirm

Status: accepted.

## Context

Every service in this family needs topics that already exist, with specific
partition counts: `fx.orders` and `fx.trades` are partitioned by `account_id` so one
account's sequence keeps its order, `fx.quotes` and the dead-letter topics have one
partition each. Nobody wants a process to create them, because a topic created by
accident has the broker's default partition count — a throughput cap nobody notices,
and a reason a same-account race cannot happen in the one environment where it would
be caught.

Neither transport lets a client decline to create one:

- **Kafka.** `auto.create.topics.enable` is a broker-wide setting. Redpanda defaults
  it to on, and franz-go's `AllowAutoTopicCreation()` is opt-in but irrelevant: with
  the broker setting on, a metadata request for a name the client merely *asked
  about* can create it. Trading's compose turns the setting off with a one-shot; a
  cluster someone else operates does not owe anyone that.
- **Pulsar.** `pulsar.ProducerOptions` in pulsar-client-go v0.21.0 has no field for
  it. The namespace policy decides. That policy also carries the topic *type*, so a
  topic conjured here would be non-partitioned while `fx.orders` and `fx.trades` are
  partitioned — the wrong shape, created silently, in the namespace everyone shares.

Gateway's probe shows what the alternative looks like: with no admin API, the only
way to ask whether a topic exists is to open a producer and see whether it succeeds,
which is indistinguishable from creating it on a broker that auto-creates. So
"check first" and "create it" are the same call, and the check answers "yes" for
every name.

Asking costs something too: Kafka needs a metadata request, Pulsar needs its HTTP
admin API — which is why `PULSAR_ADMIN_URL` becomes mandatory (`docs/adr/fxts_common/0009`).

## Decision

Every adapter is gated, at startup, before it connects anything to a Handler:

- `kafka.Gate(ctx, brokers, topics)` and `pulsar.Gate(ctx, adminURL, topics)` ask
  the broker which of the named topics exist, and return a `*broker.Topics` set of
  the ones that do.
- A missing topic is a **fatal startup error** naming every missing name and the
  remedy. A process that starts and then fails on its first message is a deployment
  that looked healthy.
- A `Producer` or `Consumer` refuses any name its verified set does not contain,
  with `broker.ErrTopicNotVerified`, which says who creates topics: a one-shot or an
  operator, never the process.
- A nil `*Topics` knows nothing, so a producer that was never gated publishes
  nowhere. That is the safe direction: an ungated service publishes nothing rather
  than creating everything.
- A service builds its own `*Topics` with `broker.NewTopics` only in tests, where
  there is no broker to ask; `membroker.Hub` reports its own set.
- Auto-topic-creation stays off everywhere. Trading's `kgo.AllowAutoTopicCreation()`
  is removed rather than carried across (`docs/adr/fxts_common/0002`).

The names a service asks about are its own: trading gates the topics it executes and
dead-letters, gateway gates what it publishes and streams, risk gates what it
consumes and the one topic it publishes to.

## Consequences

- Topics are infrastructure, owned by a one-shot (`fxts_trading`'s `topics` and
  `pulsar-topics` services for a fresh stack) or by an operator elsewhere. A service
  cannot start against a cluster nobody prepared, and that is the intended failure:
  it is the only place this family can guarantee the partition counts.
- `ErrTopicNotVerified` is a startup or wiring error, never a per-request failure a
  handler maps to a status. Its text names the remedy because the person reading it
  has to know who creates topics.
- A Pulsar deploy needs its admin endpoint, and so does every integration test that
  gates a topic (`docs/adr/fxts_common/0009`).
- Trading's `MQ_KIND=kafka` deploys lose a fallback nobody was relying on: with
  auto-creation off, a mistyped topic name is now a startup error instead of a new
  one-partition topic and a consumer that receives nothing.
- Because the gate asks once, a topic deleted while a process runs is not noticed.
  That is acceptable: a name disappearing under a running consumer is an incident,
  not a state a service should code for, and the lag metric shows it.
