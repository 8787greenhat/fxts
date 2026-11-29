# 17. The broker gate refuses what nobody created, and Pulsar's admin URL is required

Status: accepted. Changes when the process fails to start, and adds a required variable.

## Context

Trading's producer asked Kafka to create topics it could not find
(`kgo.AllowAutoTopicCreation()`), and the Pulsar client has no equivalent option to
decline: `pulsar.ProducerOptions` offers no field for it, so the decision belongs to the
namespace's policy — a policy that also carries a topic type, which means a topic conjured
by a client fetch arrives as a *non-partitioned* one (`docs/adr/fxts_common/0002`).

Both paths lead to the same accident. A topic created by a metadata fetch has one
partition: `fx.orders` at one partition puts every account on one worker and makes a
same-account race impossible to reproduce, and `fx.trades` at one partition silently caps
every status event. The compose stack already created the seven topics at the contract
counts, so the only clusters where auto-creation mattered were ones nobody had
configured — and there it made a broken deploy look healthy: the topic appeared, the
process started, the throughput was wrong forever.

The one observed case was a missing `fx.quotes.dlq`. The producer failed to park garbage,
logged `dead-letter publish failed, message dropped … UNKNOWN_TOPIC_OR_PARTITION`,
acknowledged the message and kept running. That is a payload destroyed on a path nobody
was watching: `fxts_trading_dlq_published_total` counts successes only.

Risk had already solved this for Pulsar by requiring `PULSAR_ADMIN_URL` and asking the
admin API which topics exist. Trading did not, so the same `MQ_KIND=pulsar` deploy
required one variable in one service and not the other.

## Decision

Before anything connects, `tradingd` and `loadgen` run the shared gate
(`docs/adr/fxts_common/0003`):

- `topicList()` is the four contract topics plus `wire.DLQTopic` of each of the three
  topics this service publishes to — seven names, no more.
- `kafka.Gate` or `pulsar.Gate` asks that broker which of them exist and returns a
  `*broker.Topics`. Every consumer and producer is then built with that verified set, so
  no client can reach a name the gate did not confirm.
- `kgo.AllowAutoTopicCreation()` is gone. Nothing in this repository asks either broker
  to create anything.
- `PULSAR_ADMIN_URL` is required under `MQ_KIND=pulsar`, as it already was in risk
  (`docs/adr/fxts_common/0009`). `config.LoadPlatform` validates a named kind against the
  endpoints that kind needs, so a `MQ_KIND=pulsar` with no admin URL fails in config
  rather than at the first gate call.

`loadgen` is gated for the same reason as `tradingd`: a generator pointed at a
deployment with a one-partition `fx.orders` measures that topic, and reports a number
that has nothing to do with the service.

## Consequences

- **Startup now fails where it used to succeed.** A cluster missing one of the seven
  names exits at startup with a message naming the missing topics and who creates them.
  For a Kafka cluster that had auto-creation on, that is a behaviour change: the topics
  must exist before the binary runs, which `compose.yaml`'s one-shot already guarantees
  for a local stack and an operator does by hand elsewhere.
- A missing `.dlq` topic is now a startup refusal instead of a dropped payload. The
  `dead-letter publish failed` log line still exists and still matters — a topic can be
  deleted after startup, and Pulsar's inactive-topic deletion does exactly that to a
  dead-letter topic nobody subscribes to — but it can no longer be the first symptom.
- The partition counts are checked where they can be checked: the one-shot in
  `compose.yaml` creates them and warns when an existing topic has the wrong count. The
  gate can tell a name exists, not that it has six partitions, so that warning is still
  the only guard on the count.
  Operators running Pulsar must add `PULSAR_ADMIN_URL` to the environment.
  `docs/fxts_trading/DEPLOY.md`'s Pulsar section and `.env.example` say so; a Pulsar deploy that
  omits it exits at startup instead of running unprotected.
- `MQ_KIND=pulsar` means the same thing in all three services now: two endpoints, both
  required, and the topics pre-created.
