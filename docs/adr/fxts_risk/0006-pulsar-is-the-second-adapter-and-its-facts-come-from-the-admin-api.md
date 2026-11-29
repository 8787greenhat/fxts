# 6. Pulsar is the second adapter, and its facts come from the admin API

Status: accepted. Supersedes [ADR-0003](0003-the-broker-seam-is-copied-and-kafka-is-the-only-adapter.md)'s
"Kafka is the only adapter"; the seam ADR-0003 copied is unchanged.

Amended by [ADR-0007](0007-the-shared-module-carries-the-plumbing-and-keeps-the-freshness-rule.md):
this adapter is now `fxts_common/broker/pulsar`, and its fake admin API and real-broker
tests moved with it. `PULSAR_ADMIN_URL` is required of every service whose kind is
Pulsar rather than of this one alone (`docs/adr/fxts_common/0009`, `docs/adr/fxts_risk/0009`).
Where the two facts come from is unchanged — this is what the shared adapter does.

## Context

ADR-0003 built the Kafka adapter only, on the reasoning that a risk engine has one
transport requirement — a cursor that moves after the decision is published — and that
a second adapter before a second broker exists is two implementations to keep in step.
That reasoning has two problems now. Trading already compiles both transports and lets
`MQ_KIND` pick one, and its compose stack runs a Pulsar profile, so this service is the
only process in the family that cannot be pointed at the broker its own topics would
live on. And the transport requirement turns out not to be Kafka-specific: Pulsar
acknowledges a message only when the client tells it to, which is the same guarantee
the manual commit gives here.

The gap is that the Pulsar Go client cannot answer the two questions this service asks
of a broker. It has no way to list topics, and no way to read a subscription's backlog,
so the startup gate and `fxts_risk_consumer_lag` have no client-side source.

## Decision

Add `internal/broker/pulsar`, now `fxts_common/broker/pulsar`, against the same seam, with `MQ_KIND` selecting it as
trading does. `fx.trades` is a `Key_Shared` subscription keyed by `account_id`, so one
account's close deltas reach one consumer in the order trading wrote them; `fx.quotes`
is a subscription named after this instance, because the Go client has no `Broadcast`
type and broadcast is therefore a subscription name nobody else uses — the same trick
the per-instance Kafka group is. A message is acknowledged by `Job.Commit`, which the
engine calls only after the closes that batch produced were published; a handler that
could not finish nacks its message so the broker sends it again, which is the Pulsar
shape of leaving offsets uncommitted.

The two facts the client cannot give come from the broker's HTTP admin API, over
`net/http` and no dependency beyond the client itself: topic metadata for the gate, and
the subscription's `msgBacklog` for lag, so `fxts_risk_consumer_lag` means "records this
instance still has to work through" on both transports. `PULSAR_ADMIN_URL` is required
rather than derived from `PULSAR_URL`, and the default operational port moves to 8083 because
trading's Pulsar profile maps that admin API onto the host's 8082.

## Considered Options

- **Gate by subscribing and seeing what arrives** — rejected: on Pulsar standalone a
  subscribe *creates* the topic, which is exactly what ADR-0005 refuses to let happen,
  and a topic nobody consumes is the failure mode the gate exists to catch.
- **Lag from what this process holds unacked** — rejected: it measures the client's own
  queue, not what the broker still owes. A consumer that had stopped receiving would
  report itself caught up, which is the one thing that metric must not do.
- **Derive the admin URL from `PULSAR_URL`** — rejected: the two are different ports on
  a different protocol, and `config` guesses about nothing else for the same reason.
- **Keep the operational port at 8082 and document an override for the Pulsar profile** — rejected:
  the collision is with the admin URL this service must reach, so the default would
  collide on precisely the profile it is meant for. A kind-dependent default would make
  one variable decide two things.

## Consequences

- The admin API is a runtime dependency for a metric, not only for startup. A broker
  with monitoring disabled, or an admin that stops answering, leaves
  `fxts_risk_consumer_lag` at its last number rather than replacing it with zero — a
  stall reads as "the number stopped moving", which is honest and is what the Kafka side
  does with a dead consumer.
- A subscription the broker has never named is absent from the metric rather than zero,
  so a consumer that never subscribed cannot look caught up.
- The admin API is asked unauthenticated. Trading's Pulsar profile is unauthenticated;
  a token-protected cluster needs its own decision about where the token comes from,
  which this adapter refuses to guess.
- `Key_Shared` ordering is best-effort across a rebalance, so trading's transaction —
  not the subscription — is still what decides whether a close happens.
- Nothing here produces or subscribes before the gate passes, so the gate is the only
  thing between a typo in `TOPIC_*` and a consumer watching an empty topic. A bare name
  means `persistent://public/default/…`, where trading's topics live; `non-persistent://`
  is refused outright, because the cursor that makes "ack after the publish" mean
  anything has to survive the broker restarting.
- Auto-creation is measured rather than assumed, and it is not this service's to
  decline. `pulsar-client-go` v0.21.0 exposes no option for it at all, and on a namespace
  whose policy allows it both `CreateProducer` and `Subscribe` answered a topic that did
  not exist by creating it and reporting success — each probe topic came back
  `{"partitions":0,"deleted":false}`. That is the non-partitioned kind, which this service
  cannot tell apart from a correctly created one until throughput or ordering is what
  matters. Reading the policy over HTTP is a namespace `GET`, which answers it as
  `autoTopicCreationOverride`; the `…/policies/auto-topic-creation` path 404s, and
  `pulsar-admin namespaces set-auto-topic-creation` is the only way to write it. So
  turning auto-creation off stays trading's stack's job (`docs/fxts_trading/DEPLOY.md`), and its
  `pulsar-topics` one-shot is what creates the topics at the contract's counts. What this
  service does instead is refuse the name itself, on both transports: a producer and a
  consumer are built from the set the gate verified, so an unverified name never becomes a
  request (ADR-0005). That is what makes the rule hold here regardless of how the broker
  is configured.
- A `Job` carries the topic name this service was configured with and `Partition: -1`:
  the broker reports a partitioned topic as `…-partition-N`, and this service reasons
  about subscriptions, not partitions.
- Two adapters now genuinely exist behind one seam and can drift, which is the cost
  ADR-0003 accepted. The difference is that the drift is now between two implementations
  rather than between one implementation and a promise in a document.
- Both adapters now run against a real broker. `fxts_common/broker/pulsar` has an
  integration suite behind the same build tag as the Kafka one, and
  `internal/risk`'s whole-loop test follows `MQ_KIND`, so a liquidation is proved
  through trading on either transport. Running it proved four things the fake admin API
  had guessed wrong, and they are what the adapter now reads: existence comes from a
  topic's `/partitions` endpoint — `/metadata` answers 404 for a topic that exists —
  a `deleted: true` topic does not exist, a partitioned topic's `/stats` 404s at its own
  name so lag is the sum of its `…-partition-N` stats, and that creating a topic is not
  among its endpoints — `PUT …/partitions/N` answers 404 on Pulsar 5 and `/admin/v3`
  serves no topic paths, so nothing this service can do conjures the topic its gate is
  waiting for. Deletion is a REST call (`DELETE …/partitions` answers 204); creation only
  exists in `pulsar-admin`, which is trading's stack's job.
- A test that subscribes has to undo it through the admin API. The client refuses to
  unsubscribe a `Shared` or `Key_Shared` cursor — it belongs to the subscription, not to
  the consumer asking — so `DropSubscription` deletes it, retrying while the broker says
  a consumer is still connected. Nothing in the running service calls it: this process's
  own subscriptions outlive it on purpose, which is how a restart resumes where it
  stopped.
