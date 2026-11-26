# 6. Pulsar is the second adapter, and its facts come from the admin API

Status: accepted. Supersedes [ADR-0003](0003-the-broker-seam-is-copied-and-kafka-is-the-only-adapter.md)'s
"Kafka is the only adapter"; the seam ADR-0003 copied is unchanged.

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

Add `internal/broker/pulsar` against the same seam, with `MQ_KIND` selecting it as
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
rather than derived from `PULSAR_URL`, and the default `PORT` moves to 8083 because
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
- **Keep `PORT` at 8082 and document an override for the Pulsar profile** — rejected:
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
- Pulsar creates a topic the first time a client produces to it or subscribes to it, and
  trading's standalone stack leaves auto-creation on. The gate is therefore the only
  thing between a typo in `TOPIC_*` and a consumer watching an empty topic, and nothing
  here produces or subscribes before it passes. A bare name means
  `persistent://public/default/…`, where trading's topics live; `non-persistent://` is
  refused outright, because the cursor that makes "ack after the publish" mean anything
  has to survive the broker restarting.
- A `Job` carries the topic name this service was configured with and `Partition: -1`:
  the broker reports a partitioned topic as `…-partition-N`, and this service reasons
  about subscriptions, not partitions.
- Two adapters now genuinely exist behind one seam and can drift, which is the cost
  ADR-0003 accepted. The difference is that the drift is now between two implementations
  rather than between one implementation and a promise in a document.
- The Pulsar path has no integration test. The unit tests cover topic naming, the gate
  against a fake admin API, the ack-after-publish rule, reconcile-on-gap, and producer
  recovery; running a real broker through the whole loop is a follow-up, and trading's
  own Pulsar profile has never been run either.
