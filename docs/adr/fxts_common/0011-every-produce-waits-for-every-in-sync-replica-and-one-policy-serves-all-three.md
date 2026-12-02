# 11. Every produce waits for every in-sync replica, and one policy serves all three services

Status: accepted.

## Context

`docs/fxts_trading/DEPLOY.md` said `fx.trades` is produced with leader acks, while
`broker/kafka.NewProducer` set no `RequiredAcks` at all. The code was right and the doc was
wrong: franz-go v1.22.3 defaults to `AllISRAcks()`, and its idempotent producer is on unless a
client calls `DisableIdempotentWrite()` — and that producer refuses to run without `acks=all`
("idempotency requires acks=all"). So the sentence described a configuration the adapter could
not have had without giving up the dedupe that reissued produces rely on
(`docs/adr/fxts_gateway/0016`).

Two further things were stated as if they were configuration:

- "the gateway and the risk engine decide their `acks`" — one producer in one shared module
  serves all three services, and Kafka's acks are a client setting, not a per-topic or
  per-service one. There was no knob for anyone to decide with.
- `docs/fxts_trading/DEPLOY.md`'s Redpanda bring-up created topics with no replication factor
  while `docs/fxts_gateway/DEPLOY.md` asked for three. At replication factor 1 the leader is the
  only in-sync replica, so `acks=all` is satisfied by the leader alone and the durability
  sentence meant nothing about surviving a leader loss.

## Decision

- **`NewProducer` writes `kgo.RequiredAcks(kgo.AllISRAcks())` explicitly.** The policy is
  load-bearing on the library's default, so it is stated rather than inherited.
- **One policy for the whole family, with no per-service knob.** A service that wanted weaker
  acks would need its own producer and would lose broker-side dedupe of reissued produces;
  nothing here wants that trade.
- **Replication factor is the operator's, and it is what the acks mean.** `acks=all` waits for
  every replica still in sync, so how durable a publish is depends on how many replicas the
  topic was created with. Bring-up asks for three, and the durability note says what `acks=all`
  cannot do on its own.
- **One canonical statement**, in `fxts_common`'s README, with the services' deploy docs
  pointing at it instead of restating it.

## Consequences

- What `Publish` promises is stated in the glossary as an ack from every in-sync replica, not
  "the broker's ack" — the ambiguity that let "leader acks" be written down.
- Pulsar has no client-side counterpart: `pulsar-client-go` offers no durability knob, and
  bundled and ledger defaults are namespace and broker settings
  (`docs/adr/fxts_risk/0006`). The seam's promise on Kafka is therefore stronger than what the
  Pulsar adapter can ask for, and the canonical note says so rather than implying symmetry.
- Trading's latency budget is unchanged: nothing about the ack behavior moved, only the words
  around it, so the baselines in `docs/fxts_trading/MEASUREMENT.md` stand.

## Considered Options

- **Honour "leader acks"** with `kgo.RequiredAcks(kgo.LeaderAck())`. Kafka rejects idempotent
  writes at anything less than `acks=all`, so this buys a smaller produce wait by giving up
  broker-side dedupe of reissued produces — a trade no service here asked for, taken to correct
  a doc sentence.
- **A `KAFKA_ACKS` setting in `Platform`.** It would make the doc's sentence true by adding the
  knob it describes, and it would let one deployment produce some services' commands at less
  than all-ISR — which is the difference between a `202` meaning something and a `202` meaning
  the leader has it (`docs/adr/fxts_gateway/0003`).
