# 2. One transport seam, two adapters

Status: accepted.

## Context

Each repository had written a broker seam, and the three had drifted in ways that
leak through to the logic above them:

| | `fxts_trading` | `fxts_risk` | `fxts_gateway` |
|---|---|---|---|
| Message key | `Key string` | `Key string` | `Key []byte` |
| Publish | `Produce(ctx, []Message)` | `Produce(ctx, []Message)` | `Publish(ctx, topic, Message)` |
| Delivery | `Job{Topic, Partition, Msgs, Commit}` | the same | `Inbound` with its own `Commit` |
| Lag | none | `Lag() map[string]int64` | none |
| Partition loss | none | `OnRevoked` | none |
| Verified topics | none | a `*Topics` set from a gate | `TopicExists` per producer |
| Which driver | chosen in `main` | chosen in `main` | chosen inside the package (`broker.New(kind, …)`) |
| Auto-creation | `kgo.AllowAutoTopicCreation()` | refused | refused, probed by opening a producer |

One seam is worth having because the two brokers differ exactly where a service
should not be reasoning: Kafka commits offsets per partition, Pulsar acks messages
per subscription, and Pulsar's key-shared routing decides what a key lands on.
Every version already agreed on the one rule that matters — acknowledge only after
the work is finished — and disagreed on everything else.

The differences are not cosmetic in either direction. `Key []byte` forces a gateway
that publishes the same command as trading to convert an id into bytes for no
reason. A `Partition` on a Pulsar job is a lie, because a Shared subscription
decides what a key routes to. And a lag number only one service can report is a
stalled consumer only one service can see.

## Decision

`fxts_risk`'s seam is canonical, lifted verbatim, because it is the superset:

```go
type Producer interface { Produce(ctx context.Context, msgs []Message) error; Close() error }
type Consumer interface { Start(ctx context.Context, handler Handler) error; Close() error; Lag() map[string]int64 }
type Job struct { Topic string; Partition int32; Msgs []Message; Commit func() error }
type Message struct { Topic, Key string; Value []byte; Headers map[string]string; PublishTime time.Time; ID any }
```

- **`Produce` takes a slice, not a topic.** Topic is on the `Message`, which is what
  lets one flush publish to a command topic and a dead-letter topic in one call.
- **`Message.Key` is a string.** It is a lowercase UUID on every topic in this
  family, and a `[]byte` key buys a conversion, not safety.
- **`Job.Partition` is transport-reported, not a semantic.** Kafka fills it; Pulsar
  names none, because its subscription decides routing. Nothing above the seam may
  require it: trading's per-partition workers are a Kafka adapter detail, and a
  Pulsar job arrives one message at a time.
- **`Commit` belongs to the Handler**, called once after the work is finished, and
  never for work that could not be finished. This is the rule that makes
  at-least-once the default on either broker.
- **`Lag()` and `OnRevoked` are part of the seam.** A dead consumer must show up as
  a number, and a Kafka group rebalance must be visible to a service that holds
  per-partition state.
- **Adapters are chosen in `main`.** `MQ_KIND` selects `kafka` or `pulsar`, and no
  package below decides for a process. A factory inside the seam — gateway's
  `broker.New(kind, …)` — is a place where a service's wiring hides.
- **`membroker` implements the same interface** so a service's logic is tested
  against the seam's promises (commit-before-ack, group partition splitting,
  key→partition routing, lag) rather than against a hand-rolled fake that agrees
  with whatever its author assumed.

## Consequences

- Trading's Kafka adapter loses `kgo.AllowAutoTopicCreation()`. Its `compose.yaml`
  already creates `fx.orders`, `fx.accounts`, `fx.quotes`, `fx.trades` and the three
  `.dlq` topics, so nothing it runs against needs auto-creation, and a topic created
  by accident has one partition (`docs/adr/fxts_common/0003`).
- Gateway's `internal/broker` is deleted rather than adapted: its `Message`, its
  `Inbound`, its per-producer `TopicExists` and its driver factory have no
  behaviour the canonical seam does not already provide. Its `Key []byte` becomes the
  string id it was always carrying.
- Risk's seam does not change, so risk's engine sees the same promises after the
  migration as before it. The cost is that risk's shape became the family's, which
  means a later capability has to be added in the two adapters at once.
- Adding a third transport means implementing `Producer`, `Consumer`, and a gate.
  That is deliberate: the seam has no hook that lets an adapter explain its own
  model upward.
