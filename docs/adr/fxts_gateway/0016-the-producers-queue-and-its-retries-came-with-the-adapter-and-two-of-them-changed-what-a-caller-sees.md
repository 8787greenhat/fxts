# 16. The producer's queue and its retries came with the adapter, and two of them changed what a caller sees

Status: accepted. Changes what `POST /orders` costs when Pulsar's producer queue is full,
and what the broker does with a retried publish on Kafka. It continues
[ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md)
and is the publish-path half of what
[ADR-0015](0015-a-stream-acknowledges-what-it-has-fanned-out.md) did to the consume path.

## Context

The gateway's own Kafka and Pulsar drivers had two settings written down with reasons that
were true for this service:

- **Kafka: `kgo.DisableIdempotentWrite()`**, because "a retried publish can reach the broker
  twice, and the receiver makes that harmless with the order_id primary key".
- **Pulsar: `DisableBlockIfQueueFull: false`**, because "the caller is an HTTP request that
  has not answered yet, and waiting is better than losing a command the client is waiting
  on".

Neither was negotiated with anything: `fxts_trading`'s producer never disabled idempotent
writes, and the risk engine's producer needed the opposite of blocking — its caller is a
decision loop, and a pass that waits on a broker that is not accepting is a pass that stops
pricing accounts. One adapter has to pick one setting for all three services, and it picked
the one two of the three needed (`docs/adr/fxts_common/0002`).

What matters here is that both choices are visible to a caller, so they are recorded rather
than mentioned in a code comment:

- **On Kafka, idempotent writes are now on.** franz-go enables them unless a client calls
  `DisableIdempotentWrite()`, and the shared adapter does not
  (`fxts_common/broker/kafka/kafka.go`), so the broker deduplicates a retry inside one
  producer session instead of accepting it as a second record. This is not a correctness
  change for `fxts_trading` — its primary key on `order_id` is still what answers
  `duplicate` rather than double-executing, and it is still what covers the case idempotence
  does not: a publish that reached the broker before a gateway restart and is sent again
  after, under a new producer id. It is a change in who does the deduplicating on the path
  a request waits on, and it costs an `InitProducerId` round trip when the producer starts.
- **On Pulsar, a full producer queue now fails instead of waiting.** `MaxPendingMessages` is
  still 1000, `SendTimeout` still 5 seconds, batching still 1 ms and 100 messages — the
  settings trading's producer uses and the ones this service had. What changed is that the
  queue being full returns an error, which reaches the caller as `503 order_publish_failed`
  immediately rather than as that same answer after up to five seconds of blocking, or as a
  request that outlived its own deadline.

## Decision

The gateway publishes through `fxts_common`'s producer and does not restate its own transport
choices:

- **No local wrapper around `Produce`.** `internal/service` builds the envelope and the key
  and hands over one `broker.Message`; the queue depth, the batching, the timeouts and
  whether the broker dedups a retry are the adapter's, and the same for `fxts_trading` and
  `fxts_risk` (`docs/adr/fxts_common/0002`).
- **A failed publish stays a failed publish**, which is the part this service owns:
  `ErrPublishFailed`, `503 order_publish_failed`, one `error` log line with the command id,
  nothing retried and nothing stored ([ADR-0003](0003-a-posted-order-is-answered-from-the-publish.md)).
  The change is when that answer arrives, not whether it does.
- **`fxts_gateway_commands_published_total{type,outcome}` counts both outcomes**, so a
  publish path that started failing is a rate rather than a log line
  ([ADR-0013](0013-metric-names-carry-the-service-and-the-gauges-are-refreshed-on-a-timer.md)).
  A full Pulsar queue is now visible on that series within the second it happens.
- **The key is still the account id**, hashed with FNV-32a onto the partition count by the
  shared partitioner, which is the one publish-side rule that trading's ordering depends on
  and that no adapter choice may break.

## Consequences

- **A Pulsar deployment under load answers `503` sooner.** That is the better failure: a
  blocked publish holds a request open, its upstream timeout, and a connection slot, while
  producing nothing, and the client has no command id to retry with
  ([ADR-0003](0003-a-posted-order-is-answered-from-the-publish.md)). A caller that retries
  after a `503` may create a second order either way, which is why the ceiling worth watching
  is the one on `POST /orders` (`docs/fxts_gateway/PRODUCTION.md`).
- **`SendTimeout` is no longer the bound on a publish.** What bounds one is the request's own
  context, since the queue refuses at once rather than absorbing the wait.
- **A Kafka deployment needs a broker that supports idempotent producer sessions** — Kafka
  0.11 or newer, Redpanda among them. franz-go falls back to non-idempotent writes when the
  broker reports it unsupported, so an ancient broker is a deployment that behaves as this
  service used to, not a startup failure.
- **Trading's dedupe is still the guarantee**, for the reason above: idempotence is per
  producer session, and a gateway restart is a new one. A publish that reached the broker
  before the process died and is sent again afterwards is still a duplicate that the
  `order_id` primary key answers.
- **Nothing here can choose either setting any more**, which is the point of
  [ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md):
  a gateway-specific transport knob would be a third producer behaviour on the same topic,
  and the next service to publish to `fx.orders` would inherit whichever of the three it
  happened to link. A knob worth having is a knob the shared module offers to all three.
- **`docs/fxts_gateway/DEPLOY.md` and `docs/fxts_gateway/PRODUCTION.md` say what a full queue does now** rather than
  promising a queue that waits.
