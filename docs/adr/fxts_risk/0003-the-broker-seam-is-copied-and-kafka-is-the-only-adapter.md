# 3. The broker seam is copied, and Kafka is the only adapter built

Status: superseded by [ADR-0006](0006-pulsar-is-the-second-adapter-and-its-facts-come-from-the-admin-api.md).
The copied seam stands; what is superseded is "Kafka only". The transport requirement
this ADR read as Kafka-specific is really a cursor that moves only after the decision
was published, and Pulsar acknowledges a message on exactly that condition.

Its other decision — that the seam is copied into this repository because Go's
`internal/` rule forbids importing another service's — is superseded by
[ADR-0007](0007-the-shared-module-carries-the-plumbing-and-keeps-the-freshness-rule.md):
the seam is a package of `fxts_common` now, so it is imported rather than forked, and
what it carries is this service's superset of the interface.

## Context

`fxts_trading` talks to Kafka and Pulsar through its broker seam — `internal/broker`
then, `fxts_common/broker` now — shaped for
batches and manual commits. Go's `internal/` rule means `fxts_risk` cannot import it,
and the Pulsar path in that repository has never been run (`docs/fxts_risk/ARCHITECTURE.md`), so
there is nothing battle-tested to share.

## Decision

Copy the seam into `fxts_risk` — the `Message`/`Job`/`Producer` shapes, partition
assignment per worker, manual commit after the work is applied, and the `fnv32(key) % n`
partitioner that keeps one account's messages in order — and implement Kafka only.
`MQ_KIND` selects the adapter and has no default, as in trading.

## Considered Options

A shared `fxts_broker` module that both services import — rejected: it would make a fix
to one service's consumer force a release of the other, and there is no shared
behaviour beyond the wire contract, which is a document rather than a dependency. The
module was considered and left unused.

## Consequences

- Two copies of one seam exist and can drift. That is cheaper than the alternative: a
  shared `fxts_broker` module would couple two independently deployed services, and a
  fix for one service's consumer would force a release of the other.
- The contract that has to stay identical is the wire, not the code: topic names,
  partition counts, message keys, and the `fnv32` partitioning are shared facts, and
  `fx.orders` is useless to trading if this service hashes keys differently.
- Topic partition counts are contract, not configuration (`docs/fxts_trading/DEPLOY.md`), so a
  risk-side change cannot quietly create a differently-shaped topic.
- Adding Pulsar later is one adapter plus its broadcast subscription, which is a
  subscription name unique to this instance rather than a `Broadcast` type — the Go
  client has none.
