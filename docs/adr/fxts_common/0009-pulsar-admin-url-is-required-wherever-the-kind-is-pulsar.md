# 9. `PULSAR_ADMIN_URL` is required wherever the kind is pulsar

Status: accepted.

## Context

The Pulsar Go client cannot answer the two questions this family's gate and lag
metric need. It has no way to list topics and no way to read a subscription's
backlog, so neither has a client-side source (`docs/fxts_risk/adr/0006`). Both come
from the broker's HTTP admin API: topic metadata for the gate (`docs/adr/fxts_common/0003`), and
`msgBacklog` for lag, which is what makes `Lag()` mean the same thing on both
transports — records this instance still has to work through.

Where each service stood before this module:

| | `PULSAR_ADMIN_URL` | consequence |
|---|---|---|
| `fxts_risk` | required when `MQ_KIND=pulsar` | the gate works and `fxts_risk_consumer_lag` is a real number |
| `fxts_trading` | never read | no gate, and no lag metric to need it |
| `fxts_gateway` | never read | gates topics by *opening a producer*, which on a broker that auto-creates is indistinguishable from creating one (`docs/adr/fxts_common/0003`) |

Trading not needing it was not a free choice: it is the same gap that makes gateway's
probe answer "yes" for every name. A service that cannot ask whether a topic exists is
a service that will subscribe to a name nobody created, and the failure looks like a
healthy process streaming nothing.

Deriving the URL from `PULSAR_URL` is the tempting shortcut and is wrong for the same
reason `config` guesses about nothing else: they are different ports on a different
protocol — `pulsar://127.0.0.1:6650` and `http://127.0.0.1:8082` in trading's stack —
and a guess that is wrong turns a startup error into a subscription to a topic that
does not exist.

## Decision

`config.Platform.RequireMQ()` requires `PULSAR_ADMIN_URL` whenever `MQ_KIND` is
`pulsar`, in every service, and it is a named environment value rather than a derived
one:

```
config: PULSAR_ADMIN_URL is not set — it is what the startup gate and the lag metric ask the broker through
```

- **Required for any kind that is named**, including a service loaded
  `WithoutMQ()`: naming a transport is a deploy that meant to use it
  (`docs/adr/fxts_common/0004`'s rule about a mistyped `MQ_KIND` being fatal).
- **`pulsar.Gate(ctx, adminURL, topics)` takes it explicitly**, so a process cannot
  reach an admin endpoint it did not name, and an integration test that gates a topic
  needs it too — `itest.Pulsar` returns both endpoints and defaults to the ports
  `fxts_trading`'s compose publishes (the admin API on the host's **8082**, not 8080,
  which is `fxts_gateway`'s API port).
- **The admin API is a runtime dependency, not only a startup one.** Lag reads it on
  every scrape, so an admin that stops answering leaves the gauge at its last number
  rather than reporting zero: a consumer that had stopped receiving would otherwise
  report itself caught up, which is the one thing that metric must not do.
- **A Kafka deploy records both Pulsar values and never uses them.** `LoadPlatform`
  reads them unconditionally, which is deliberate: switching `MQ_KIND` is a restart,
  and a deploy that only half-configured the other transport should fail at the
  switch rather than at the first message.

## Consequences

- Trading's Pulsar profile gains a required variable, which is a deployment-visible
  change; `fxts_trading` records it in its own `docs/adr/fxts_common/`, and its `compose.yaml`
  already publishes the admin API on `127.0.0.1:8082` so the value is one line.
- Gateway stops probing topics by opening producers and starts asking the admin API,
  which is the only way its gate can distinguish "exists" from "created it just now"
  (`docs/adr/fxts_common/0003`).
- Risk's requirement is unchanged, so nothing risk deploys gains a new variable.
- A broker with monitoring disabled cannot run a Pulsar deploy of this family at all.
  That is the intended trade: the alternative is a process that silently subscribes to
  names nobody verified.
- `DropSubscription` — releasing a per-instance subscription when a process exits —
  also goes through the admin API, so it inherits this requirement rather than adding
  a second one.
