# 7. Metric names are `fxts_<service>_<metric>`

Status: accepted.

## Context

Risk had already reasoned its way to a prefix: *"Every name is prefixed `fxts_risk_`
so both services in this family publish under one `fxts_` namespace without
colliding"* (`fxts_risk/internal/debug/metrics.go`). Trading had not: its names are
`fxts_batch_size`, `fxts_queue_depth`, `fxts_quote_symbols`, seventeen of them with
no service segment.

That produced two concrete problems, both visible in the names as they stand:

- **`fxts_quote_symbols` (trading) and `fxts_risk_quote_symbols` (risk)** are the
  same measurement — how many symbols this process has a price for — under two
  names, so an alert that wants "the family's price coverage" cannot be written as
  one expression.
- **`fxts_queue_depth` (trading) and `fxts_risk_queue_depth` (risk)** are different
  queues: trading's is the consumer queue feeding its batch builder, risk's is the
  quote buffer. Trading's unprefixed name is the one that will collide next: a
  gateway quote buffer would sensibly be called `fxts_queue_depth`, and then a
  dashboard that means trading's would include the gateway's.

Gateway publishes nothing at all, which is its own gap: it has a broker consumer, two
database pools and two broadcast streams, none of them measurable.

A hand-typed prefix is also just a name three services can spell differently — the
same class of drift as every other disagreement in this module
(`docs/adr/fxts_common/0004`).

## Decision

`metrics` owns the convention and nothing else:

- **`metrics.Namespace` is `fxts`** — one namespace, so a dashboard or an alert can
  select the whole system.
- **`metrics.Name(service, metric)`** builds the name:
  `Name("trading", "commands_executed_total")` is `fxts_trading_commands_executed_total`.
  The service part comes from `config.Platform.Service`, which `main` passes in —
  never from the environment, because a service that could rename itself would stop
  matching its own dashboards.
- **The service part is in the name, not a label.** A label per service would let a
  scrape of one instance answer for another that is not running, and every existing
  query would have to change anyway.
- **`metrics.NewRegistry()`** gives each service a registry of its own rather than
  Prometheus' default one, so what `/metrics` publishes is exactly what that service
  declared, and a test can build a registry and read it back.
- **Prometheus suffix rules stay**: `_total` on counters, base units on timings and
  sizes, no unit on a gauge that is a count.
- **No per-account or per-symbol labels**, anywhere in the family. That is risk's
  reasoning and it becomes the family's: the account view is the whole book, and a
  label per account makes `/metrics` the thing that runs out of memory — a worse
  failure than not knowing which account drifted. Coarse labels are allowed where
  they carry the signal (`error_code` on trading's rejection counter is the
  difference between ordinary business noise and a real fault).

## Consequences

- Trading's seventeen names gain the `trading_` segment, so every dashboard, alert
  and runbook that names one has to be repointed. That is a behavior change on a
  published surface, so `fxts_trading` records it in its own `docs/adr/fxts_common/` and its
  documentation is rewritten in the same migration.
- Risk's names are already correct, so risk's declarations change only in how the
  name is built: `Name("risk", "quote_symbols")` produces the string it publishes
  today. Nothing a dashboard reads changes for risk.
- Gateway declares a registry and gains `/metrics` (`docs/adr/fxts_common/0006`): consumer lag,
  stream counts, pool state. What it counts is gateway's choice; the module only
  supplies the naming and the registry.
- The module declares no collectors of its own. A collector needs a number to
  report, and the only numbers here are a service's — so a metric declared in this
  module would be a metric nobody can feed.
- Renaming a metric is a breaking change for whoever reads it, so a rename is a
  per-repo ADR with the old and new names listed, not a silent edit.
