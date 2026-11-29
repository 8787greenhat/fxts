# 15. Metric names carry the service

Status: accepted. Renames the published metric names.

## Context

`fxts_risk` names every metric it publishes `fxts_risk_*`, and said in the comment above
its registry why: two services in one family publish under one `fxts_` namespace, and the
service in the name is what keeps an alert from reading one gauge about two different
things. Trading's seventeen did not carry it — `fxts_batch_size`, `fxts_queue_depth`,
`fxts_rejections_total`. Nothing collided literally, because risk had already prefixed
its own; what collided was the *rule*, and the consequence is a dashboard that has to
know which binary wrote a series.

`fxts_queue_depth` is the clearest case. Trading's is a partition worker's in-memory
queue; risk's `fxts_risk_queue_depth` is its evaluation queue. Two numbers with the same
shape, two different meanings, and only one of them named for its service.

## Decision

Every name this service publishes is `fxts_trading_<metric>`, built through
`metrics.Name("trading", …)` from `fxts_common/metrics` (`docs/adr/fxts_common/0007`),
over a registry from the same package. The seventeen names are:

| Before                            | After                       |
| --------------------------------- | --------------------------- |
| `fxts_batch_size`                 | `fxts_trading_batch_size`   |
| `fxts_batch_age_seconds`          | `fxts_trading_batch_age_seconds` |
| `fxts_tx_duration_seconds`        | `fxts_trading_tx_duration_seconds` |
| `fxts_batch_rollbacks_total`      | `fxts_trading_batch_rollbacks_total` |
| `fxts_drain_items_total`          | `fxts_trading_drain_items_total` |
| `fxts_infra_retries_total`        | `fxts_trading_infra_retries_total` |
| `fxts_infra_failures_total`       | `fxts_trading_infra_failures_total` |
| `fxts_rejections_total`           | `fxts_trading_rejections_total` |
| `fxts_accepted_total`             | `fxts_trading_accepted_total` |
| `fxts_produce_failures_total`     | `fxts_trading_produce_failures_total` |
| `fxts_dlq_published_total`        | `fxts_trading_dlq_published_total` |
| `fxts_queue_depth`                | `fxts_trading_queue_depth`  |
| `fxts_quote_symbols`              | `fxts_trading_quote_symbols` |
| `fxts_quote_discarded_total`      | `fxts_trading_quote_discarded_total` |
| `fxts_db_connections`             | `fxts_trading_db_connections` |
| `fxts_db_acquire_waits_total`     | `fxts_trading_db_acquire_waits_total` |
| `fxts_command_latency_seconds`    | `fxts_trading_command_latency_seconds` |

Labels, help text, buckets and the values themselves are unchanged: `code` and
`command_type` on the two counter vectors, no per-account or per-symbol label anywhere.
The service name comes from `config.LoadPlatform("trading", …)` in `main`, not from the
environment, so a process cannot rename itself out of its own dashboards.

## Consequences

- **Dashboards and alerts break.** Anything selecting `fxts_batch_size` or
  `fxts_rejections_total` selects nothing after this deploy and has to be rewritten to
  the prefixed name. That is the whole cost of the change and it is why it is an ADR
  rather than a rename in a commit message. Alert rules are not in this repository, so
  they are changed where they live.
- The counter names are now a rule rather than a habit: `metrics.Name` is the only way to
  build one, so a metric added here cannot forget the prefix.
- `scripts/measure.sh`, `docs/fxts_trading/DEPLOY.md` and `docs/fxts_trading/MEASUREMENT.md` use the new names.
  The recorded runs in `docs/fxts_trading/MEASUREMENT.md` were measured before the rename; their
  numbers are unchanged and the file says so, because a raw snapshot in `$OUTDIR` still
  carries the old spelling.
- `fxts_quote_symbols` keeps its name and its meaning — it is the number of symbols this
  instance holds prices for, which is why risk's `fxts_risk_quote_symbols` is a different
  series with the same suffix rather than a duplicate.
