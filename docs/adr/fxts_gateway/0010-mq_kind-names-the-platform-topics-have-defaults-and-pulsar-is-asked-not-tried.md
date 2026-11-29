# 10. MQ_KIND names the platform, topics have defaults, and Pulsar is asked rather than tried

Status: accepted. Changes what a deployment must set to start, and changes what
happens when a topic name is missing on Pulsar. It continues
[ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md)'s
adoption; the gate it moved into is `docs/adr/fxts_common/0003`, and the admin
requirement is `docs/adr/fxts_common/0009`.

## Context

The settings this process reads used to be this repository's own rules, and they had
drifted from the other two services in ways a deployment only found out about at
start time:

- **The four topic names had no default.** `TOPIC_ORDERS`, `TOPIC_ACCOUNTS`,
  `TOPIC_TRADES` and `TOPIC_QUOTES` were each required, even though there is exactly
  one correct value for each: `fxts_trading` consumes `fx.orders` and `fx.accounts`
  and publishes `fx.trades` and `fx.quotes`. A deployment that said nothing refused
  to start; a deployment that said one thing differently from trading started and
  streamed nothing, which is the worse failure.
- **On Pulsar, "does this topic exist?" was answered by trying to create one.** The
  old adapter opened a producer and read `pulsar.ErrTopicNotfound` out of the
  failure. The Pulsar Go client has no `TopicExists`, and a namespace that permits
  creation answers that question by making the topic — so the check that existed to
  catch a typo in `TOPIC_QUOTES` could conjure a non-partitioned topic instead
  (`docs/adr/fxts_common/0002`). There was no variable to point at the admin API,
  because nothing used it.
- **A malformed value was repaired rather than refused.** `KAFKA_BROKERS=redpanda:9092,,`
  read as one broker; the empty entry was dropped with the reasoning that a bad host
  is the broker's problem when it connects. It is not: an entry that is empty means
  somebody's comma-separated list lost a host, and the process that starts with three
  of the four brokers it was configured to reach reports no problem at all.

## Decision

`internal/config` loads the shared platform block — `config.LoadPlatform("gateway",
config.WithoutMQ(), config.WithDebugPort("8084"))` — and keeps only what belongs to
this service: the two signing keys, the two database URLs, the stream ceilings, and
the consumer-group rule.

- **`MQ_KIND` is validated whenever it is named, and both binaries require it.**
  `cmd/server` loads the platform block with `WithoutMQ()`, then calls
  `config.RequireMQ()` before it binds anything: this process publishes, so a gateway
  that started without a broker would answer `GET /orders` correctly and `POST /orders`
  with `503` forever — the shape it used to allow, which is now a startup line naming
  the missing variable (`docs/fxts_gateway/DEPLOY.md`). `cmd/accountctl` requires the same, and its
  entire job is one publish. Naming `MQ_KIND=kafka` without `KAFKA_BROKERS` fails
  either way, because naming a transport is a deploy that meant to use it. Neither kind
  is a default: an unset `MQ_KIND` is not Kafka, it is a deploy that left a variable
  out.
- **The topic names default to the contract's** (`wire.TopicOrders`,
  `wire.TopicAccounts`, `wire.TopicTrades`, `wire.TopicQuotes`), so a deployment that
  names nothing publishes and streams the names `fxts_trading` is already using.
  `TOPIC_*` still overrides, and an override is now a deployment where two services
  have agreed to disagree.
- **`PULSAR_ADMIN_URL` is required under `MQ_KIND=pulsar`**, and topic existence is
  asked over the admin API before anything connects. A gateway that cannot ask does
  not start, rather than subscribing to a name nobody created and reporting zero
  messages as a quiet market.
- **Environment values are refused, not repaired**, using `env`: a CSV with an empty
  entry is an error, a count must be a positive integer, an unquoted empty variable is
  unset rather than a value. The two stream knobs that must be strictly positive
  (`WS_PING_INTERVAL`, `WS_QUOTE_MAX_AGE`, `WS_QUOTE_MAX_SKEW` — see
  `positiveDuration`) get the extra refusal here, because `env` permits zero and this
  service does not.
- **The consumer-group namespace rule stays local.** `GROUP_TRADES` and `GROUP_QUOTES`
  default to a name carrying `Platform.InstanceID`, and a name beginning with
  `fxts-trading-` is refused: that prefix is trading's own queue, and joining it means
  this instance consumes commands meant for trading's workers while streaming a share
  of everything to nobody noticing. No other service has this hazard, so it is not in
  the shared module.

## Consequences

- A fresh clone starts with `JWT_KEY`, `JWT_REFRESH_KEY`, `DATABASE_URL`,
  `TRADING_DATABASE_URL` and `MQ_KIND` plus the endpoints that kind names; the topic
  names and the operational port have defaults, and `.env.example` says which variables
  are actually required for each kind.
- **A brokerless deployment is no longer a shape this service supports.** One that had
  run `cmd/server` with no `MQ_KIND` — reading accounts and orders, refusing every
  `POST /orders` — now stops at startup instead of serving a half-capable API, which is
  the change its own startup comment has always argued for.
- A deployment that had been setting all four `TOPIC_*` to the contract's names is
  unaffected; one that set them to something else is now, as it always was, talking to
  topics trading does not use — but with a startup log naming all four, which is where
  the disagreement becomes visible.
- On Pulsar, a missing topic stops the process instead of appearing. `fx.quotes.dlq`
  and the stream topics are the deploy's to create, as `docs/fxts_gateway/DEPLOY.md` says; the
  gateway only checks.
- `KAFKA_BROKERS` with an empty entry now stops startup. A compose file or an entrypoint
  that built the list by concatenating variables has to stop producing a trailing
  comma, which is the bug this refuses.
- Startup errors are `env`'s wording, so an operator who greps logs for `config:` in a
  failure line will find the shared wording instead: `MQ_KIND must be "kafka" or
  "pulsar", got "kafak"`.
- `HOST` still defaults to `0.0.0.0` and `PORT` to `8080`, and both are now read by the
  same helper the other two services use, so a deployment that sets `HOST` once in a
  shared environment file behaves the same in all three.
