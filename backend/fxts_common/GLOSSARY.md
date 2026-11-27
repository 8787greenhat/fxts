# Glossary

The vocabulary the three services share. Code, tests, docs and issue titles use
these words for these meanings — not synonyms. A word defined here means the
same thing in every repository; a word that means something only in one service
belongs to that service's `GLOSSARY.md`.

Where the wire contract defines a term, it points at `docs/MESSAGES.md` rather
than restating it: the document is the source of truth and `wire` is what
enforces it.

## The wire

**Command** — one Command Envelope on a command topic, carrying exactly one
`command_type`. An instruction to change state, not a question. Every command is
answered by exactly one event on `fx.trades`.

**Command Envelope** — the wrapper every command shares: `command_id`,
`command_type`, `source`, `timestamp`, `payload`. `wire.Command` is its only Go
shape, and `wire.NewCommand` is the only way to make one: a producer that stamps
a timestamp by hand is a producer whose commands get refused as stale.

**Event** — the status message about one command: `OK`, `REJECTED` or `FAILED`,
with `command_id` echoed back. It describes what happened to a command; the
durable record is the database row the command wrote.

**Command id** — the envelope's correlation id, and the key of the event a
command produces. It identifies a *publish attempt*, not a request: a retry after
a lost publish carries a fresh `command_id` and the same natural keys.

**Idempotency key** — the natural key a command carries: `account_id`,
`order_id`, `close_id`. Always caller-supplied, so a redelivered command collides
with what it already wrote instead of writing twice. Nothing in this module mints
one; whoever owns the order mints its id.

**Source** — who published a command (`wire.Source*`). Attribution, not a
capability: the only thing a value grants is that `FORCE_CLOSE` is honored from
`RISK_ENGINE`. A client never sends it.

**Status** — the outcome of a command: `OK` means durable, `REJECTED` means a
rule refused it and replaying cannot help, `FAILED` means infrastructure refused
it and replaying may help.

**Code** — the machine-readable reason on a non-OK event (`wire.Code`). The
vocabulary is closed on purpose: a code a reader has never seen is classified as
permanent, and for a risk service that means dropping a position that could still
be closed. `Code.Retriable()` is the classification every reader agrees to.

**Advisory view** — a number a process may consult and never decide with. The
gateway's `POST /orders` reads one before publishing and trading's guard is what
actually decides; a risk process holds one about its own account copies. The rule
is the family's: an in-memory number must never refuse what the database would
accept, or accept what it would refuse. The old word for this was *pre-check*,
which described the thing these services must not do.

**Money** — `wire.Money`, the exact decimal every value in this family is
measured in: balance, quota, margin, price, amount-as-money. Not a float, in a
comparison or on the wire (`docs/adr/0005`).

**Amount** — `wire.Amount`: money as it appears on the wire. It carries a
`Money`, owns the JSON shape — fixed 10 decimals, quoted — and reads either a
quoted decimal string or a bare JSON number. `Amount` on a `wire.Quote` is a
price; the size of an order is `int64` units and never an `Amount`.

**Scale** — the 10 decimal places every money value is published with, which is
what `numeric(38,10)` stores. A value with more places cannot be written and a
value with fewer reads back at a different scale, so a producer rounds to this
before it publishes and nowhere else.

**Side** — `BUY` or `SELL`. A BUY pays the ask, a SELL pays the bid.

**Quote** — one symbol's price snapshot: the freshest bid/ask a process has seen,
replaced only by a newer timestamp. `Ask` and `Bid` are exact decimals;
`AskText` and `BidText` are the spellings the producer sent, kept so a service
that forwards prices forwards what was said rather than its own rounding of it.

**Quote batch** — one `fx.quotes` message: prices that share the message's
timestamp, because they are one snapshot of the market. A batch with no usable
quote in it is an error, not a quiet market.

**Topic** — `fx.orders`, `fx.accounts`, `fx.quotes`, `fx.trades`. Identity, not
configuration: the names say who owns what, and a service's environment may
point them somewhere else (`docs/adr/0003`).

**Dead letter** — a message no service can interpret, parked on `<topic>.dlq` and
acknowledged, because a partition must never stall on garbage. `wire` owns the
spelling (`DLQSuffix`, `DLQTopic`); only `fxts_trading` dead-letters, because only
an executor can refuse a command.

**Schema version** — the shape version of an envelope and an event. Stamped on a
command when it is written; a zero version on the wire is a producer that
predates the field and is accepted, while a version this service has never heard
of is refused (`wire.ErrSchemaVersion`) rather than applied as data.

## Transport

**Seam** — `broker`: the two interfaces every service consumes from and
publishes to. Nothing above it knows about offsets, partitions as objects,
subscription types, or acknowledgment models.

**Adapter** — the Kafka or Pulsar implementation, chosen in a service's `main()`
from `MQ_KIND`. Two adapters, one seam, so a service's logic reads one way on
either broker.

**Gate** — the startup check that asks a broker which of the topics it needs
already exist, and returns a `*broker.Topics`. A Producer refuses any name the
gate did not confirm: neither transport lets a process decline to create a topic,
so the refusal has to be local (`docs/adr/0003`).

**Job** — a run of messages delivered in arrival order, with a `Commit` function.
On Kafka it is one partition's poll; Pulsar hands one message per Job and names no
partition, because a subscription decides what a key routes to.

**Commit** — the seam's word for "this work is finished". It belongs to the
Handler: called once, after the work the messages carried is done, and never for
work that could not be finished. Committing a quote batch whose closes were never
sent loses the decision, not just the message.

**Backpressure** — what blocking inside a Handler does: Kafka stops polling that
partition and Pulsar stops being asked for more, so lag grows instead of memory.
Lag growing is the intended failure mode.

**Lag** — what this instance has not consumed yet, summed per topic: records
behind the high watermark on Kafka, the subscription's backlog on Pulsar. A
stalled consumer shows here before it shows anywhere else, because an account
view goes stale quietly.

**Redelivery** — a broker delivering messages whose commit never landed, or a
message that was nacked. Routine, not an error: the natural keys absorb it, and
applying the same event twice changes nothing.

**Broadcast** — how a price feed is consumed so every instance receives every
message: a consumer group per instance on Kafka, a subscription name only this
instance uses on Pulsar. Command topics are the opposite — partitioned across
instances.

**Replay** — a message arriving again after it already succeeded, answered with
the same numbers as the first time.

## Operations

**Platform** — `config.Platform`: the settings every service reads the same way.
A service's own domain settings — its database, its ceilings, its topics — stay
in its own `internal/config`.

**Instance id** — what makes a broadcast subscription per-instance. `INSTANCE_ID`
when set, the hostname otherwise, which is already unique inside a compose
project or a namespace.

**Service** — the name a process publishes under, which prefixes every metric
name. Passed to `config.LoadPlatform` by `main`, never read from the environment:
a service that could rename itself would stop matching its own dashboards.

**Liveness** — `/healthz`: 200 whenever the process is running, whatever it has
not finished doing. Its only job is to say "restart me".

**Readiness** — `/readyz`: answers 200 only after the process has called
`debug.SetReady(true)`, and 503 before and after. A half-started process that
answers 200 on the endpoint a load balancer reads takes traffic it cannot serve.

**Metric name** — `fxts_<service>_<metric>` (`metrics.Name`). One namespace so an
alert can select the family, the service in the name so two services never publish
the same gauge about different things, and no per-account or per-symbol label: a
label cardinality like that makes `/metrics` the thing that runs out of memory.

**Integration gate** — `INTEGRATION=1` plus the `integration` build tag. A test
that reaches for a broker nobody started should skip with a sentence, not fail
with a connection error.

## Deliberately absent

**Retry, backoff, at-least-once policy** — the module reports a failure and says
nothing about what to do next. A retry budget is a service's own decision
(`docs/adr/0008`).

**Float** — no money value goes through a binary rounding anywhere in this
module, including at the edges where a decoder could quietly do it.

**`qoutes`** — not a misspelling this family tolerates. An unknown field decodes
to nothing, so a producer carrying it publishes a batch with no prices, and that
reads as a market that went quiet rather than a producer that is broken.

**Ledger** — idempotency comes from the natural keys of the rows a command
writes, not from a table of processed message ids.

**Fee, commission, slippage, swap** — no service has such a concept, so nothing
here computes one.

**User, owner, ownership** — nothing in this module asks who an account belongs
to. `user_id` is a field the wire carries and `wire` stores without opinion.
