# Glossary

The vocabulary the whole `fxts_*` family uses — `fxts_common`, `fxts_trading`,
`fxts_risk`, `fxts_gateway`. Code, tests, docs and issue titles use these words for
these meanings, not synonyms. A word defined here means the same thing in every
package. A meaning that belongs to one service is marked with that service's name
inside the entry rather than parked in a file of its own, because the drift this
family is careful about is a word meaning one thing in one package and another in the
next: two spellings of one money field, three definitions of a broker seam, `/healthz`
meaning "ready" in one service and "alive" in another.

Three conventions. Where the wire contract defines a term, this file points at
`docs/fxts_common/MESSAGES.md` rather than restating it — that document is the source of
truth and `wire` is what enforces it. A path inside one service is written from that
service's directory, so `internal/handler/routes.go` in a gateway document is
`backend/fxts_gateway/internal/handler/routes.go`; a path that crosses services is written
from the repository root, so `docs/adr/fxts_trading/0012` and `backend/fxts_common/README.md`.
A package is named by its directory, so `fxts_common/broker` is
`backend/fxts_common/broker`. An ADR is named by number, so `docs/adr/fxts_trading/0010` is
`docs/adr/fxts_trading/0010-a-batch-validates-before-it-writes.md`.

One disagreement is worth naming up front, because it is the only one: money and time
have two spellings and one meaning each. `fxts_trading` stores statuses uppercase and
timestamps as Unix nanoseconds; `fxts_gateway` answers lowercase and in RFC 3339. The
translation happens at the gateway's edge, never in a query.

## The wire

**Command** — one Command Envelope on a command topic, carrying exactly one
`command_type`. An instruction to change state, not a question. Every command is
answered by exactly one event on `fx.trades`.

**Command Envelope** — the wrapper every command shares: `command_id`, `command_type`,
`source`, `timestamp`, `payload`. `wire.Command` is its only Go shape, and
`wire.NewCommand` is the only way to make one: a producer that stamps a timestamp by
hand is a producer whose commands get refused as stale.
_In `fxts_gateway`_ — a command is built at publish time with a payload keyed by
`account_id`, so one account's commands keep their order on one partition.

**Event** — the status message about one command: `OK`, `REJECTED` or `FAILED`, with
`command_id` echoed back. It describes what happened to a command; the durable record is
the database row the command wrote.
_In `fxts_gateway`_ — the same event reaches a caller as a *trade event*, translated at
the edge.

**Command id** — the envelope's correlation id, and the key of the event a command
produces. It identifies a *publish attempt*, not a request: a retry after a lost publish
carries a fresh `command_id` and the same natural keys.
_In `fxts_gateway`_ — a fresh UUIDv7 per publish attempt, logged once and never stored or
returned, so a client that never received its `202` has nothing to retry with. Trading's
idempotency key is the payload's natural key, never this.
_In `fxts_risk`_ — fresh per attempt, deliberately, while the `close_id` it reuses across
retries is the one thing this service owns.

**Idempotency key** — the natural key a command carries: `account_id`, `order_id`,
`close_id`. Always caller-supplied, so a redelivered command collides with what it
already wrote instead of writing twice. Nothing in `fxts_common` mints one; whoever owns
the order mints its id.

**Source** — who published a command (`wire.Source*`). Attribution, not a capability:
the only thing a value grants is that `FORCE_CLOSE` is honored from `RISK_ENGINE`. A
client never sends it.
_In `fxts_gateway`_ — `GATEWAY_USER`, `GATEWAY_ADMIN` or `ACCOUNTCTL`, read from
`users.role` on its own database at publish time, never from a token claim and never from
a request field, so a demotion changes the `source` on the command rather than the token.
_In `fxts_trading`_ — it names the publisher and grants nothing.

**Status** — the outcome of a command: `OK` means durable, `REJECTED` means a rule
refused it and replaying cannot help, `FAILED` means infrastructure refused it and
replaying may help.
_In `fxts_gateway`_ — lowercase on the wire it answers with: `ok`, `rejected`, `failed`.
`ok` says the command took effect — an order opened, or a close applied — never that a
position is gone.

**Code** — the machine-readable reason on a non-OK event (`wire.Code`). The vocabulary is
closed on purpose: a code a reader has never seen is classified as permanent, and for a
risk service that means dropping a position that could still be closed.
`Code.Retriable()` is the classification every reader agrees to, and its retriable set is
`QUOTE_STALE`, `NO_QUOTE`, `INTERNAL`, `STALE_COMMAND` and `FUTURE_TIMESTAMP`: everything
else is permanent, an empty code included. An infrastructure failure always carries
`INTERNAL`, because replaying is the only thing that can fix it.

**Advisory view** — a number a process may consult and never decide with. The rule is the
family's: an in-memory number must never refuse what the database would accept, or accept
what it would refuse. The old word for it was *pre-check*, which described the thing these
services must not do.
_In `fxts_gateway`_ — `POST /orders` reads one before publishing, and trading's guard is
what decides; this service holds no account state at all.
_In `fxts_risk`_ — the last snapshot plus the events since it, about trading's book.
Trading re-checks its own quota guard when the `FORCE_CLOSE` arrives, so a view a fraction
behind is refused and retried rather than overdrafting anything.
_In `fxts_trading`_ — none, and none is allowed: the guard inside the transaction is the
only place quota is judged.
_Avoid_: pre-check, cache (a *quote snapshot* is an input, not a view), local decision

**Money** — `wire.Money`, the exact decimal every value in this family is measured in:
balance, quota, margin, price, amount-as-money. Not a float, in a comparison or on the
wire (`docs/adr/fxts_common/0005`).
_In `fxts_trading`_ — `numeric(38,10)`.
_In `fxts_gateway`_ — read as `col::text` and answered as a JSON string with ten decimals.
On the streams it is `wire.Money` rendered back with `wire.Text`.

**Amount** — `wire.Amount`: money as it appears on the wire. It carries a `Money`, owns
the JSON shape — fixed 10 decimals, quoted — and reads either a quoted decimal string or a
bare JSON number. An `Amount` on a `wire.Quote` is a price; the size of an order is `int64`
units and never an `Amount`.

**Scale** — the 10 decimal places every money value is published with, which is what
`numeric(38,10)` stores. A value with more places cannot be written and a value with fewer
reads back at a different scale, so a producer rounds to this before it publishes and
nowhere else.

**Side** — `BUY` or `SELL`. A BUY pays the ask, a SELL pays the bid.

**Quote** — one symbol's price snapshot: the freshest bid/ask a process has seen, replaced
only by a newer timestamp. `Ask` and `Bid` are exact decimals; `AskText` and `BidText` are
the spellings the producer sent, kept so a service that forwards prices forwards what was
said rather than its own rounding of it.

**Quote batch** — one `fx.quotes` message: prices that share the message's timestamp,
because they are one snapshot of the market. A batch with no usable quote in it is an
error, not a quiet market.

**Topic** — `fx.orders`, `fx.accounts`, `fx.quotes`, `fx.trades`. Identity, not
configuration: the names say who owns what, and a service's environment may point them
somewhere else (`docs/adr/fxts_common/0003`).

**Dead letter** — a message no service can interpret, parked on `<topic>.dlq` and
acknowledged, because a partition must never stall on garbage. `wire` owns the spelling
(`DLQSuffix`, `DLQTopic`), and only `fxts_trading` dead-letters: it is the only process
that decides a message is unusable, so those names are only ever produced from there.
Risk and gateway drop what they cannot parse and count it, because a second writer would
make it ambiguous who parked the entry.

**Schema version** — the shape version of an envelope and an event. Stamped on a command
when it is written; a zero version on the wire is a producer that predates the field and is
accepted, while a version this service has never heard of is refused
(`wire.ErrSchemaVersion`) rather than applied as data.

## Transport

**Seam** — `fxts_common/broker`: the two interfaces every service consumes from and
publishes to. Nothing above it knows about offsets, partitions as objects, subscription
types, or acknowledgment models.

**Adapter** — the Kafka or Pulsar implementation, chosen in a service's `main()` from
`MQ_KIND`. Two adapters, one seam, so a service's logic reads one way on either broker.
No kind is a default: an unset `MQ_KIND` is a deploy that left a variable out. The
variable's name and its values are the same in all three services, so one deploy file sets
all of them.

**Gate** — the startup check that asks a broker which of the topics it needs already exist,
and returns a `*broker.Topics`. A Producer refuses any name the gate did not confirm:
neither transport lets a process decline to create a topic, so the refusal has to be local
(`docs/adr/fxts_common/0003`). The result is the *verified topics* — the set every producer
and consumer in that process must name a member of. Nothing creates a topic: on Pulsar a
topic conjured by a client's metadata fetch arrives non-partitioned, which breaks trading's
partitioning silently rather than loudly.

**Job** — a run of messages delivered in arrival order, with a `Commit` function. On Kafka
it is one partition's poll; Pulsar hands one message per Job and names no partition,
because a subscription decides what a key routes to.

**Commit** — the seam's word for "this work is finished". It belongs to the Handler: called
once, after the work the messages carried is done, and never for work that could not be
finished. Committing a quote batch whose closes were never sent loses the decision, not
just the message. No transport acknowledges anything before it.

**Backpressure** — what blocking inside a Handler does: Kafka stops polling that partition
and Pulsar stops being asked for more, so lag grows instead of memory. Lag growing is the
intended failure mode.

**Lag** — what *this instance* has not consumed yet, summed per topic: records behind the
high watermark on Kafka, the subscription's backlog on Pulsar. A stalled consumer shows
here before it shows anywhere else, because an account view goes stale quietly. It means
"this instance is behind" rather than "the topic is behind", because the groups are
per-instance, and it only exists because offsets are committed at all.

**Redelivery** — a broker delivering messages whose commit never landed, or a message that
was nacked. Routine, not an error: the natural keys absorb it, and applying the same event
twice changes nothing.

**Broadcast** — how a price feed is consumed so every instance receives every message: a
consumer group per instance on Kafka, a subscription name only this instance uses on
Pulsar. Command topics are the opposite — partitioned across instances.
_In `fxts_gateway`_ this is *fan-out*: every instance receives every message under its own
group or subscription name, and the split into connections happens inside that one
process. A shared group would hand each instance a fraction of a topic, and a stream that
is silently partial is not a stream.

**Replay** — a message arriving again after it already succeeded, answered with the same
numbers as the first time.

## Operations

**Platform** — `config.Platform`: the settings every service reads the same way — broker
kind and endpoints, instance id, debug port. A service's own domain settings — its
database, its ceilings, its topics — stay in its own `internal/config`.

**Instance id** — what makes a broadcast subscription per-instance. `INSTANCE_ID` when set,
the hostname otherwise, which is already unique inside a compose project or a namespace.

**Service** — the name a process publishes under, which prefixes every metric name. Passed
to `config.LoadPlatform` by `main`, never read from the environment: a service that could
rename itself would stop matching its own dashboards.

**Operational port** — `DEBUG_PORT`: `/healthz`, `/readyz`, `/metrics` and `/debug/pprof`.
It is not the port a proxy routes, and nothing operational is answered on the caller's
port. Trading's default is `8081`, risk's is `8083`, and gateway's is `8084` beside its API
on `8080`. `HOST` selects the address that answers.

**Liveness** — `/healthz`: 200 whenever the process is running, whatever it has not
finished doing. Its only job is to say "restart me". Anything it could report about the
market — stale prices, unpriced accounts — belongs on `/metrics`, where it can be alerted
on, because a restart cannot fix it.

**Readiness** — `/readyz`: 200 only after the process has called `debug.SetReady(true)`,
and 503 before and after. A half-started process that answers 200 on the endpoint a load
balancer reads takes traffic it cannot serve. What counts as finished differs by service,
and each service names it: gateway means both databases answered, the topics verified, both
consumers started and the API listening, and withdraws readiness first on SIGTERM, before
the drain window; trading means the database, the schema and the broker clients; risk means
the startup gate passed and the book being watched.

**Metric name** — `fxts_<service>_<metric>` (`metrics.Name`). One namespace so an alert can
select the family, the service in the name so two services never publish the same gauge
about different things, and no per-account or per-symbol label: a label cardinality like
that makes `/metrics` the thing that runs out of memory. The metrics that matter most are
the ways a service fails quietly — for gateway, a stream-slot ceiling nobody can see from
outside, frames dropped to a client that stopped reading, and a consumer that stopped being
handed messages (`docs/adr/fxts_gateway/0013`).

**Integration gate** — `INTEGRATION=1`, plus the `integration` build tag where a test
reaches for a broker. A test that needs infrastructure nobody started should skip with a
sentence, not fail with a connection error, and the sentence is the same in all three
services (`docs/adr/fxts_gateway/0014`).

## The book

**Account** — a trading account owned by one `user_id`, identified by a caller-supplied
`account_id`. Holds `balance` and `quota`, and may hold open orders. Soft-deleted, never
hard-deleted. Its `status` is the whole state here: `ACTIVE` accepts commands, `DELETED`
accepts none and keeps every row it ever wrote. Who the owner *is*, and whether that user
exists, is the gateway's decision (`docs/adr/fxts_trading/0009`).

**Binding** — one `account_bindings` row in the gateway's database: its decision that a
`user_id` owns an `account_id`, plus what they call it. The only place ownership lives, and
the only thing the gateway writes about accounts (`docs/adr/fxts_gateway/0002`). It carries
no money: balance, quota and margin are trading's numbers, keyed by the same id.

**Account id** — a UUIDv7 the gateway mints in `cmd/accountctl`, and never reuses. It is
the natural key trading deduplicates on, which is why provisioning is safe to re-run and
why one id means the same account on both sides of the boundary
(`docs/adr/fxts_gateway/0005`).

**Alias** — the label a user sees in `GET /accounts`. 1 to 40 characters after trimming, no
control characters, unique per user compared case-insensitively while the case they typed is
preserved. `PUT /accounts` may change it and nothing else, and renaming a deleted account
still works: the alias is the gateway's row, so it does not inherit trading's refusal to
touch a deleted account.

**Provisioning** — attaching a trading account to a user: mint the id, insert the binding,
publish `CREATE_ACCOUNT`. `cmd/accountctl` is the only thing that starts it
(`docs/adr/fxts_gateway/0001`), and no endpoint can. Trading receives it as
`CREATE_ACCOUNT`/`UPDATE_BALANCE` and never starts one on its own.

**Unprovisioned** — a binding whose `account_id` has no row in `gateway_accounts` yet: the
command is on a topic and the consumer has not reached it. It renders as
`provisioned: false` with null money, which is a true answer rather than a zero balance the
caller would trade against.

**Deleted account** — `status: "deleted"` in trading's view. `GET /accounts` hides it unless
`?include_deleted=true`; `GET /orders` never does, because an order history that silently
lost rows when an account was deleted cannot be paged through. Nothing in the gateway can
delete an account.

**Read view** — one of `gateway_accounts`, `gateway_orders`, `gateway_closes`: the only
thing outside `fxts_trading` is allowed to read (`docs/adr/fxts_trading/0012`). Money state
keyed by `account_id`, with no identity column and no translation — timestamps stay Unix
nanoseconds and statuses stay uppercase, because a view is a projection, not a decision.
The gateway and the risk engine read through these two views under their own read-only
roles; a view that does not exist stops a service at startup, and a view that stops
answering during a request answers `503 trading_unavailable`, never an empty list and never
a missing order.

**Read pool** — the gateway's second `pgxpool`, opened with `TRADING_DATABASE_URL` as the
`fxts_gateway` role: SELECT on those views and nothing else. A write through it fails in the
database with `42501`, and `internal/repo/views_test.go` asserts that rather than trusting
the grant.

**Ownership filter** — the `account_id = ANY($1::uuid[])` clause on every gateway read, fed
from the caller's own bindings. Identity is applied before the query runs, so a view with no
`user_id` column is not a hole in it.

**Binding join** — the shape a gateway trading request takes: bindings for ownership, the
`users` row through the same join for status and role, then the views for money. It is what
makes a suspension stop an order before anything is published, and what makes a demotion
change the `source` on the command rather than the token.

**Balance** — the operator's number plus realized PnL. Opening a position does not move it:
margin is collateral, not a fee. May go negative when an operator withdraws more than the
account holds.

**Quota** — free margin: `balance` minus the margin still locked by open orders.
`PLACE_ORDER` is checked against quota and only ever moves quota. Stored rather than summed
per order, because the check is on the hot path.

**Margin** — collateral an open order locks: `price × amount / 10`, where the price is the
ask for a BUY and the bid for a SELL. Recorded on the order row so a close releases exactly
what was taken rather than recomputing it from a price that has moved.

**Order size** — the `amount` field of a `PLACE_ORDER` payload: integer units, greater than
zero, at most `wire.MaxAmount` (1e9). Not money, so never a decimal and never a
`wire.Amount` — the two share a name on the wire and nothing else, which is why the word
here is different.

**Order** — an open position, created by `PLACE_ORDER`. `status` is `OPEN` or `CLOSED`, and
that status is the close-once guard: a `CLOSED` order can never be closed again.

**Close** — the record of one position being closed, one row per order. Carries the realized
PnL (`balance_change`) — the PnL and nothing else, because the margin went back to quota,
not to balance.

**Realized PnL** — the move between the price the order opened at and the price it closed
at, times the amount, inverted for a short. The only thing a close adds to balance.

## Deciding about a command

**Who mints an id** — the gateway mints `account_id` in its provisioning script and
`order_id`/`close_id` in `POST /orders`, and trading stores them. Trading never mints one,
which is what makes a redelivered command collide with the row it already wrote rather than
write a second one.

**Where the answer comes from** — an event reports what the row says. A replay answers `OK`
from the stored numbers, not at today's price, and never a conflict
(`docs/adr/fxts_trading/0001`).

**Publish** — send one command and wait for every replica still in sync to acknowledge it, which
is not the same as the leader acknowledging: how many replicas there are to wait for is the
replication factor the topic was created with (`docs/adr/fxts_common/0011`). At most once from a
gateway process: no retry, no outbox, nothing stored (`docs/adr/fxts_gateway/0003`).

**Rate limit** — one user's ceiling on `POST /orders`: `ORDER_RATE_PER_USER_PER_SEC`
commands a second with a burst of the same size. A token bucket in memory, held by
`internal/handler` and spent before the request reaches `internal/service`, so what a
refusal guarantees is that nothing was published. Per gateway instance, not per deployment.

**Order id** — a UUIDv7 the gateway mints for a place, and the caller's own for a close.
Minting it here is the whole reason `POST /orders` can answer `202`: the client has nothing
to offer, and trading needs a key it can deduplicate on.

**Pending** — the only status `POST /orders` can honestly answer: the command reached a
topic. It ends when that command's *trade event* arrives on the caller's trade stream. A
caller that never opened one still cannot tell a refusal from an order nobody consumed,
which is the whole reason the stream exists.

**Stale price** — a quote older than `QUOTE_MAX_AGE` is not a price to trade on, it is no
price: `QUOTE_STALE`. A symbol never seen is `NO_QUOTE`. Both are refusals, not waits,
because a close priced from a stale price is a decision about money that has already moved
(`docs/adr/fxts_trading/0005`).

**Guard** — the condition a command must satisfy to apply, evaluated in SQL after the row
lock is held: account exists and is `ACTIVE`, quota covers the margin, order is `OPEN`,
account has no open orders when being deleted. On the batch path the read under the lock
*is* the guard, and the conditional write (`WHERE quota >= $1`, `WHERE status = 'OPEN'`) is
the assertion that the read was still true at the moment of writing. A guard failure is a
business answer, never a retry.

**Infra failure** — a database error that replaying can plausibly fix: serialization
(`40001`), deadlock (`40P01`), connection loss. Retried with jittered backoff; after
`RETRY_ATTEMPTS` the command is answered `FAILED`. Kept distinct from a guard failure
precisely because retrying a guard failure is pointless.

**Rollback** — a batch transaction that committed nothing because something it could not
diagnose went wrong: the guarded write affected no rows after the locked read promised it
would, a unique index the read did not see, a transaction timeout, or an account-command
guard. A refused order is *not* a rollback — the batch answers it itself, inside a
transaction that commits (`docs/adr/fxts_trading/0010`).

**Drain** — replaying a rolled-back batch one item at a time, in arrival order, so
per-account event ordering survives the rollback and each item gets its own diagnosis. A
safety net for accidents, not the road a business refusal travels.

**Flush** — one batch's work in one partition worker: places, then closes, then account
commands, each in its own transaction. Ordering matters: a close whose order was created in
the same flush must be able to see it.

**Partition worker** — one engine consuming one command topic on one instance:
`fx.orders` and `fx.accounts` each get their own. It does the work of whichever
partitions of that topic the instance owns, since a shared group splits them across
instances; every worker has its own queue, its own transactions and its own view of what
it answered, and it flushes one batch at a time.

**Field rule** — a gateway refusal decided from the value alone: its shape, its length, its
spelling, or which fields a body may name. Answered before anything is read, with
`422 validation_failed` naming the field. An operator at a terminal is held to the same
rules as a caller over HTTP, so there is one list rather than two
(`docs/adr/fxts_gateway/0006`).

**Read rule** — a gateway refusal only a lookup can decide: whether the account or order is
the caller's, whether a name or address is still free, whether the account is live, whether
the caller is over their per-second budget. Those come after the field rules, and their
answers are `401`, `403`, `404`, `409` and `429`.

**Keyset page** — `GET /orders` paging: `(created_at, order_id) DESC`, with the previous
page's last row as a strict `<` bound. The tie-break is what makes two orders written in the
same nanosecond land on one side of a boundary rather than one on each.

**Cursor** — the last row of a page, encoded as base64url of `nanos:uuid`. Opaque by
contract, and only by that contract: `internal/service/cursor.go` promises that a client
passes it back unchanged, so a client that parses it is unsupported and free to break. One
that does not decode is a field rule answered before a page is read. Absent on the last
page, and there is no offset or page number — trading keeps writing while a client pages,
and an offset can repeat or skip.

## Risk

**Equity** — what an account is worth right now: `Balance` plus the unrealized PnL of every
open position. Balance alone is what the account is worth if it closes nothing.
_Avoid_: net asset value, capital, assets

**Unrealized PnL** — what a position would realize if it closed at the freshest price this
process holds: the move from the price it opened at to that price, times the amount,
inverted for a short. A guess about a close that has not happened; realized PnL is the one
that has.
_Avoid_: profit, unrealized profit, floating PnL, mark-to-market

**Used margin** — the collateral still locked by an account's open positions: the sum of
their margin. `balance − used margin` is quota, which trading owns; risk sums margin only to
build a denominator.
_Avoid_: free margin (that is quota), exposure

**Margin level** — `equity / used margin`, a ratio rather than a percentage. An account at
`1.0` holds exactly enough equity to cover its collateral; below that it has lost more than
it has put up. An account with no open positions has no margin level at all — nothing to
divide by, nothing to decide.
_Avoid_: margin ratio, margin percent, health factor

**Stop-out** — closing every position of an account whose margin level has reached the
stop-out level. The decision is risk's; the close itself is trading's, and a stop-out can be
refused exactly as any other close can.
_Avoid_: liquidation, forced closure, margin call, stop-loss

**Stop-out level** — the margin level at or below which an account is stopped out. One
number for every account and symbol; there is no second warning threshold, because a warning
no one acts on is a number with no consequence.
_Avoid_: margin-call level, liquidation threshold

**Unpriced account** — an account holding a symbol this process has no fresh price for. Not
exempt and not assumed safe: undecided, and decided when a price arrives.

**Unknown account** — an account whose balance this process has not been told yet. Absence
of a number is not a number of zero: a stop-out decided against an assumed zero would close
a freshly provisioned account on its first price.

**Undecided** — one state with two causes: unpriced and unknown. Both are logged, neither is
exempt, and both are decided as soon as what is missing arrives.

**Empty book** — trading's `gateway_accounts` has no rows, so no account exists yet. A state of
the book rather than a fault in the read: risk watches it, says so once at startup, and stays
ready. Not an *Unknown account*, which is one account this process has not been told about
(`docs/adr/fxts_risk/0011`).
_Avoid_: empty snapshot, no rows, zero accounts

## Live streams

**Trade event** — one answer from `fx.trades`, translated for the gateway's edge: `ok`,
`rejected` or `failed`, lowercase enums, RFC 3339, money as strings. It is trading answering
a command, not a second record of it — `GET /orders` stays the record. "Complete", "fill"
and "status update" are not this word: `ok` means the command took effect, so an order that
opened and an order that closed are different events with the same status.

**Trade stream** — `/ws/trades`: one caller's own trade events, and nothing else. Which
events are its own is decided by the bindings it had when the connection opened
(`docs/adr/fxts_gateway/0007`); no account event, no other user's order, no history.

**Quote stream** — `/ws/quotes`: every quote batch, to every connection, with no scope asked
of it. A quote belongs to nobody, so the token on this stream only says which person a
connection is answering to — it grants nothing.

**Quote snapshot** — the freshest quote the gateway has seen for each symbol, younger than
the freshness window, sent once when a connection opens. A broadcast buffer and not a cache:
it holds no one's money and answers nothing about an account. A symbol it has never seen is
simply absent, which is honest rather than a price of zero.

**Frame** — what a gateway stream sends: `trade_event`, `quote_batch`, `quote_snapshot`,
`status`. Every frame names itself in `type`, and a frame is not a record of anything:
`GET /orders` is the record (`docs/adr/fxts_gateway/0008`).

**Live only** — the streams have no history of their own. No endpoint offers catch-up,
nothing is stored here, and an event published while a caller was disconnected is not
something this service will hand to them later (`docs/adr/fxts_gateway/0008`). The one thing
that changed with `docs/adr/fxts_gateway/0015` is that a group now has a committed position,
so an instance that restarts under the same `INSTANCE_ID` resumes where it stopped and may
hand a caller what the *topic* still holds from before the gap. That is the broker's memory,
not this process's, and it is bounded by the topic's retention.

**Refused message** — one a stream could not use: undecodable, not a trade, naming no
account, stamped beyond the skew window. It is counted
(`fxts_gateway_messages_refused_total{topic}`), logged, and acknowledged anyway — retrying a
message no decode will ever accept holds the topic behind it.

## Access

**Access token** — a 15-minute HS256 JWT carrying `user_id` and `scope`, verified without
touching the database.

**Refresh token** — a 7-day JWT whose `jti` is a row in `refresh_tokens`: one per user,
rotated on every refresh, deleted on logout. The only revocation the gateway has, which is
why logout stops sessions and does not stop the token in hand.

**Scope** — what an access token may do: `orders:read`, `orders:write`, `accounts:read`,
`accounts:write`. Derived from the role at issue and re-derived at refresh, checked by name
at each endpoint before any work happens, and never re-checked against the database
mid-session (`docs/adr/fxts_gateway/0004`). A missing scope is `403 scope_missing`; the
service is never reached.

**Role** — `user` or `admin` in `users.role`. It changes what a published command says about
who sent it, not what its bearer may do: both roles carry the same four scopes, and
`GATEWAY_ADMIN` grants nothing beyond `user`.

**Suspension** — `users.status = 'suspended'`, reachable today only as a database write.
Reads of one's own record still answer; every write refuses with `403 user_suspended`,
including refresh, which refuses *before* rotating so that lifting a suspension does not
require a new login.

## Money, time and status at the edge

**Timestamp** — `bigint` nanoseconds in trading's views and in its topic messages,
`timestamptz` in the gateway's own rows, `time.Time` in Go, and RFC 3339 at the API edge for
all three — HTTP responses and both streams alike.

**Receive time** (`fxts_trading`) — `recv_at`: the instant this process read the command off
the broker. Not the envelope's timestamp, which is the producer's clock, and not the commit;
`recv_at - created_at` is the queue wait. On `orders` and `closes` only, and NULL when nobody
observed one (`docs/adr/fxts_trading/0018`). _Avoid_: arrival time, received at.

**Commit time** (`fxts_trading`) — `commit_at`: the instant the transaction that created the
row returned from `COMMIT`, written by a second statement because no transaction can stamp
its own commit. `NULL` means the stamp never arrived, not that the row is not durable.
_Avoid_: durable at, persisted time.

**Status at the edge** — lowercase at the gateway: `active`, `deleted`, `open`, `closed`,
`pending`, `ok`, `rejected`, `failed`. Trading stores the first five uppercase and the last
three as `OK`/`REJECTED`/`FAILED`, and the translation happens at the seam rather than in a
query. `?status=` accepts `open` and `closed` only, because `pending` is not a row anything
can filter on and no stream takes a filter.

**Money at the edge** — `numeric(38,10)` read as `col::text` and answered as a JSON string
with ten decimals, which is the contract's fixed scale (`docs/adr/fxts_common/0005`). On the
streams it is `wire.Money`, parsed from the message and rendered back with `wire.Text` —
never a float (`docs/adr/fxts_gateway/0012`). `amount` is the exception, being integer units
of an order rather than money, and `wire.MaxAmount` is its ceiling on both this API and
trading's. A quote's `ask` and `bid` are the producer's own text: they cross the quote
stream as written, so this edge does not forward its own rounding of a price it did not set.

## Deliberately absent

Words and things this family refuses to have. Each is a decision, not an oversight.

**Pre-check** — the old name for an *advisory view*, and the thing none of these services
does. `POST /orders` validates nothing about money: no balance, no quota, no symbol
existence, because a number the gateway could check against is a copy that may be wrong in
either direction and trading's guard is the one that decides.

**Margin call** — there is one threshold, and it ends in a close. Trading holds no opinion
about margin level and clamps nothing: balance and quota may go negative, and risk says so
with a `FORCE_CLOSE`. There is no earlier stage.

**Partial close** — a position closes wholly or not at all: `closes.order_id` is unique and
an order's status is `OPEN` or `CLOSED`. There is no remaining quantity to track.

**Leverage** — trading's fixed divisor of 10, with no per-symbol table. Risk never
recomputes margin from a price: the order row already carries what was locked.

**Close order during a stop-out** — when an account is stopped out every position is closed
at once, in no particular order. Which one trading closes first is trading's business.

**Currency, quote unit** — there is one unit of money in this family. Price, amount, margin,
balance and equity are all in it, so margin level divides cleanly across a multi-symbol
account. No symbols table and no currency column exist to convert through.

**Fee, commission, slippage, swap** — no service has such a concept, so nothing computes one
and equity is balance plus PnL and nothing else.

**User, owner, ownership in the shared module** — nothing in `fxts_common` asks who an
account belongs to. `user_id` is a field the wire carries and `wire` stores without opinion.
Risk acts on `account_id` alone: a `FORCE_CLOSE` carries `wire.UserUnknown`, the contract's
named no-owner id (`docs/adr/fxts_risk/0002`), and an event that arrives with a real one is
skipped as something that should not have reached that topic. Trading carries and stores
`user_id` and never checks it — it has no `users` table and does not know what a valid user
is (`docs/adr/fxts_trading/0009`).

**Account status in the gateway** — none. `account_bindings` has no status column:
`active`/`deleted` is trading's fact about the account, read from the view.

**Client order id** — none. `POST /orders` mints the `order_id` itself, so a caller has no
idempotency key to supply and nothing to retry with (`docs/adr/fxts_gateway/0003`).

**`DELETE_ACCOUNT`** — trading has no such command, which is why no account can be unbound
and `DELETE /users/me` answers `409 accounts_exist` rather than deleting a user out from
under their positions.

**Cache** — none for trading's money: a read that reaches trading reads trading, so a
balance is as fresh as the view and an outage is visible immediately instead of being
answered from stale data. The streams hold a broadcast buffer instead — a *quote snapshot*
and the command ids of the last events — which stores nobody's state, is not consulted by
any read, and is allowed to be wrong about the market for as long as the next batch takes to
arrive.

**Retry, backoff, at-least-once policy in the shared module** — `fxts_common` reports a
failure and says nothing about what to do next. A retry budget is a service's own decision
(`docs/adr/fxts_common/0008`).

**Float** — no money value goes through a binary rounding anywhere, including at the edges
where a decoder could quietly do it.

**`qoutes`** — not a misspelling this family tolerates. An unknown field decodes to nothing,
so a producer carrying it publishes a batch with no prices, and that reads as a market that
went quiet rather than a producer that is broken.

**Ledger** — idempotency comes from the natural keys of the rows a command writes, not from a
table of processed message ids.
