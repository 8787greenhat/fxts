# Risk

The vocabulary this service uses. Code, tests, docs and issue titles use these
words for these meanings — not synonyms.

This service decides when an account has lost too much of its collateral and says
so with a `FORCE_CLOSE`. `fxts_trading` deliberately holds no opinion on that
(`fxts_trading/docs/adr/0005`, `fxts_trading/GLOSSARY.md`), so the terms below are
defined here and nowhere else in this family. The words the wire defines — Command,
Event, Status, Code, Money, Amount, Quote, Topic — are in `fxts_common/GLOSSARY.md`,
and `fxts_common/docs/MESSAGES.md` is their source of truth.

## Language

**Equity**: what an account is worth right now — `Balance` plus the Unrealized PnL
of every open position. Balance alone is what the account is worth if it closes
nothing.
_Avoid_: net asset value, capital, assets

**Unrealized PnL**: what a position would realize if it closed at the freshest
price this process holds — the move from the price it opened at to that price,
times the Amount, inverted for a short. It is a guess about a close that has not
happened; Realized PnL is the one that has.
_Avoid_: profit, unrealized profit, floating PnL, mark-to-market

**Used Margin**: the collateral still locked by an account's open positions — the
sum of their Margin. `Balance − Used Margin` is Quota, which trading owns; this
service sums Margin only to build a denominator.
_Avoid_: free margin (that is Quota), exposure

**Margin Level**: `Equity / Used Margin`, a ratio rather than a percentage. An
account at `1.0` holds exactly enough Equity to cover its collateral; below that it
has lost more than it has put up. An account with no open positions has no Margin
Level at all — nothing to divide by, nothing to decide.
_Avoid_: margin ratio, margin percent, health factor

**Stop-out**: closing every position of an account whose Margin Level has reached
the Stop-out level. The decision is this service's; the close itself is trading's,
and a Stop-out can be refused exactly as any other close can.
_Avoid_: liquidation, forced closure, margin call, stop-loss

**Stop-out level**: the Margin Level at or below which an account is stopped out.
One number for every account and symbol; there is no second warning threshold,
because a warning no one acts on is a number with no consequence.
_Avoid_: margin-call level, liquidation threshold

**Advisory view**: what this process holds about trading's book — the last snapshot
plus the events since it. It may be consulted and never decided with: trading
re-checks its own quota guard when the `FORCE_CLOSE` arrives, so a view a fraction
behind is refused and retried rather than overdrafting anything (`docs/adr/0001`,
`docs/adr/0002`). The term is the family's and is defined in
`fxts_common/GLOSSARY.md`. The old word for it here was *pre-check*, which described
the thing this service must not do.
_Avoid_: pre-check, local decision, cache (the price cache is an input, not the view)

**Unpriced account**: an account holding a symbol this process has no fresh price
for. It is not exempt and not assumed safe — it is undecided, and gets decided when
a price arrives.

**Unknown account**: an account whose Balance this process has not been told yet.
Absence of a number is not a number of zero — a Stop-out decided against an assumed
zero would close a freshly provisioned account on its first price.

Undecided is one state with two causes: Unpriced and Unknown. Both are logged,
neither is exempt, and both are decided as soon as what's missing arrives.

## Shared with the other two services

The words the wire defines live in `fxts_common/GLOSSARY.md` and mean what it says
there, unchanged: Command, Command Envelope, Event, Status, Code, Source, Money,
Amount, Scale, Quote, Quote batch, Topic, Replay, Redelivery, Broadcast, Advisory
view. `fxts_common/docs/MESSAGES.md` is their source of truth and `fxts_common/wire`
is what enforces them — this service reads and writes them through that package, so
it cannot drift from them by hand.

Money is `wire.Money`, fixed at `Scale` — 10 decimal places, which is what
`numeric(38,10)` stores and what a status event publishes (`fxts_common/docs/adr/0005`).
The size of an order is `int64` units and never an `Amount`.

Two of the borrowed words have one meaning and two mechanisms, because both
transports sit behind `fxts_common/broker`: a **Redelivery** is Kafka's records whose
offset commit never landed or Pulsar's message that was nacked, and **Broadcast** is
Kafka's per-instance consumer group or Pulsar's subscription name only this instance
uses. `broker.Job.Commit` is the seam's word for answering either, and it is what the
engine calls after the publish succeeds — no transport acknowledges anything before
that.

The book's own words — Account, Balance, Quota, Margin, Order, Close, Realized PnL —
mean what `fxts_trading/GLOSSARY.md` says they mean. This service borrows the words
and the arithmetic, and invents neither.

## Deliberately not in this vocabulary

**User**, **owner**, **ownership** — this service acts on `account_id` and never
asks who the account belongs to. `user_id` is a field the wire demands and nothing
records: a `FORCE_CLOSE` carries `wire.UserUnknown`, the contract's named no-owner id
(`docs/adr/0002`), and an event that arrives with a real one is skipped as something
that should not have reached this topic.

**Margin call** — there is one threshold and it ends in a close. Trading says the
risk engine decides; this is that decision, with no earlier stage.

**Fee**, **commission**, **slippage**, **swap** — neither service has such a
concept, so Equity is Balance plus PnL and nothing else.

**Currency**, **quote unit** — there is one unit of money in this family. Price,
Amount, Margin, Balance and Equity are all in it, so Margin Level divides cleanly
across a multi-symbol account. No symbols table and no currency column exist to
convert through.

**Partial close** — a position closes wholly or not at all: `closes.order_id` is
unique and an Order's status is `OPEN` or `CLOSED`. There is no remaining quantity
to track.

**Leverage** — trading's fixed divisor of 10, with no per-symbol table. This service
never recomputes Margin from a price: the order row already carries what was locked.

**Close order** — when an account is stopped out every position is closed at once,
in no particular order. Which one trading closes first is trading's business.
