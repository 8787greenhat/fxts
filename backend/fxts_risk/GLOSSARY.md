# Risk

The vocabulary this service uses. Code, tests, docs and issue titles use these
words for these meanings — not synonyms.

This service decides when an account has lost too much of its collateral and says
so with a `FORCE_CLOSE`. `fxts_trading` deliberately holds no opinion on that
(`docs/adr/0010`, its `GLOSSARY.md`), so the four terms below are defined here and
nowhere else in this family.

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

**Unpriced account**: an account holding a symbol this process has no fresh price
for. It is not exempt and not assumed safe — it is undecided, and gets decided when
a price arrives.

**Unknown account**: an account whose Balance this process has not been told yet.
Absence of a number is not a number of zero — a Stop-out decided against an assumed
zero would close a freshly provisioned account on its first price.

Undecided is one state with two causes: Unpriced and Unknown. Both are logged,
neither is exempt, and both are decided as soon as what's missing arrives.

## Borrowed from `fxts_trading`

These mean what that repository's `GLOSSARY.md` says they mean, unchanged: Account,
Balance, Quota, Margin, Amount, Order, Close, Realized PnL, Quote, Command, Event,
Source, Idempotency key, Replay, Redelivery, Broadcast. This service borrows the
words and the arithmetic, and invents neither.

Two of them have one meaning and two mechanisms now, because both adapters sit behind
one seam: a **Redelivery** is Kafka's records whose offset commit never landed or
Pulsar's message that was nacked, and **Broadcast** is Kafka's per-instance consumer
group or Pulsar's subscription name only this instance uses. `Job.Commit` is the seam's
word for answering either, and it is what the engine calls after the publish succeeds —
no transport acknowledges anything before that.

## Deliberately not in this vocabulary

**User**, **owner**, **ownership** — this service acts on `account_id` and never
asks who the account belongs to. `user_id` is a field the wire demands and nothing
records, not a concept here.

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
