# 12. The streams decode through the contract, and four refusals got stricter

Status: accepted. Changes which `fx.trades` messages reach a socket and how money is
rendered in a frame. It continues
[ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md);
[ADR-0006](0006-field-rules-live-at-the-http-edge.md) still decides where field rules
live, and [ADR-0008](0008-the-streams-are-live-only-and-store-nothing.md) still decides
what a stream keeps.

## Context

`internal/model/stream.go` used to decode trading's messages with its own struct tags
and its own rules: unmarshal into a `wireTradeEvent`, lowercase the status, lowercase
the command type, require a non-empty `account_id` and a positive timestamp. That was
a second reading of the contract, in the one place where a second reading is expensive
— the reading that decides what a caller's socket sees.

What the old edge let through was not theoretical:

- **`schema_version` was not read at all.** A message claiming a version this service
  does not speak was forwarded as if it were understood, with whatever fields happened
  to match the old struct.
- **`command_id` was not required, and not checked as an id.** An event with no
  `command_id` was forwarded — and because the dedupe ring keys on
  `command_id` plus status, the *second* such event was quieted as a duplicate of the
  first, for a key nobody had set.
- **A status or command type was accepted in any casing.** `status: "ok"` and
  `"place_order"` were lowercased into the vocabulary, so an event that a producer
  spelled differently from `fxts_trading` was indistinguishable from one that was
  canonical.
- **Money in a data block was a string, unchecked.** `"order_quote": ""` was forwarded
  as a field a caller reads as money; `"margin": 100` — a bare JSON number, which
  trading never writes — failed the struct and the whole event was refused.

Each of those is a rule about the *message*, which is the contract's to own. Two
refusals are not, and stayed: an account command is not a trade, and an event that
names no account has no connection to send it to.

## Decision

The edge calls `wire.ParseEvent` and `wire.ParseQuoteBatch`, then translates. Decoding
and structural refusal are the contract's (`fxts_common/wire/events.go`,
`docs/fxts_common/MESSAGES.md`); the frame types, the lowercasing into this API's
dialect, and the two stream-specific refusals stay in this file.

- **`wire.IsTrade` decides which command types the trade stream forwards.** `CREATE_ACCOUNT`
  and `CLOSE_ACCOUNT` are refused here rather than by being unknown to the parser,
  because they are real command types that simply are not trades: `GET /accounts` is
  the answer about an account.
- **`Event.Account()` decides whether an event can be routed**, and `wire.UserUnknown`
  is the name of the id that means "no account". The zero uuid used to be forwarded as
  an account id, which reads as an account that exists.
- **Money is rendered with `wire.Text`, at the contract's fixed scale**, from the exact
  decimal the parser produced. A frame's money is the contract's money rather than a
  producer's text, which is what makes `docs/fxts_gateway/API.md`'s promise of a decimal string
  true regardless of who wrote the message. Prices on the quote stream keep their
  passthrough — `wire.Quote.AskText` and `BidText` are the producer's own bytes, so a
  gateway does not forward its own rounding of a price it did not set.
- **`docs/fxts_gateway/API.md` remains the caller-facing shape.** The contract's spellings
  (`OK`, `PLACE_ORDER`, canonical uuids) are translated at this edge into `ok`,
  `place_order`, and this API's `side`, which is
  [ADR-0006](0006-field-rules-live-at-the-http-edge.md)'s rule with the same reasoning
  as before.

## Consequences

Four things a caller could previously observe stopped happening, and one thing it
could not observe became possible:

1. **A message with a `schema_version` other than `1` is refused** and counted as
   `fxts_gateway_messages_refused_total{topic}` instead of being forwarded. A future
   trading is a gateway that says nothing rather than one that says something wrong.
2. **An event with no `command_id`, or one that is not a uuid, is refused.** Nothing is
   deduped on an id nobody set, so an event missing its id no longer silently
   suppresses a later event also missing its id.
3. **A status or command type must be canonical.** `fxts_trading` writes `OK` and
   `PLACE_ORDER`; a message that spells them otherwise now costs a warn line and a
   counter rather than a frame.
4. **A data block's money must parse, and a number is accepted.** `"order_quote": ""`
   is refused instead of forwarded as an empty money field; `"margin": 100` is read as
   `100.0000000000` instead of losing the event.
5. **A money text with fewer decimals is forwarded at the contract's scale.** Trading
   renders through `wire.NewAmount`, so messages it produces already arrive fixed at 10
   places and frames are byte-identical. For anything else — a hand-published message,
   a tool that writes `1.08512` — the frame now says `1.0851200000`. Same value,
   different text: a caller that compared a frame's money string against its own
   rendering of a price should compare the value, not the string. Quote frames are
   unaffected, for the reason above.

Also:

- **`account_id` in a frame is now the canonical uuid text.** Trading writes it
  canonically, so frames it produces are unchanged; a message that wrote an id in some
  other form is now refused rather than forwarded in that form, and this is also what
  makes the hub's routing key the contract's id rather than a string that could differ
  from it.
- **A quote batch with no usable price is refused by the parser**, which is the same
  refusal the hub made when it counted the entries itself. What changed is that it is
  counted (`messages_refused_total`) and worded by the contract, so the two services
  that read `fx.quotes` say the same thing about the same message.
- **Symbol and price rules are the contract's**, so a symbol the gateway accepts and
  trading refuses is no longer possible (`docs/adr/fxts_common/0004`). `DistinctBatch`
  stays here: the contract deliberately does not dedupe a batch, because a risk engine
  reading a repeated symbol wants to see the repetition.
- **On the publishing side, the envelope now carries `"schema_version": 1`** where it
  carried none. `fxts_trading` accepts both (`0` means version 1), so nothing on the
  topic breaks; what it buys is that trading can refuse a gateway on a version it does
  not speak, rather than filling an order from a payload it half-understood.
- **The amount ceiling is `wire.MaxAmount`, one value for all three services**
  (`1_000_000_000`), replacing `model.MaxOrderAmount`. A request above it answers the
  same `422` as before.
- **`cmd/accountctl --balance` now refuses a seed above `wire.MaxAmount`**, which the
  old validator did not: it checked shape and sign only. Trading refuses such a balance
  on its own CHECK, so an operator used to get a published command that could never be
  applied; now the terminal says so before anything is published. The seed is rendered
  as contract money, so what reaches `fx.accounts` is `1000.5000000000` rather than
  whatever the operator typed.
- **The frame vocabulary is unchanged**: `trade_event`, `quote_batch`,
  `quote_snapshot`, `status`, and the field names within them. A caller written against
  `docs/fxts_gateway/API.md` needs no change.
