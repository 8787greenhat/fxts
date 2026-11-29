# 5. Exact decimal money, one type

Status: accepted.

## Context

Money decides orders and stop-outs, so the arithmetic that produces an answer has to
be the same arithmetic in every service that computes or checks it. The three
repositories had reached the same conclusion — a JSON float cannot hold what
`numeric(38,10)` stores — and then implemented it three ways:

- trading published `shopspring/decimal` and rendered money as a fixed-scale string;
- risk parsed the same tokens into its own decimal copy;
- gateway kept the producer's literal text and checked sign through `big.Rat`,
  because forwarding a price means forwarding what the producer wrote rather than a
  rounding of it.

Two more things had drifted at the same edge:

- **Scale.** The wire says 10 decimal places, because that is what Postgres stores. A
  producer that published `"1.5"` and a consumer that compared against
  `"1.5000000000"` were describing one value with two strings, and
  `decimal.String()` drops trailing zeros, so a value that round-tripped through a
  string did not look like itself.
- **The quote batch.** The original spec's field was `qoutes`. An unknown field
  decodes to nothing, so a producer carrying the misspelling publishes a batch with
  no prices, and a consumer that accepted an empty batch read that as a market that
  went quiet. Trading tolerated `qoutes` in one decoder and gateway did not; neither
  refused an empty batch as its own error.

## Decision

`wire` owns money, in one type and one shape (`docs/adr/fxts_common/0004`).

- **`wire.Money` is `decimal.Decimal`** — an alias, not a defined type, so a value
  from any decimal API is a `Money` without a conversion. No float appears anywhere
  in this module, including at the edges where a decoder could quietly introduce one.
- **`wire.Scale` is 10**, `wire.Leverage` is 10, `wire.MaxAmount` is 1 000 000 000.
  Leverage is a constant of the contract rather than a setting because it is what
  makes a margin one service computed equal to the margin another one checks;
  `MaxAmount` is the bound that keeps `price × amount / Leverage` inside the column.
- **`wire.Amount` is money as it appears on the wire.** It embeds `Money` — so it
  answers every decimal method — and owns the JSON shape: fixed-scale quoted string
  written, quoted string or bare number read, `null` refused. `null` says the
  producer had no value to send, and a balance of zero is a value; only one of them
  is what the producer meant.
- **One type for both directions.** A producer that renders `"1.5"` and a consumer
  that expects the fixed-scale spelling are the same disagreement `wire.Text` exists
  to prevent, and the type cannot be constructed in the wrong shape.
- **`Scale10` is the only rounding**, half away from zero, and it happens at the edge:
  a service rounds what it publishes, never what it computed mid-calculation.
- **`ToNumeric` / `FromNumeric` are exact.** `numeric` stores `Int × 10^Exp`, which is
  shopspring's coefficient and exponent, so nothing is rounded on the way in or out.
  A NULL, a NaN and an ±Inf are all `wire.ErrInvalid`: reading one as zero would price
  an account that has no balance at all.
- **`wire.Quote` carries both spellings**: `Ask`/`Bid` as exact decimals for anything
  that decides, `AskText`/`BidText` as sent for anything that forwards.
- **An empty quote batch is an error**, and the field is `quotes` and only `quotes`.
  A batch whose every entry was dropped for a bad symbol or a non-positive price is
  the same error: a consumer must be able to tell "this producer is broken" from "the
  market is quiet".

## Consequences

- Gateway's `big.Rat` sign checks and its text passthrough stay local. `wire.Quote`
  gives it the original text, so forwarding what the producer said needs no decoder of
  its own — but the lowercase, RFC3339-shaped JSON it answers its callers with is its
  API, not the wire.
- `Amount` embeds `Money`, so decimal methods promote through it while an `Amount` is
  not itself a `Money`: a caller passes `q.Ask.Money` where a decimal is wanted. That
  is the price of having one type own both directions, and it is cheaper than a
  conversion at every call site.
- `NewAmount` rounds to `Scale`. A producer that publishes a value with more than 10
  places is publishing a value Postgres cannot store, so rounding at the edge is the
  only place that can be corrected without a rejected batch.
- Refusing an empty batch is a behavior change for a consumer that used to accept one:
  `{"quotes": []}` now reads as a broken producer. Where that changes a deployed
  service, that service records it in its own `docs/adr/fxts_common/`.
- Money keeps its scale on the wire, so a consumer that compares two money values is
  comparing the same strings a producer wrote; assertions in tests read
  `StringFixed`/`Text`/`Exponent` rather than `String()`, which drops trailing zeros.
