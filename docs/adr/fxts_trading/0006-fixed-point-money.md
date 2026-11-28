# 6. Fixed-point money, end to end

Status: accepted.

## Context

A trading service that adds and subtracts balances cannot tolerate binary floating
point: `0.1 + 0.2 != 0.3` is not a rounding nit here, it is an account that does not
add up, and the error accumulates across thousands of closes. JSON numbers are IEEE
754 doubles by default in Go, so "we use decimals in Go" is not enough if a number
passes through `float64` on its way in or out.

Postgres has three money-shaped types: `numeric` (exact, arbitrary scale), `money`
(currency-specific, useless for USD-denominated FX in this shape) and the float types.
Only `numeric` matches a decimal in Go exactly.

## Decision

Exact decimal arithmetic everywhere, with a fixed scale of 10 decimal places at every
boundary.

- Go: `shopspring/decimal`, wrapped as `model.Money`, an alias of `decimal.Decimal`.
  There is no float64 anywhere in the money path, and none in the parse path either:
  money is read from `json.RawMessage` as text, never through a float.
- Postgres: `numeric(38, 10)` for every money column. 10 fixed decimals, exact
  decimal storage.
- `internal/model` owns the conversion, in `money.go`: `FromInt`, `FromNumeric`,
  `ToNumeric`, `Text`. `Text` renders exactly 10 decimals, which is what the wire
  carries. Deliberately absent: `FromText`. Parsing money is the package's job, and
  a test helper that parses a decimal string is not the same thing — tests use
  `decimal.RequireFromString`.
- `amount` is integer units, not money: greater than zero and at most `model.MaxAmount`
  (1e9). Leverage is fixed at 10, so `margin = price × amount / 10`, exactly.
- All money is USD. Prices are quoted at up to 5 decimal places on the wire; the
  parser accepts any positive decimal and does not enforce that, because a producer
  that quotes more precision is not our bug to enforce.

## Consequences

- What we write is what we read back, byte for byte, so a replay can report the stored
  row as the answer without recomputing anything (ADR-0001).
- The arithmetic stays inside the scale by construction: a price at 5 decimals times an
  integer amount divided by 10 is at most 6 decimals, and a realized PnL is a price
  difference at 5 decimals times an integer amount, so at most 5. `numeric(38, 10)` is
  above every value the wire can produce, so Postgres never rounds our money.
- The one place rounding can happen is an operator-supplied `balance` or `delta` with
  more than 10 decimals: Postgres rounds at the storage boundary rather than refusing.
  The event then reports the stored value, which is the value that is true.
- Scale is not significance: a decimal keeps the scale it was parsed with, so
  `"1.08500" != "1.085"` as printed strings. Tests assert equality with
  `.Equal(decimal.RequireFromString(...))`, never against a printed string, and only
  event fields — which are rendered by `Text` — are compared as strings.
- The fixed scale sets a floor on real orders. A margin below 1e-10 is stored as zero
  and violates `orders_margin_check`; the smallest realistic case is 1 unit at a price
  of `0.00001`, giving a margin of `0.000001`. Anything smaller is not a tradeable
  order and is refused as `VALIDATION` before it reaches the database, because
  `prepare` requires a positive margin.
- Nothing rounds toward zero, away from zero, or half-to-even, because nothing needs
  rounding: no fees, no slippage, no partial fills. If a fee is ever introduced, this
  ADR is the place the rounding rule has to be decided — and it has to be decided, not
  inherited from a float.
