# 17. An account with nothing open reports a zero margin, not an empty string

Status: accepted. Changes what `GET /accounts` answers for one field —
`used_margin` — for a provisioned account with no open order. It is not an adoption
change: this is the shape the edge answered before
[ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md)
and the one it answers now. [ADR-0002](0002-ownership-lives-in-the-gateway.md) still
decides what this service reads from `fxts_trading` and what it decides itself.

## Context

`GET /accounts` joins two halves: the binding this service owns, and the money state read
from trading's views. The margin is the second half's aggregate — `gateway_orders` summed
over the caller's accounts, grouped by account:

```sql
SELECT account_id, count(*)::bigint, coalesce(sum(margin), 0)::text
  FROM gateway_orders
 WHERE status = 'OPEN' AND account_id = ANY($1)
 GROUP BY account_id
```

A `GROUP BY` reports only the accounts that have an open order. An account with nothing
open has no group, so the map has no entry for it — and the service looked it up with
`totals[accountID]`, which yields the zero value of the struct. Half of that is the right
answer and half is not: `OpenOrders` is `0`, which is true, and `UsedMargin` is `""`,
which is the empty string a Go string starts as rather than a money value. This is what a
live run answered on 2026-11-28 for an account whose only order had been closed:

```json
{"account_id": "01a21e84-…", "alias": "docs3", "status": "active",
 "balance": "1000003.3700000000", "quota": "1000003.3700000000",
 "open_orders": 0, "used_margin": "", "provisioned": true}
```

Three things make that a bug rather than a style choice:

- `docs/fxts_gateway/API.md` promises that money is a decimal string at the contract's fixed 10
  decimals (`docs/adr/fxts_common/0005`). `""` is not a decimal string, and it is the one
  money field on the API that was not.
- A caller that parses money the way the contract does cannot read it: `wire.ParseJSON`
  refuses an empty value as invalid, deliberately, because a money field with no value is
  a different statement from a money field of zero. So the field that means *zero*
  answers with the spelling the contract reserves for *unknown*.
- The two spellings of absence in one response are indistinguishable to a client.
  `balance` and `quota` are `null` when trading has no row yet — a real absence
  ([ADR-0002](0002-ownership-lives-in-the-gateway.md) says so). An empty `used_margin`
  reads like a third kind of absence that does not exist.

## Decision

**The repository keeps answering what the view groups, and the service decides zero.** An
entry per requested account, seeded at zero, would have been the smaller diff, but it
makes the repository claim a row the view does not publish, and it makes an id this service
never binds answer as an account with nothing open. The view publishes orders, not
aggregates; the aggregate's absence is the honest report, and the place that publishes a
money field is the place that turns that absence into the contract's zero.

- `service.zeroMargin` is `wire.Text(wire.Zero)` rather than a literal, so the spelling
  comes from the contract's scale rather than from this file.
- `renderAccount` substitutes it when the aggregate came back empty, for a provisioned
  account only: an unprovisioned account still answers `null` for all four money fields,
  because zero there would be a balance.
- `repo.OpenTotals` documents its side of the split: an entry, when present, always holds
  money text at the contract's scale, and an account with nothing open has no entry.

## Consequences

- `used_margin` changed for every provisioned account with no open order: `""` became
  `"0.0000000000"`, which is what a live run answers now. A caller that compared that
  field to `""` stops working — and that comparison was already wrong for an account that
  had margin, so the safer reading was always "is this a money string".
- The fix is one `if` in `internal/service/accounts.go`, which is where the promise in
  `docs/fxts_gateway/API.md` is actually kept; the SQL and the view are untouched, so trading's
  published contract is unaffected.
- `internal/service/accounts_test.go` has `TestAccountsListReportsZeroMargin`, which pins
  the field through the fake reader rather than through a database.
  `internal/repo/views_test.go` still asserts that an id the gateway never binds is absent
  from the aggregate map — the repository's answer is deliberately unchanged.
- `GET /orders` is unaffected: it reads order rows, which exist or do not, and has no
  aggregate to be absent over. `docs/fxts_gateway/API.md` and `docs/fxts_gateway/DATABASE.md` describe both shapes.
