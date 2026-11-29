# 4. `wire` owns the message contract

Status: accepted.

## Context

Three repositories each had a `model` package that spelled the same wire: trading's
`internal/model` was the one `docs/fxts_common/MESSAGES.md` described, risk's was a copy with
`uuid.UUID` fields where trading used strings, and gateway's was a third version
with no `schema_version` at all on its envelope and its own HTTP vocabulary
alongside.

The drifts were not hypothetical — each one changes what a service concludes:

- **`command_id` and the id fields** were `string` in trading's wire struct and
  `uuid.UUID` in gateway's and risk's domain structs, so each service parsed the
  same bytes differently and each had its own idea of what an unparseable id costs.
- **`account_id` on an event** was a string with `omitempty` in risk. Absent means
  "no account could be named", and the zero UUID reads as an account someone could
  look up; an empty string is a third answer to the same question.
- **Error codes** were duplicated, so a code one service emitted and another had
  never seen was classified by whichever copy the reader happened to import.
- **`schema_version`** existed on events and on risk's commands, and on nobody's
  published bytes: nothing stamped it and nobody refused a version it could not
  name.
- **Money** had three representations (`docs/adr/fxts_common/0005`).
- **Topic names** were constants in two repositories and environment-only in one.

Two services that disagree about one field name are two services where one answers a
command the other never believes it sent, and the disagreement surfaces as a position
that exists in one process's view of the book and not in the other's.

## Decision

`wire` is the only place a field name, a command type, a source, an error code, or a
topic name is spelled.

- **The envelope** is `wire.Command`, built only by `wire.NewCommand` — which stamps
  `schema_version`, mints `command_id`, and uses the publisher's own clock. A
  producer that stamps a timestamp by hand is a producer whose commands get refused
  as stale, and a producer that mints `command_id` per retry has quietly changed what
  the id means.
- **`schema_version`** is stamped when writing and checked when reading. Zero is
  accepted: a producer that predates the field is not a producer speaking a
  different shape. Any other unknown version is `wire.ErrSchemaVersion`, which is
  deliberately not a `Reject` — a version skew is not a business rejection, and
  answering one as if it were tells the caller their order was wrong.
- **Ids are `uuid.UUID`**, and `Event.AccountID` is a `*uuid.UUID` with `omitempty`:
  nil means no account could be named, and `Event.Account()` returns
  `(uuid.UUID, bool)` so a reader decides what to do rather than defaulting to zeroes.
- **`Event.Data` is `json.RawMessage`**, with a parser per shape —
  `PlaceOrderData`, `CloseData`, `AccountData` — and each refuses what a reader would
  otherwise apply blind: a position with no `order_id` to close, no `symbol` to
  remove, or an `order_quote` of zero.
- **The code vocabulary is closed** (`wire.Code`), with `Retriable()` and
  `ClockFault()` on it. An unknown code is permanent by default: for a reader that
  holds positions, dropping one that could still be closed is worse than holding one
  too long.
- **Topic-name constants are identity, not configuration.** `wire.TopicOrders` and
  its three siblings, plus `DLQSuffix` and `DLQTopic`, so the spelling exists once.
  Consumer group and subscription names stay per service and per instance: they are
  what distinguishes one process from another, not what identifies the topic.
- **`CommandTopics`** says where each command type belongs; a command on the wrong
  topic is a producer publishing somewhere it does not own, not a command the
  executor owes an answer to.

## Consequences

- The three `internal/model` packages lose their wire half. What stays local is
  what only that service means: gateway's lowercase statuses and RFC3339 timestamps
  at its HTTP edge, trading's batch and guard vocabulary, risk's stop-out terms.
- Commands now carry `schema_version`. Trading ignores a field it does not know, so
  the change is additive on the wire and needs no coordination between releases;
  gateway's and risk's publishers gain it by calling `wire.NewCommand`.
- `docs/fxts_common/MESSAGES.md` moves here and becomes the source of truth, with `wire` as what
  enforces it. `fxts_trading`'s own copy of it becomes a pointer rather than a second
  copy of the same rules.
- A reader that was previously permissive becomes strict — an unknown
  `command_type` on `fx.trades` is now refused rather than applied with a half-read
  data block. Where that changes what a deployed service does, the repository whose
  behavior changed records it in its own `docs/adr/fxts_common/`.
- Adding a field is backward compatible and does not bump `schema_version`; removing
  one or changing what it means does, and every service has to be able to say it
  does not speak that version before it reads one.
