# 10. A package no service imports is deleted, and the HTTP package was the first

Status: accepted.

## Context

`httpx` was written before any of the three migrations: an HTTP server with its own
listener, timeouts and a shutdown that closes rather than leaves a port nobody expects,
a JSON body decoder whose allow-list is the target struct's `json` tags, and the one
error envelope this family answers with. Its doc comments named `fxts_gateway`'s refusal
codes as the example of why the failures were sentinels rather than statuses, because the
gateway's caller API was the consumer it was written for.

None of the three services imported it:

- **`fxts_trading`** and **`fxts_risk`** serve no caller API. Their only listener is the
  operational port, which is `debug` — a server with fixed handlers and answers that are
  not anyone's contract (`docs/adr/fxts_common/0006`). Neither decodes a request body.
- **`fxts_gateway`** already had its own decoder in `internal/handler/respond.go`, and it
  kept it: the status, the code string and the message are this family's published HTTP
  contract (`docs/fxts_gateway/API.md`), and that file is where the contract and its
  implementation sit together.

So the module was publishing 361 lines and 558 lines of tests that no service imports.
The README already said an option nobody can reach is deleted rather than kept, and an
unexercised package is the same mistake at a larger scale: its promises are checked only
by its own tests, so it can drift or rot without a single service noticing, and the next
reader of the package table cannot tell that from a package in use.

Adopting it in the gateway was the other way to make it live. It would have mapped
`httpx`'s sentinels onto the gateway's existing codes, but two pairs of the gateway's
refusals are distinct messages that `httpx` reports as one sentinel each — an absent body
versus `{}`, and a body that is not an object versus an object whose values are the wrong
shape — so adoption would have changed what a caller reads, to remove a decoder the
gateway already tests against its own contract.

## Decision

- **`httpx` is deleted**, at `v0.6.0`. The module ships no HTTP server for a caller API,
  no request-body decoder, and no error envelope.
- **The general rule, stated for packages as well as options**: published surface that no
  service imports is deleted rather than kept, shimmed, or marked experimental. A package
  comes back when a consumer exists, and the consumer is what makes its promises real.
- **`membroker` stays, and it is the exception, named rather than left implied.** No
  service imports it: the three services unit-test the seam against `broker.Job` and
  `broker.Message` values plus a fake producer written in the service under test
  (`fxts_trading/internal/exec/engine_test.go`, `fxts_risk/internal/risk/engine_test.go`,
  `fxts_gateway/internal/stream/hub_test.go`), so an in-memory broker has no importer and
  is reached only from its own tests. What `httpx` and `membroker` have in common is the
  measurement; what differs is what the package is for. `httpx` was a second implementation
  of something one service already implements and publishes promises about. `membroker` is
  the seam's own semantics written down where no broker is needed — verification of a
  topic set, partition routing, `Commit`, lag — which is what an adapter is required to
  match and what an importer count cannot measure. It is kept as the readable statement of
  the seam, not as surface anyone is expected to import.
- **Old tags are unaffected.** `v0.5.0` and earlier are releases of what the module was at
  those commits (`docs/adr/fxts_common/0001`), so `httpx` is still in them and nothing a service
  pins changes shape.
- **The module's only HTTP server stays `debug`.** It is a server with a lifecycle, but
  its routes are fixed here and its answers are the operator's question "is this process
  ready", which is a family decision rather than a service's contract with a caller.

## Consequences

- The gateway's `decodeJSON` is now the family's only request-body decoder, and its
  refusals — `invalid_content_type`, `malformed_json`, `empty_body`, `field_not_allowed`,
  the byte cap in the message — stay local, because they are the gateway's contract.
- What `httpx` knew survives in that file: strict content type with no guessing, a capped
  body, an allow-list read from the target's `json` tags, and an empty object refused
  because a struct of zero values is not a request. What does not survive is the
  nested-object check. No body this family accepts has a nested object today, so nothing
  a caller could send was protected by it; a future endpoint that takes a nested value
  should decide the question in the service that publishes it.
- The module's package table gets shorter, and the table now says which packages a service
  imports and which one none of them do. That is the property to check at release time, not
  whether a package looks useful, and the check is a command rather than a recollection:
  `grep -rh 'github.com/kurotail/fxts/backend/fxts_common/' --include='*.go'
  backend/fxts_trading backend/fxts_risk backend/fxts_gateway
  | grep -o 'github.com/kurotail/fxts/backend/fxts_common/[a-z/]*' | sort -u` lists the
  packages the services import — twelve of the thirteen rows above, `membroker` being the
  one none of them import.
- Deleting a package is breaking for a consumer outside this family. The module is the
  family's module, and its three services are the consumers: none imports `httpx`,
  which is what made this deletion free rather than a negotiation.
- A later service that wants a shared HTTP shell starts from the gateway's decoder, not
  from a resurrected `httpx`: the second consumer is what would justify extracting it,
  and by then the two implementations that exist will say what is genuinely common.
