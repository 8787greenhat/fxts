# 14. A test that needs infrastructure says so, and the sentence is the same in all three services

Status: accepted. Changes the command that runs this repository's database tests. It
continues [ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md);
the rule it adopts is `fxts_common/itest`, and the commands it is part of are
`fxts_gateway/README.md`'s gate.

## Context

`internal/repo`'s tests were gated on one thing: `DATABASE_URL` being set. So
`go test ./...` on a machine with no Postgres skipped them, and a machine that happened
to have `DATABASE_URL` exported — a shell that had been used to run the compose stack an
hour earlier — ran them. The second case is not a disaster, but it makes the ordinary
command mean two different things depending on someone's environment, and it means a
test suite that writes rows and applies schema is reachable by accident.

There was also no single sentence for the question "did this change pass the gate?".
`fxts_gateway/README.md` listed commands, `docs/fxts_gateway/DEPLOY.md` listed others, and `fxts_trading` and
`fxts_risk` each used their own skip condition. The family has one deployment command
and three repositories; the gate has to be one list per repository rather than three
dialects of it.

## Decision

Every test that reaches a real database calls `itest.Require(t)` first
(`fxts_common/itest`), and keeps its own DSN check after it:

```go
func TestDatabase(t *testing.T) {
	itest.Require(t)                       // INTEGRATION=1, or skip
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set; skipping database tests")
	}
	…
}
```

- **`INTEGRATION=1` is the switch, not `DATABASE_URL`.** The environment variable says
  which database to reach; the flag says the caller means to write to it. Both are
  required, because a test that needs a real database and a real broker has to be a
  deliberate act in both directions.
- **The DSN checks stay per test.** `views_test.go` needs three URLs —
  `DATABASE_URL`, `TRADING_DATABASE_URL` for the read-only role, and
  `TRADING_DATABASE_URL_ADMIN` to seed trading's rows — and that is this repository's
  shape, not something a shared helper can know. `itest` answers the shared question and
  nothing else.
- **There is no `integration` build tag here.** Gateway has no broker tests: the two
  adapters are `fxts_common`'s and are tested there against a real cluster
  (`fxts_common/broker/kafka` and `fxts_common/broker/pulsar`). What this repository
  needs from infrastructure is Postgres, and Postgres tests that skip are not worth a
  second compilation of every package. The command is therefore
  `INTEGRATION=1 go test ./...`, without a tag — which is a difference from
  `fxts_trading`'s gate, where the broker tests do need one.
- **The gate is commands, not a CI file.** `gofmt -l .`, `go vet ./...`,
  `go test -race -count=2 ./...` for the ordinary case, plus
  `INTEGRATION=1 go test ./...` once the compose stack is up. `fxts_gateway/README.md` is where that
  list lives, in the same shape the other two repositories write it.

## Consequences

- `go test ./...` never touches a database, whatever is exported in the shell. A clean
  clone runs the whole unit suite with nothing installed, which is the property
  [ADR-0009](0009-the-shared-module-owns-the-transport-the-contract-and-the-operational-core.md)
  exists to keep.
- The documented way to run the database tests changed: setting `DATABASE_URL` alone is
  no longer enough, and `fxts_gateway/README.md` and `docs/fxts_gateway/DEPLOY.md` say `INTEGRATION=1` too. A
  script or muscle memory that exported only the URL now reports skips rather than
  passing tests, which is the honest answer.
- A skipped test still names what it needs, so `go test -v ./internal/repo/` says
  `INTEGRATION=1 is not set; skipping tests that need a real database` rather than
  printing a bare `ok`.
- The view tests are the only ones that exercise the read-only role, so a change to
  `fxts_trading`'s `scripts/readonly-role.sql` or its `gateway_*` views is only caught
  here when `INTEGRATION=1` is run against trading's database as that role — which is
  what `docs/fxts_gateway/DEPLOY.md` sets up on port `5433`.
- Broker behaviour is not this repository's to test. A transport change lands in
  `fxts_common`, runs its integration suite there, and reaches this service as a tag
  bump — a deployment where a transport bug was caught in the library rather than in a
  gateway log line.
