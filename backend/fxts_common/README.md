# fxts_common

The shared infrastructure and wire contracts for the `fxts_*` services:
`fxts_trading`, `fxts_risk`, and `fxts_gateway`.

It is a library, not a framework. Nothing here starts a process, owns a
database, decides an order, or tells a service what to do with a message. Each
service keeps its own `main()` and its own wiring, and imports the parts it
uses. A service that could not be deleted without touching this module has been
wired wrong.

The reason it exists is that the three repositories had written the same
plumbing three times and each version had quietly drifted: two spellings of one
money field, three definitions of a broker seam, `/healthz` meaning "ready" in
one service and "alive" in another. Drift between services is not a style
problem here — it is what makes a command one service sent and another service
did not believe it sent.

## Packages

Every package below but `membroker` is imported by at least one of the three
services. `membroker` has no importer: each service's unit tests drive the seam
with `broker.Job` and a fake producer written in that repository, so an
in-memory broker is used there only by its own tests. A package that stops being
imported is deleted rather than kept (`docs/adr/0010`), so keeping this one is a
decision that ADR names rather than leaving implied.

| Package | What it owns |
|---|---|
| `wire` | The message contract: Command Envelope and payloads, quote batches, status events, money, error codes, sources, command types, topic names. |
| `broker` | The transport seam: `Producer`, `Consumer`, `Job`, `Handler`, `Message`, and the `Topics` set a gate confirmed exists. |
| `broker/kafka` | The franz-go adapter: batch-shaped jobs, offset commits, consumer groups, lag. |
| `broker/pulsar` | The pulsar-client-go adapter: shared and key-shared subscriptions, nacks, backlog, admin API. |
| `membroker` | An in-memory implementation of the seam: the seam's promises — topic verification, partition routing, commit, lag — written down where no broker is needed. No service imports it (`docs/adr/0010`). |
| `config` | `Platform`: the environment every service reads — broker kind and endpoints, instance id, debug port. Each service keeps its own domain settings in its own `internal/config`. |
| `env` | Reading the environment: defaulted values, required values, and a value that is present and wrong. |
| `logger` | The process-wide structured logger, one line per record, silent under `go test`. |
| `debug` | The operational port: `/healthz`, `/readyz`, `/metrics`, pprof. |
| `metrics` | The naming convention (`fxts_<service>_<metric>`) and the registry each service declares its numbers in. |
| `quote` | A last-wins price cache: clock-skew rules on the way in, feed-health questions on the way out. |
| `pguuid` | `uuid.UUID` ⇄ `pgtype.UUID`, including NULL both ways. |
| `itest` | The gate and the endpoints an integration test needs (`INTEGRATION=1`, `-tags integration`). |

`docs/MESSAGES.md` is the human-readable wire contract and the source of truth
for what is on the wire; `wire` is what enforces it. `GLOSSARY.md` is the shared
vocabulary. `docs/adr/` holds the decisions that span repositories — a decision
that belongs to one service stays in that service's `docs/adr/`.

## Using it

```bash
go get github.com/kurotail/fxts_common@latest   # the newest tag; a service pins the tag it migrated on
```

A service composes the parts it needs in its own `main`:

```go
platform, err := config.LoadPlatform("risk")          // MQ_KIND, endpoints, instance id
verified, err := pulsar.Gate(ctx, platform.PulsarAdminURL, topics)
if err != nil { /* the topics must exist before this process starts */ }
consumer, err := pulsar.NewConsumer(pulsar.ConsumerOptions{ /* … */ })
return consumer.Start(ctx, func(ctx context.Context, job broker.Job) error {
    batch, err := wire.ParseQuoteBatch(job.Msgs[0].Value)
    // … decide, publish, then:
    return job.Commit()
})
```

Adapters are chosen where the process is built. `MQ_KIND` selects
`kafka` or `pulsar`; nothing in this module decides for a service, and no
business logic lives below the seam.

## The toolchain caveat

Every file here imports the standard library's `uuid` package as a bare
`import "uuid"`, which only resolves on the **patched** Go toolchain this family
builds on (`go 1.27.3`). A stock `golang:1.27` image cannot compile any of these
repositories, and neither can a toolchain that resolves `uuid` to an external
module. `uuid.UUID` is the shared id type everywhere: no alias, no wrapper, and
`pguuid` handles the Postgres side.

## The gate

There is no CI file and no linter beyond what the standard tooling gives. Every
change to this module is checked with all of these, from the module root:

```bash
gofmt -l .                                   # must print nothing
go vet ./...
go vet -tags integration ./...
go test -race -count=2 ./...
INTEGRATION=1 go test -tags integration ./... # needs a real broker
```

Integration tests are build-tagged `integration` as well as gated on
`INTEGRATION`, so an ordinary `go test ./...` never reaches for a broker. They
default to the ports `fxts_trading`'s `compose.yaml` publishes, so a gated run
after `podman compose up` needs no environment.

`go mod tidy` needs the network. Offline, keep `go.mod`'s pins as they are and
add the `go.sum` entries they need.

## What is deliberately not here

- **Retry, backoff, and error classification.** A failed publish is reported and
  the decision is re-made on the service's next pass; a database error that is
  worth retrying is worth retrying with the service's own budget and jitter
  (`docs/adr/0008`).
- **Business rules.** The trading engine, the stop-out rule, the gateway's
  streams and account API, and the dead-letter queue all live above the seam.
- **Infrastructure files.** No `compose.yaml`, no `.env.example`, no scripts.
  Each service ships its own, because only the service knows its own ports,
  database, and topic-creation one-shot.
- **A status buffer, a metrics collector, or a config framework.** A knob with
  no observable difference is deleted rather than kept; an option nobody can
  reach is deleted too.
- **HTTP plumbing for a caller API.** No server shell, request-body decoder, or
  error envelope: the one service that serves a caller owns that edge, because
  the refusal codes and messages there are its contract. The operational port is
  the exception — `debug` serves it, and its answers are a family decision rather
  than a service's contract (`docs/adr/0006`, `docs/adr/0010`).

## Releasing

Tags are the only release mechanism, and they are pushed before anything depends
on them. A tag is never moved or reused; it is bumped whenever a migration needs
something the published tag does not carry, so the number says nothing about which
service it was for. A repository pins the newest tag at the time it migrates —
three repositories on three different tags is normal, and none of them builds
against a moving commit. Once all three pin a tag, the workspace file goes away and
each repository builds from a fresh clone with no infrastructure and no `.env`
present — and runs once infrastructure is set.

A migration that changes observable behavior on a published API is recorded as
an ADR in the repository whose behavior changed, not here.

A tag may also remove something. A package no service imports is deleted rather
than left published, so the tags after it no longer carry it and the tags before
it keep exactly what they had (`docs/adr/0010`).
