# 1. The module path, and the toolchain it needs

Status: accepted.

## Context

Three repositories — `fxts_trading`, `fxts_risk`, `fxts_gateway` — each wrote the
same plumbing: an envelope and its codes, a broker seam, a logger, an environment
reader, an operational port. Each version drifted, and the drift is a correctness
problem rather than a style problem: two spellings of one money field, three
definitions of `Commit`, `/healthz` meaning "ready" in one service and "alive" in
another.

Extracting it needs a module path the three repositories can `go get`, and a
toolchain they all build on:

- Every file in this family imports the standard library's UUID package as a bare
  `import "uuid"`. That resolves only on the patched toolchain this family builds
  on; a stock Go image resolves it to nothing, or to an external module.
- The repositories are going to be public on GitHub. A private module path would
  need `GOPRIVATE` or a `git config --local url."…".insteadOf` rule in every clone
  and in every container image, and a build that depends on someone's local git
  configuration is not a build.
- A module path element may contain a hyphen, and `fxts-common` is legal. It would
  be the only hyphenated name in a family whose repositories, package directories,
  metric namespaces and group names all use underscores, so every import line
  would say something the directory does not.

## Decision

- Module path **`github.com/kurotail/fxts_common`**, published publicly. No
  `GOPRIVATE`, no `insteadOf`, no vendored copy: a fresh clone of any repository
  resolves this module from the proxy.
- **`go 1.27.3`**, the patched toolchain. `uuid` stays a bare stdlib import,
  `uuid.UUID` is the id type used everywhere, and there is no alias or wrapper
  around it. `pguuid` is the only bridge, to and from `pgtype.UUID`, NULL both ways.
- Packages live at the module root — `wire`, `broker`, `config`, `env`, `logger`,
  `httpx`, `debug`, `metrics`, `quote`, `pguuid`, `membroker`, `itest`. Nothing is
  under `internal/`: that directory restricts imports to this module, which would
  make the whole point of the module impossible.
- Tags are the release mechanism: `v0.1.0` when trading starts depending on it,
  `v0.2.0` when risk does, `v0.3.0` when gateway does.

## Consequences

- Container images must use the patched toolchain. A `golang:1.27` image cannot
  build any repository in this family, including this one, and that failure looks
  like a broken import rather than a missing patch.
- `go mod tidy` needs the network. Offline, the pins in `go.mod` are kept as they
  are and `go.sum` entries are added by hand.
- While all three repositories are still being migrated, a `go.work` at the
  workspace root resolves `github.com/kurotail/fxts_common` to the local
  directory. It is git-ignored and deleted once every repository pins a tag, so no
  repository's build ever depends on it.
- Anything genuinely internal to this module would have to be unexported rather
  than moved under `internal/`. That is the right trade: the module's surface is
  deliberately small, and a name nobody outside can reach is deleted rather than
  hidden.

## Amendment (2026-11-27)

The tag mapping above was a plan rather than a rule. `v0.2.0` went out as a
documentation-only release, and the second migration then needed something no
published tag carried. Tags now advance whenever a migration needs a change the
published tag does not carry, and no tag is ever moved or reused:

- A repository pins the newest tag at the moment it migrates. Three repositories
  pinned to three different tags is normal, and none of them builds against a
  moving commit.
- Nothing pins `v0.2.0`. That is fine: it is a release of what the module was at
  that commit, and anyone who pins it gets exactly that.

## Amendment (2026-11-28)

The package list above is the list as decided, not as it stays. `httpx` has since been
deleted — a package none of the three services imports, in a module that ships no HTTP
surface for a caller API (`docs/adr/0010`). The rest of the list is unchanged, and the
tags before the deletion still carry `httpx` because a tag is a release of what the module
was at that commit.
