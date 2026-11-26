# The risk engine as one static binary.
#
# The runtime stage is not a Go image: nothing here compiles at startup, no shell is
# needed, and the process needs neither write access to the filesystem nor a user it
# owns. It reads config from the environment (docs/ARCHITECTURE.md), so there is no
# file to mount and no volume to keep.
#
# Built and run on a host by `podman compose up` in this directory, which uses
# network_mode: host rather than a bridge network (see compose.yaml).

# --- build ---------------------------------------------------------------------
FROM docker.io/library/golang:1.27 AS build

WORKDIR /src

# The module graph first, so a source-only change does not re-download anything.
# go.sum is copied too: a build that could fetch whatever `go.mod` allows is a build
# nobody can reproduce.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# `-mod=readonly` makes a dependency change that was never committed an error rather
# than something the image quietly fixes for itself.
#
# `.git` is deliberately still in the build context: the commit the binary came from
# is recorded in the binary, and that is what the startup line logs. Nothing from
# this stage reaches the runtime image but the binary — not `.env`, which podman
# reads itself and which config.Load reads from the process environment.
RUN CGO_ENABLED=0 GOOS=linux go build -mod=readonly -trimpath \
      -ldflags "-s -w" -o /out/riskd ./cmd/riskd

# --- runtime -------------------------------------------------------------------
FROM docker.io/library/alpine:3.22

# tzdata because log lines carry a local offset, which is the difference between two
# events an operator is trying to line up; ca-certificates because a DSN or broker
# endpoint may well be TLS, and a missing root bundle is a startup failure that looks
# like a network outage.
RUN apk add --no-cache ca-certificates tzdata \
  && adduser -D -u 10001 risk

COPY --from=build /out/riskd /usr/local/bin/riskd

# The build info this process logs at startup lives in an ELF note, which stripping
# leaves behind — so this image still answers "which build is this running?".
USER risk

# /healthz, /metrics and /debug/pprof. Informational: host networking does not use a
# port mapping, and this is not an API — there is no request path that trades.
EXPOSE 8082

ENTRYPOINT ["/usr/local/bin/riskd"]
