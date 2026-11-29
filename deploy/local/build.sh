#!/bin/sh
# Builds the local stack's images.
#
#   ./build.sh                  # trading, gateway, nginx
#   ./build.sh trading          # one of them, after editing it
#
# The two Go images are built with the host's module cache mounted at /go/pkg/mod. A build
# that starts from an empty cache fetches this family's whole module graph — pulsar-client-go
# drags in k8s.io and athenz — which is tens of minutes over a laptop's link for modules the
# host already has. A compose `build:` step cannot mount anything, so the mount lives here;
# `podman compose up --build` still works, it is just the slow way to get the same images.
set -eu

cd "$(dirname "$0")"

targets=${*:-"trading gateway nginx"}

build_go() {
  cache=$(go env GOMODCACHE 2>/dev/null || true)
  if [ -n "$cache" ] && [ -d "$cache" ]; then
    podman build --volume "$cache:/go/pkg/mod" \
      --file "Dockerfile.$1" --tag "fxts-local-$1:local" ../..
  else
    echo "no host module cache; this build will fetch the whole module graph" >&2
    podman build --file "Dockerfile.$1" --tag "fxts-local-$1:local" ../..
  fi
}

for target in $targets; do
  case "$target" in
    trading|gateway) build_go "$target" ;;
    nginx) podman build --file Dockerfile.nginx --tag fxts-local-nginx:local ../.. ;;
    *) echo "unknown target: $target — trading | gateway | nginx" >&2; exit 1 ;;
  esac
done
