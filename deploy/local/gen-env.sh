#!/bin/sh
# Writes deploy/local/.env: the three values compose.yaml cannot interpolate without,
# generated rather than committed. Existing non-empty values are left alone, so running it
# again after editing .env changes nothing.
#
#   ./gen-env.sh
#
# The keys are what sign access and refresh tokens; a second stack reusing one .env shares
# its tokens, which is why they are random per checkout rather than written here.
set -eu

cd "$(dirname "$0")"

[ -f .env ] || cp .env.example .env

get() { grep -E "^$1=.+" .env | head -1 | cut -d= -f2- || true; }

put() {
  if grep -q "^$1=" .env; then
    sed -i "s|^$1=.*|$1=$2|" .env
  else
    printf '%s=%s\n' "$1" "$2" >> .env
  fi
}

[ -n "$(get JWT_KEY)" ] || put JWT_KEY "$(openssl rand -hex 32)"
[ -n "$(get JWT_REFRESH_KEY)" ] || put JWT_REFRESH_KEY "$(openssl rand -hex 32)"
[ -n "$(get ADMIN_PASSWORD)" ] || put ADMIN_PASSWORD "$(openssl rand -hex 12)"

if [ "$(get JWT_KEY)" = "$(get JWT_REFRESH_KEY)" ]; then
  echo "JWT_KEY and JWT_REFRESH_KEY must differ; regenerate one of them." >&2
  exit 1
fi

echo "deploy/local/.env is ready. Log in as:"
grep -E '^(ADMIN_USERNAME|ADMIN_PASSWORD)=' .env
