#!/usr/bin/env bash
# place.rs against a real Postgres 19 (its container is its own, removed after): the connection cut before, during and
# after the commit, a second program, a refused row.
#   bash scripts/it-place.sh
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
stack="$(cd "$here/.." && pwd)"
cd "$stack"
name="pheme-place-$$-pg"
trap 'docker rm -fv "$name" >/dev/null 2>&1 || true' EXIT
docker run -d --name "$name" -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=pw postgres:19 >/dev/null
for _ in $(seq 60); do docker exec "$name" pg_isready -q -h 127.0.0.1 -U postgres && break; sleep 0.5; done
PHEME_TEST_PLACE_PG="127.0.0.1:$(docker port "$name" 5432/tcp | sed 's/.*://')" \
	PHEME_TEST_NO_TLS=1 PHEME_TEST_PRIVATE_DESTINATIONS=1 \
	cargo test -p snout-pheme --lib connect::place -- --nocapture --test-threads=1
