#!/usr/bin/env bash
# Copyright © 2026 Meroxa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Runs the unverifiable-slot tests (#508) against servers that cannot carry
# slot identity beacons: the official postgres:13 image, and a postgres:16
# primary with a hot standby. `make test` (Postgres 17) skips them. The compose
# project has a unique name and is removed with `down -v` on exit, pass or
# fail. Ports are ephemeral unless UNVERIFIABLE_PG13_PORT,
# UNVERIFIABLE_PRIMARY_PORT and UNVERIFIABLE_STANDBY_PORT pin them.
#
# Every test must run and pass: a skipped test is a failure here, because it
# would mean the server under test was not the one this suite needs.
#
# Environment (all optional):
#   PG13_IMAGE     default postgres:13
#   STANDBY_IMAGE  default postgres:16 (16 or later: logical decoding on a standby)
#   GOTEST_FLAGS   extra `go test` flags (default -v)
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
project=${UNVERIFIABLE_PROJECT:-conduit-pg-unverifiable-$$-$(date +%s)}
compose_file=$here/docker-compose.yml
dc() { docker compose -p "$project" -f "$compose_file" "$@"; }

cleanup() { dc down --volumes --remove-orphans >/dev/null 2>&1 || true; }
trap cleanup EXIT

dc up --quiet-pull -d --wait --wait-timeout 300
pg13_port=$(dc port pg13 5432 | sed 's/.*://')
primary_port=$(dc port primary 5432 | sed 's/.*://')
standby_port=$(dc port standby 5432 | sed 's/.*://')
cd "$root"

check() { # $1: go test output file, $2: minimum passed tests
  if grep -q -- '--- SKIP' "$1"; then echo "a test skipped: $(grep -- '--- SKIP' "$1")"; exit 1; fi
  passed=$(grep -c -- '^--- PASS' "$1" || true)
  if [ "$passed" -lt "$2" ]; then echo "only $passed tests passed, want $2"; exit 1; fi
}

out=$(mktemp)
# shellcheck disable=SC2086
CONDUIT_PG_TEST_PORT=$pg13_port go test -count=1 -timeout 15m ${GOTEST_FLAGS:--v} \
  -run '^TestSlotIdentity_Unverifiable_(IdleSlotHeldAndResumes|AdvancedByAnotherClient_Refused|AllowUnverifiedSlot_AcceptsWithWarning|SnapshotPosition_Refused)$|^TestSlotIdentity_UnsupportedServer_IdentityPositionUnprovable$' \
  ./source/logrepl/ | tee "$out"
check "$out" 5

# shellcheck disable=SC2086
UNVERIFIABLE_PRIMARY_URL="postgres://repmgr:repmgrmeroxa@127.0.0.1:$primary_port/meroxadb?sslmode=disable" \
UNVERIFIABLE_STANDBY_URL="postgres://repmgr:repmgrmeroxa@127.0.0.1:$standby_port/meroxadb?sslmode=disable" \
  go test -count=1 -timeout 10m ${GOTEST_FLAGS:--v} -run '^TestSlotIdentity_Unverifiable_Standby$' ./source/logrepl/ | tee "$out"
check "$out" 1
rm -f "$out"
