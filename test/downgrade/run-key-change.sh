#!/usr/bin/env bash
# Rollback check for #553 (docs/design-documents/20261221-key-change-delete-create.md).
#
# This tree emits a key-changing UPDATE as a delete and a create, and writes the positions of two
# deletes (a key change that is the first change of its transaction, and one in the middle of one).
# The release under test (default v0.28.2, the last one that emits a key change as one update) then
# opens the same slot at each position and must deliver the key change again, whole, and every
# change after it: a duplicate, never a gap.
#
#   CONDUIT_PG_TEST_PORT=<port> test/downgrade/run-key-change.sh [tag]
#
# Needs a running test database (test/docker-compose.yml) on CONDUIT_PG_TEST_PORT. It checks the
# tag out in a temporary git worktree and removes it afterwards; the working tree is not touched.
set -euo pipefail

tag="${1:-v0.28.2}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
wt="$(mktemp -d "${TMPDIR:-/tmp}/pg-downgrade-key-change.XXXXXX")"
handoff="$(mktemp "${TMPDIR:-/tmp}/pg-key-change-handoff.XXXXXX")"
trap 'git -C "$repo" worktree remove --force "$wt" >/dev/null 2>&1 || rm -rf "$wt"; rm -f "$handoff"' EXIT
export CONDUIT_KEYCHANGE_HANDOFF="$handoff"

(cd "$repo" && go test -count=1 -run '^TestKeyChangeDowngrade_Write$' -v .)

git -C "$repo" worktree add --detach "$wt" "$tag" >/dev/null
cp "$here/downgrade_v0282_key_change_test.go.txt" "$wt/downgrade_v0282_key_change_test.go"
cd "$wt"
go test -count=1 -run '^TestKeyChangeDowngrade_ReadByV0282$' -v .
