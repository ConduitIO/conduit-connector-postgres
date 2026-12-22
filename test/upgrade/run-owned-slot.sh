#!/usr/bin/env bash
# Upgrade check for #557 (docs/design-documents/20261222-slot-ownership.md).
#
# The release under test (default v0.28.4, the last one without slot ownership) runs a source on a slot of
# its own, acks its records and stops, as a pipeline does before the upgrade. This tree then:
#   - deletes another connector configured with the same slot name: the slot is kept (v0.28.4 dropped it);
#   - resumes the first source from its v0.28.4 position, with no opt-in, and delivers the next change;
#   - refuses a second source with the same slot name and no position (postgres.source.slot_owned_elsewhere);
#   - deletes the first source: its slot is dropped, proven by the owner marks this tree wrote.
#
#   CONDUIT_PG_TEST_PORT=<port> test/upgrade/run-owned-slot.sh [tag]
#
# Needs a running test database (test/docker-compose.yml) on CONDUIT_PG_TEST_PORT. It checks the tag out in
# a temporary git worktree and removes it afterwards; the working tree is not touched.
set -euo pipefail

tag="${1:-v0.28.4}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
wt="$(mktemp -d "${TMPDIR:-/tmp}/pg-upgrade-owned-slot.XXXXXX")"
handoff="$(mktemp "${TMPDIR:-/tmp}/pg-owned-slot-handoff.XXXXXX")"
trap 'git -C "$repo" worktree remove --force "$wt" >/dev/null 2>&1 || rm -rf "$wt"; rm -f "$handoff"' EXIT
export CONDUIT_SLOT_OWNER_HANDOFF="$handoff"

git -C "$repo" worktree add --detach "$wt" "$tag" >/dev/null
cp "$here/upgrade_v0284_owned_slot_test.go.txt" "$wt/upgrade_v0284_owned_slot_test.go"
(cd "$wt" && go test -count=1 -run '^TestSlotOwnerUpgrade_WriteOnV0284$' -v .)

cd "$repo"
go test -count=1 -run '^TestSlotOwnerUpgrade_FromV0284$' -v .
