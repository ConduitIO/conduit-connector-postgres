#!/usr/bin/env bash
# Downgrade check for position version 7 (docs/design-documents/20261216-composite-primary-keys.md).
#
# Runs a version 7 position with composite fields through v0.26.0 (default), the last release before
# composite primary keys, and requires that it is read, that no integer snapshot entry appears for
# the composite table, and that the position it writes next drops the new fields.
#
#   test/downgrade/run-composite.sh [tag]
#
# It needs no database. It checks the tag out in a temporary git worktree and removes it afterwards;
# the working tree is not touched.
set -euo pipefail

tag="${1:-v0.26.0}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
wt="$(mktemp -d "${TMPDIR:-/tmp}/pg-downgrade-composite.XXXXXX")"
trap 'git -C "$repo" worktree remove --force "$wt" >/dev/null 2>&1 || rm -rf "$wt"' EXIT

git -C "$repo" worktree add --detach "$wt" "$tag" >/dev/null
cp "$here/downgrade_v0260_composite_test.go.txt" "$wt/source/position/downgrade_v0260_composite_test.go"

cd "$wt"
go test -count=1 -race -run '^TestDowngrade_V7CompositePositionReadByV0260$' -v ./source/position/
