#!/usr/bin/env bash
# Downgrade check for position version 6 (docs/design-documents/20261130-compact-schema-history.md).
#
# Runs a version 6 position through the last release that writes version 5
# (default v0.23.1) and requires that it halts on schema drift once per table,
# under halt and under evolve, instead of silently losing drift detection.
#
#   test/downgrade/run.sh [tag]
#
# It needs no database. It checks the tag out in a temporary git worktree and
# removes it afterwards; the working tree is not touched.
set -euo pipefail

tag="${1:-v0.23.1}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
wt="$(mktemp -d "${TMPDIR:-/tmp}/pg-downgrade.XXXXXX")"
trap 'git -C "$repo" worktree remove --force "$wt" >/dev/null 2>&1 || rm -rf "$wt"' EXIT

git -C "$repo" worktree add --detach "$wt" "$tag" >/dev/null
mkdir -p "$wt/test/downgrade"
cp "$here/v6-two-tables.json" "$wt/test/downgrade/"
cp "$here/downgrade_v0231_test.go.txt" "$wt/source/logrepl/downgrade_v0231_test.go"

cd "$wt"
go test -count=1 -race -run '^TestDowngrade_V6PositionHaltsOncePerTable$' -v ./source/logrepl/
