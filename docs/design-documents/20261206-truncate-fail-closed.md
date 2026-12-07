# Source: stop at a TRUNCATE instead of skipping it

## Summary

The logical replication source skipped every `TRUNCATE` (since v0.20.1 with a rate-limited
warning, before that silently). No record is emitted, so the destination keeps every row the
`TRUNCATE` removed, and the pipeline acknowledges past it (#344, invariant 3). A publication
that does not publish `truncate` makes Postgres drop them before the source sees them, with
no signal at all.

Decision: fail closed.

- A `TRUNCATE` of a captured table stops the stream with the new code
  `postgres.source.truncate_refused` (path `logrepl.allowTruncateSkip`), naming the tables
  and the LSN. Nothing at or past it is emitted or acknowledged, so a restart stops at the
  same `TRUNCATE`.
- A publication with `pubtruncate = false` is refused at the start with the new code
  `postgres.source.publication_skips_truncate`, with the `ALTER PUBLICATION` that fixes it.
- The new setting `logrepl.allowTruncateSkip` (default `false`) is the explicit opt-in to
  the old behaviour: skip with the warning, and accept a publication without `truncate`.
- Both output modes (OpenCDC and Debezium).

Tier 1. Roadmap: Phase 0 data-integrity floor (invariant 3). Addresses #344.

## Context

`CDCHandler.Handle` handled `*pglogrepl.TruncateMessage` with `warnTruncate` and returned
LSN 0 (nothing emitted), so the subscription's emitted key did not move, the last acked
record left `allAcked` true, and the idle advance moved the slot past the `TRUNCATE`
(`TestSource_Truncate_ConfirmedFlushAdvances`). Once past, nothing can recover it.

OpenCDC has four operations (create, update, delete, snapshot); none means "remove every
row". The Debezium mode accepts only `debezium.skipped.operations=t` (no truncate events,
Debezium's own default) and has no `op: t` encoder.

## Alternatives

| Alternative | Why it lost |
| --- | --- |
| Emit a record marked `postgres.truncate=true` (a delete with no key, or a create with metadata) | Every destination that does not know the marker would write it as a row or a delete of nothing, and acknowledge it: the same silent loss, one hop later. A truncate operation belongs in OpenCDC (`conduit-commons`) and every destination; that is a protocol change, not a v0.23 fix. |
| Route it to the DLQ | A source has no DLQ; the DLQ is for records a destination failed to write. |
| Keep warning, add a metric | Warn-and-continue: forbidden by the October rules, and the rows are still in the destination. |
| Emit Debezium `op: t` events in Debezium mode only | Not implemented, and the OpenCDC default mode would still need this refusal. A follow-up can lift the refusal for Debezium mode once `debezium.skipped.operations` accepts an empty list and the encoder emits `op: t`. |
| Create the publication with `publish = 'insert, update, delete'` so TRUNCATEs never arrive | Hides the event on the server: the silent case this change refuses. |

## Decision

1. `Handle` returns `truncateRefusedError` for a `TruncateMessage` unless
   `allowTruncateSkip` (guard `logrepl-truncate-refused`). The error goes up as the
   subscription's "handler error" and fails `ReadN`. The handler has not emitted anything
   for the `TRUNCATE`, and the stream stops before any later message, so no later beacon
   raises the idle-advance cap past it (Postgres 14+), and on Postgres 13 the idle advance
   is held at the last acked record (#510).
2. `ensurePublication` calls `checkPublicationTruncate`, in import mode too: `pubtruncate`
   from `pg_publication`. A failed lookup fails the start (it cannot tell). A missing
   publication is left to the stream, which fails on it (guard
   `logrepl-publication-skips-truncate-refused`).
3. With `logrepl.allowTruncateSkip: true` the old path runs unchanged (`warnTruncate`, LSN 0).

## Failure modes

- **A pipeline whose tables are truncated stops.** Intended; the error names the tables and
  the LSN and the fix: repair the destination (truncate there too, or re-snapshot), then one
  start with the setting. The setting skips every later `TRUNCATE` too while it is on; the
  README says to remove it.
- **A user-supplied publication without `truncate`** refuses the start. Fix in the error.
- **TRUNCATE ... CASCADE / multi-table**: one message, all tables named in one error.
- **A TRUNCATE of a table a reused publication streams but `tables` does not list**:
  refused too. The source delivers that table's other changes (with a schema-qualified
  collection, `WarnCodeUnconfiguredTable`), so skipping its TRUNCATE loses rows the same
  way.
- **Crash or kill at the refusal**: nothing past the `TRUNCATE` was acknowledged; the
  restart refuses again (`TestSource_Truncate_RefusedByDefault` restarts after an idle
  period and checks).
- **Records of the same transaction before the TRUNCATE** may have been batched and not
  delivered when the stream stops; they are not acknowledged and come again on restart
  (at-least-once).

## Upgrade and rollback

Upgrading turns a pipeline that silently kept truncated rows into one that stops at the next
`TRUNCATE`, and refuses to start on a publication without `truncate`. The release note gives
both fixes. No position or state change; rolling back restores the skip.

## Observability

The refusal is the pipeline error with code, tables and LSN. Skipped TRUNCATEs (with the
setting) keep the rate-limited `WARN` with `table`, `lsn`, `cascade`, `restart_identity`,
`suppressed`.

## Tests

- `TestHandler_Truncate_RefusedByDefault` (unit, guard mutation gate): coded, tables
  named (including an unknown relation id), LSN, no warning.
- `TestSource_Truncate_RefusedByDefault` (integration): an acked insert, then
  `TRUNCATE a, b` and an insert into b; the read fails with the code and delivers nothing
  past it; a restart from the acked position after 3 s idle fails again; one start with the
  setting skips it with two warnings and delivers the insert.
- `TestSource_Truncate_PublicationWithoutTruncateRefused`: refused, accepted with the
  setting, and accepted without it after the `ALTER PUBLICATION` from the error.
- The two existing skip tests run with the setting.

Postgres 17.5 (test stack) and 13.23. With the handler guard removed,
`TestSource_Truncate_RefusedByDefault` fails with "SILENT SKIP: the TRUNCATE was skipped and
the insert after it delivered". `TestSource_Truncate_ConfirmedFlushAdvances` fails on
Postgres 13 on `main` as well: since #510 the idle slot is held there by design; `make test`
runs Postgres 17.

## Related

- #344, #510 (idle advance held without beacons), ConduitIO/conduit#3033 (Debezium mode)
