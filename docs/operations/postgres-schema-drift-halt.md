# Runbook: `postgres.schema_drift.halt`

The Postgres source stops with `postgres.schema_drift.halt` when the shape of a captured table differs from the last
shape the connector checkpointed, and the configured drift policy says to stop. This page covers what the error looks
like, how to tell a real change from an expected one, and how to resume. The design is in
`docs/design-documents/20260829-dbz3-b1-schema-drift-escape-hatch.md`; the position format behind it is in
`docs/design-documents/20261130-compact-schema-history.md`.

## Symptom

The pipeline stops. The error starts with `postgres.schema_drift.halt` and one of two shapes:

- `... table public.orders changed while the connector was not running (schema hash A -> B ...)`. The change happened
  while the connector was down, or the table's first change after a restart showed a shape that does not match the
  checkpoint. The connector has the hashes only, not the columns.
- `... column "age" added (type 23); observed at LSN ...`. The change happened while the connector was running. The
  message lists the columns.

Before the stop, the source emits one record with metadata `postgres.schema_drift = "true"` (the drift marker) and
nothing after it. The error is raised once the marker is acknowledged.

## Diagnosis

1. Find the table in the message (`public.orders`) and compare its current definition (`\d public.orders`) with your
   migration history. A `-> ` pair of hashes is the shape the checkpoint recorded and the shape now seen.
2. If a DDL ran on the table, the halt is correct. `halt` stops on any change. `evolve` stops on a narrowing change
   (a dropped column, a type that no longer fits), and on every change found across a restart, because the connector
   cannot show that a change it never saw was only additive.
3. If nothing ran on the table, check whether the connector was downgraded (next section).

## Remediation

- **A real change you accept:** restart the pipeline. The restart is the approval: the marker's position already
  records the new shape, so the connector resumes at the change that triggered the halt and delivers it against the new
  shape. Update downstream schemas first if they need it.
- **A change you want to undo:** revert the DDL, then restart. The restart halts once more, because the approved shape
  is still the last checkpointed one. Restart again to resume.
- **A second table changes before you restart:** each table halts on its own. Expect one restart per table.

## After a downgrade from position version 6

A connector that writes position version 6 (the release that adds the compact schema history) stores one 16-character
hash per table. Earlier releases (v0.15.0 to v0.23.1) store a 64-character hash. They read a version 6 position
without error, find a hash that matches no shape, and read it as a change that happened while the connector was down.

What you will see after rolling back:

- Under every drift policy, `evolve` included, each captured table halts once, at its first insert, update or delete
  after the downgrade. This happens with no DDL on the table.
- The message says the table "changed while the connector was not running". After a downgrade that message is
  expected.
- Each halt needs a restart. A pipeline over N active tables takes up to N restarts to run again. Each approval writes
  the full hash for that table, so the cycle ends.
- A table with no changes does not halt.

This fails closed on purpose: the alternative is a build that silently stops detecting drift across the restart.
To avoid the restarts, upgrade again instead of rolling back; version 6 builds read every older position.
v0.14.x has no schema history and is not affected.

## Checks

- `conduit_source_position_bytes_max` (ConduitIO/conduit) shows the size of the largest position per pipeline. After
  the upgrade it drops as each table's shape is seen again.
- The connector logs at debug level when a table's stored hash is rewritten short and when a resumed history is
  trimmed.
