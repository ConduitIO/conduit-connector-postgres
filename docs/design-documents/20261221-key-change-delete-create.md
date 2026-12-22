# Source: emit a key-changing UPDATE as a delete and a create

## Summary

An `UPDATE` that changes a primary key column was emitted in the OpenCDC output as one `update`
record whose `Key` is the new key. The old key travelled only in the metadata fields
`postgres.key.old` and `postgres.key.check`, which only this connector's destination reads. Every
other destination that applies records by key wrote the new row and kept the old one, the same
result as a missed delete (#553, invariant 3). The same gap was fixed in the Vitess connector
(conduitio-labs/conduit-connector-vitess#188) and the MySQL connector
(ConduitIO/conduit-connector-mysql#283).

Decision: in the OpenCDC output a key change is two records, a `delete` of the old key and then a
`create` of the new key. The two records have distinct positions, and a restart after only the delete
was acknowledged delivers the create. The Debezium output is unchanged. The position format gains
one additive field, `key_change_delete`, with no version bump.

## Context

Reproduced on PostgreSQL 17.5 (`PostgreSQL 17.5 on aarch64-unknown-linux-gnu`, `wal_level=logical`),
under `REPLICA IDENTITY DEFAULT` and `FULL`: `UPDATE t SET id = 10 WHERE id = 1` gives
`op=update key={id:10}` with `postgres.key.old={"id":"1"}`, and `before` set only under `FULL`. No
field a generic destination reads tells it to delete `id=1`. `TestSource_KeyChange_GenericDestination`
applies the records by key only and compares with the source table; on `main` (`9579c549`) it ends
with the old rows, for single-column and composite keys, under both identities.

What the source already had, and keeps:

- Detection: `oldKeyOf` compares the key columns of the old and the new tuple (`debezium.TupleKeyChanged`).
  It stops with `postgres.source.key_change_unsupported` where the key change cannot be applied one
  record at a time: a `DEFERRABLE` primary key, a new row that lacks an unchanged TOASTed value (#530),
  an old tuple without a text value for a key column, and key types the old-key metadata could not
  carry exactly (floats, arrays). These checks run unchanged. The type restriction was made for the
  text metadata, which this change no longer emits; relaxing it is a separate change and not needed
  to close #553.
- Change keys: every CDC position carries `(tx_commit_lsn, tx_seq)`, the commit LSN of the change's
  transaction and the change's ordinal in it (#331). `ResumePoint.Delivered` skips exactly the changes
  at or below the position's key.
- `ChangeKey.Predecessor` (#338), the key just below a change's key: `(C, n-1)`, or `(C-1, MaxUint64)`
  for the first change of the transaction at `C`. Drift markers already use it, so every build since
  v0.20 resumes from such a key exactly, and the transaction check (`savedTransaction`) reads
  `(C-1, MaxUint64)` as naming the transaction at `C`.

## Alternatives

1. **Delete of the old key, then a create of the new key (chosen).** Every destination that applies
   records by key converges, with no destination change and no metadata to understand. The Debezium
   output, Vitess and MySQL already do this. Cost: one change gives two records, which need two
   positions.
2. **Keep one `update` and teach the destinations.** Each destination would read `postgres.key.old`
   (or `Payload.Before`, which `DEFAULT` does not send). Lost: it fixes nothing until every destination
   is changed, including ones outside the org, and a destination that is not changed stays silently
   wrong. That is the state #553 reports.
3. **A `delete`, a `create` and a third record, or an update that carries both keys in `Key`.** No
   destination applies either shape. Lost for the same reason as 2.
4. **An option to choose between 1 and the old shape.** The old shape is the data-loss case for every
   destination but one, and the Postgres destination applies shape 1 correctly (below). An option would
   be an opt-in to a known gap. Lost.

## Decision

### Records

- `delete`: `Key` is the old key, decoded from the old tuple as a `DELETE` of that row is decoded.
  `Payload.Before` is the old row under `REPLICA IDENTITY FULL` and empty otherwise, as for a `DELETE`.
  Metadata as for a `DELETE` (collection, `postgres.json.raw_bytes` for key columns that were base64).
- `create`: `Key` is the new key, `Payload.After` the new row, no `Before`.
- Neither carries `postgres.key.old` or `postgres.key.check`. The old key is the delete's `Key`, where
  every processor that rewrites keys already acts; a second copy in metadata is one a key-hashing
  processor would miss.
- The two records are built before either is queued, so no error leaves the delete emitted without
  its create. If the old tuple cannot be decoded, nothing is emitted and the source stops.

### Positions

The logical replication change gives both records the same LSN and the same change key, so the key
is split as MySQL splits its row index (#283):

- The `create` keeps the change's own position: key `(C, n)`, the position the `update` had. A build
  that resumes from it, old or new, skips the whole change.
- The `delete` gets `Predecessor(C, n)` and `key_change_delete: true`. The key says what is true when
  only the delete was acknowledged: every change before this one was delivered, this one was not.
  `LastLSN` is the change's LSN, so the slot flush the ack reports is below `C`, and Postgres re-sends
  the transaction.

Order. With `(key, key_change_delete)` ordered lexicographically and `false < true`, positions are
strictly increasing record by record: the previous record has a key `<= Predecessor(C, n)` and no
field; the create has `(C, n)`. When the change is not the first of its transaction, the delete's key
equals the previous record's key, and the field is what keeps the two positions distinct. Conduit
refuses two records with one position (`CodeDuplicateSourcePosition`); it compares bytes.

Resume. When the start position has `key_change_delete` and a known key, the handler arms
`resumeKeyChangeDelete`. The subscription skips every change at or below the key, as for any
position. The first change it hands the handler must be an `UPDATE` with the key's successor
(`ChangeKey.Successor`, the inverse of `Predecessor`). For that change only the create is emitted.
Any other first change (another key, another message type, an update that does not change the key)
stops the source with `postgres.source.key_change_resume_mismatch`; that means the slot does not
deliver the stream the position came from, which the slot identity and the transaction check should
already have refused.

`allAcked` (the gate that lets an idle slot report the server's WAL end) compares the last acked key
with the last emitted change key. The subscription sets the emitted key after the handler returns for
the whole change, on the same goroutine that sends status updates, so the delete's ack (key below the
change) never opens the gate before the create is acked.

### Debezium output

Unchanged. The Debezium mode already emits a key change as one record (`debezium.op=u` with
`debezium.old_key`), which the Debezium processor writes as delete, tombstone and create, with one
position. A start in the Debezium mode from a `key_change_delete` position does not arm the resume
check: it delivers the change whole, a duplicate delete.

### The Postgres destination

No change. It applies the `delete` (by the old key) and the `create` (an upsert of the new key) as it
applies any delete and create. Before, it applied the single update as a delete of the old key and an
upsert of the new one, so the effect on the table is the same, including the foreign key behaviour (a
delete then an insert, never an `UPDATE` of the key, before and after). Two differences:

- The two statements are in one transaction when the two records are in one batch, which is the usual
  case because they are adjacent. When a batch boundary falls between them, a reader of the
  destination can see the old row gone and the new one not yet written until the next batch commits.
  A crash in between redelivers the create (positions above). This is a visibility window, not a loss.
- The destination's checks for `postgres.key.old` (`old_key_mismatch`, `old_key_type_mismatch`) are
  not reached by records from this version, since they carry no old key. They stay, because records
  from v0.27.0 to v0.28.2 (in flight at an upgrade, or in a dead-letter queue) still carry it.

Users of the Postgres destination need no migration.

## Failure modes

| What happens | Result | Test |
| --- | --- | --- |
| Crash after the delete is acked, before the create is | Restart from the delete's position emits the create, then the rest | `TestSource_KeyChange_ResumeAfterDelete` |
| Crash after both are acked | Restart from the create's position skips the change | same |
| Crash before the delete is acked | Restart from the previous position emits both | same (the insert case shares the delete's key) |
| Batch boundary between the two records | Both delivered in order; destination briefly without the row | positions test above |
| Rollback to v0.28.2 at a delete position | v0.28.2 ignores the field, re-emits the whole change as one update with `postgres.key.old`: a duplicate of the delete, no gap | `TestCDCPosition_PropertyKeyChangePair`, `test/downgrade/run-key-change.sh` |
| The first change after a delete position is not the key change | Stop with `postgres.source.key_change_resume_mismatch`, nothing emitted | `TestCDCHandler_KeyChangeResume` |
| Old tuple cannot be decoded | Stop, nothing emitted (no create alone) | `TestCDCHandler_KeyChangeSplit` |
| Deferrable PK, missing TOASTed value, uncarried key type | Stop with `postgres.source.key_change_unsupported`, as before | existing `TestCDCHandler_KeyChangeOldKey`, `TestSource_KeyChange_DeferrablePrimaryKeyStops` |
| A key change the database sees as no change (`1.50` to `1.5` in numeric, case in citext) | Split anyway: the row is deleted and created again, which converges | not a new case: the comparison is the one before #553 |
| A processor drops deletes, or a destination reorders deletes after upserts within a batch | The old row stays, or a same-key pair loses the row. Already true for any delete followed by an insert of the same key; not new | none |

## Upgrade and rollback

Against v0.28.2:

- **Upgrade.** v0.28.2 positions have no `key_change_delete` and read as before. A position at an
  `update` that v0.28.2 emitted for a key change is the change's own key, so the new build skips the
  change; a position before it makes the new build emit the delete and the create. Records v0.28.2
  already emitted carry `postgres.key.old`, which the destination still applies.
- **Rollback.** v0.28.2 reads a position from this build with the field ignored. At a create, or at
  any other record, it resumes exactly. At a delete it resumes one change early and emits that change
  as its single update: the Postgres destination applies it as before; another destination upserts the
  new key, and the old key was already deleted by the acked delete. It writes its next position without
  the field. After the rollback, new key changes are emitted the old way again, which is the bug
  rolling back brings back.
- **No format version bump.** The field is additive. A reader that ignores it resumes one change early
  and gets a duplicate, never a gap, so no reader has to be told the position is different, and there
  is nothing for a version number to signal. (A bump would not break a rollback either: v0.28.2 reads
  a position with a higher version, per the contract at `position.CurrentPositionVersion`. It would
  only add a version that means nothing to any reader.)

## Observability

- The new error code `postgres.source.key_change_resume_mismatch` names the position's change key,
  the change delivered instead, and the LSN.
- Key changes are visible downstream as delete/create pairs with positions that differ only in the
  change key and `key_change_delete`.

## Tests

- `TestSource_KeyChange_GenericDestination` (real Postgres): fails on `main`, passes with the change.
- `TestSource_KeyChange_ResumeAfterDelete` (real Postgres): restarts from each record of two key
  changes, with and without the field.
- `TestCDCHandler_KeyChangeSplit`, `TestCDCHandler_KeyChangeResume`: record shapes, positions,
  encoding with and without Avro, and the fail-closed cases.
- `TestCDCPosition_PropertyKeyChangePair` (rapid): positions distinct and ordered; resume exact for
  this build, duplicates only for a build without the field.
- `test/downgrade/run-key-change.sh`: v0.28.2 resumes from a delete position this build wrote, against
  a real server.

## Related

- #553, #386 (the old-key metadata), #331 (change keys), #338 (`Predecessor`).
- conduitio-labs/conduit-connector-vitess#188, ConduitIO/conduit-connector-mysql#283.
- `docs/design-documents/20261216-composite-primary-keys.md`, section 8 (the old-key metadata).
