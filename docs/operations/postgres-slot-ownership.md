# Runbook: `postgres.source.slot_owned_elsewhere` and `postgres.cleanup.slot_kept`

From v0.28.5 the Postgres source never takes over or drops a replication slot or a publication unless it can prove it
created it (#557). Proof means an owner tag that the source writes into the WAL, with the Conduit connector ID hashed
into it. The design is in `docs/design-documents/20261222-slot-ownership.md`. This page covers the four codes this adds.

## `postgres.source.slot_owned_elsewhere`

### Symptom

A source with no saved position (a new connector, or one that never saved a position) fails to start. The error names
the slot and gives the reason.

### Diagnosis

1. List the slot: `SELECT slot_name, database, active, active_pid, confirmed_flush_lsn FROM pg_replication_slots WHERE
   slot_name = '<slot>';`
2. Find out who else uses the name. If `active`, look up `active_pid` in `pg_stat_activity` (`application_name`,
   `client_addr`). If inactive, check the other pipelines on this database for the same `logrepl.slotName`. The default
   `conduitslot` is the usual cause.
3. Match the reason in the error:
   - **"another connection streams from it"**: another source or client holds the slot right now.
   - **"its last owner mark is another Conduit source's"**: another connector used the slot last.
   - **"it holds no owner mark"**: one of these created the slot: a person by hand, another client, or a connector
     version before v0.28.5 that has not run since the upgrade. A connector that was deleted and created again to
     re-snapshot, with the old slot kept, also lands here.
   - **"not a logical replication slot of this database"**: the name is taken in another database (slot names are
     shared by the whole server).
   - **"this server ... cannot carry the owner marks"**: Postgres 13 or a standby.
   - **"no connector ID"**: the host passed no connector ID (Conduit always passes one).

### Remediation

- **Two sources on one name:** give this source its own `logrepl.slotName` and `logrepl.publicationName`, then start
  it again. Do not take the other source's slot.
- **A slot left over that nothing uses:** drop it with `SELECT pg_drop_replication_slot('<slot>');` and start again.
- **You want this source to take the slot over** (for example a hand-made slot, or a re-snapshot that should reuse the
  old slot): start once with `logrepl.allowSlotTakeover: true`, then remove the setting. The start logs
  `postgres.source.slot_takeover_accepted`. If another source or client still uses the slot, that one loses the
  changes this source consumes. Taking a slot over can also lose changes this source has not read yet: if this source
  ran before on a slot of this name and that slot was dropped and created again (the reason then is usually "holds no
  owner mark"), the takeover adopts the new slot, and the changes the old one held that were never delivered are lost.
  Set it only when you accept that; otherwise recreate the source connector so it snapshots the tables again.

## `postgres.cleanup.slot_kept` and `postgres.cleanup.publication_kept`

### Symptom

A deleted source logs one of these warnings. The delete itself succeeds. **A kept slot retains WAL on the server**
until someone drops it, so watch disk usage (`pg_replication_slots.wal_status`, `pg_wal` size).

### Diagnosis

The warning gives the reason and the statement that drops the object.

- **Slot kept, "another connection still streams from it"**: another source or client is using the slot. Leave it.
- **Slot kept, "its last owner mark is another Conduit source's"**: another source took the slot over (or uses the
  same name). Leave it.
- **Slot kept, "it holds no owner mark of this connector"**: one of these applies:
  - the connector never ran on v0.28.5 or later;
  - it crashed instead of stopping cleanly after acknowledging records;
  - another client created the slot.
- **Slot kept on Postgres 13 or a standby**: these servers can never prove ownership, so every slot is kept.
- **Publication kept**: either the connector did not create it (publications created before v0.28.5 carry no tag), or
  a logical replication slot remains in the database that may stream from it. A source created later with the same
  `logrepl.publicationName` uses it; if it does not publish that source's tables, the source refuses to start with
  `postgres.source.publication_mismatch` (see below).

### Remediation

Check that no pipeline or client uses the slot: no other `logrepl.slotName` with that name, and
`pg_replication_slots.active` is false. Then run the statement from the warning:

```sql
SELECT pg_drop_replication_slot('<slot>');
DROP PUBLICATION "<publication>";
```

A publication retains no WAL, but it is not inert: a source created later with the same `logrepl.publicationName`
uses it (see `postgres.source.publication_mismatch` below). Dropping one that a running source still uses stops that
source.

## `postgres.source.publication_mismatch`

### Symptom

A source refuses to start with `postgres.source.publication_mismatch` (path `logrepl.publicationName`). The message
names the configured tables the publication does not publish (`<table> (does not exist)` for a table that is not
there), or the operations (INSERT, UPDATE, DELETE) it does not publish.

### Diagnosis

The connector creates its publication only when none of that name exists, and otherwise uses the existing one. Find
out what it publishes:

```sql
SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate, pubviaroot
FROM pg_publication WHERE pubname = '<publication>';
SELECT schemaname, tablename FROM pg_publication_tables WHERE pubname = '<publication>';
```

Usual causes: a publication kept by the delete of an earlier connector (`postgres.cleanup.publication_kept`), often
during a re-snapshot after a table was added; a publication shared with another source on other tables; one made by
hand with a `publish` list; or a `tables` setting that gained a table the publication does not publish.

### Remediation

- Add the tables: `ALTER PUBLICATION "<publication>" ADD TABLE <table>, ...`. Changes made to them before this are
  not streamed: if the destination needs them, re-snapshot.
- Or publish every operation: `ALTER PUBLICATION "<publication>" SET (publish = 'insert, update, delete, truncate')`.
- Or, for a source with no saved position, set `logrepl.publicationName` to a name no other source uses; the connector
  creates a publication for exactly its tables. A source with a saved position must keep a publication that existed
  when its slot's position was written: a publication created later makes Postgres skip the earlier WAL of its tables.
- Or, if nothing else uses the publication, drop it (`DROP PUBLICATION "<publication>"`) before a new connector's
  first start.

## `postgres.source.start_position_lost`

### Symptom

A source refuses to start with `postgres.source.start_position_lost` (path `logrepl.slotName`).

### Diagnosis

The source has no saved position, Conduit did not announce the start as the connector's first (`LifecycleOnCreated`),
and the replication slot does not exist. One of these happened:

- the first run created the slot and stopped before any record was acknowledged, and the slot was dropped since (by
  hand, by a script, or invalidated and removed);
- `logrepl.slotName` was changed after the first start;
- the slot existed when this start checked it and was dropped before the start opened it (the message says "was
  dropped before the start opened it");
- the first start failed before it created the slot (a missing table, a publication mismatch or filter, a wrong
  password, a network error). Conduit announces a connector's first start once, and a failed first `Open` does not
  get the announcement again. Nothing was lost then, but the source cannot tell this case from the others.

Check `pg_replication_slots` for the slot name, and the source's earlier logs for `Logical replication started`.

### Remediation

- If `logrepl.slotName` was changed, set it back.
- Otherwise recreate the source connector (API: delete the connector and create it again; pipeline config file: give
  the connector a new `id`). The new connector starts as new: with `snapshotMode: initial` it snapshots again, and rows
  deleted upstream since the first start stay at the destination. With `snapshotMode: never` changes since the first
  start are not delivered.

## `postgres.source.slot_lost`

### Symptom

A running source stops with `postgres.source.slot_lost`: its replication slot was dropped while it streamed from it,
or, at the hand-off from the snapshot to CDC, while the snapshot ran (the slot is not in use then).

### Diagnosis

Dropping an active slot terminates its walsender first (`pg_terminate_backend`, then `pg_drop_replication_slot`).
Find what did it: `logrepl.autoCleanup` of another connector configured with the same slot name on a version before
v0.28.5, an operator, or a maintenance script. The server log shows the terminated walsender.

### Remediation

Stop whatever drops the slot. The restart is refused (`postgres.source.slot_wal_gap` with a saved position,
`postgres.source.start_position_lost` without), because the changes the slot retained are gone: recreate the connector
to snapshot again, or, with a saved position, accept the gap once with `logrepl.allowWALGap: true` and remove it after
the first record is delivered.

## `postgres.source.slot_replaced` while the source streams

### Symptom

A running source stops with `postgres.source.slot_replaced`, and the message says "was replaced while this source
streamed from it".

### Diagnosis

The stream ended (usually `terminating connection due to administrator command`, SQLSTATE 57P01), and the slot of
that name that exists now is not the one the source streamed from: its `confirmed_flush_lsn` is past every position
the source's slot could have reached, or it is not a logical slot of this database. Something terminated the
walsender, dropped the slot and created it again under the same name (a reset script, another source with the same
`logrepl.slotName` on its first start), or another client consumed or advanced the slot once the walsender was gone.
A walsender terminated with the slot kept does not give this code: the source stops with the server's error, and a
restart resumes.

### Remediation

Stop whatever replaces or consumes the slot. The restart is refused (`postgres.source.slot_replaced` with a saved
position, `postgres.source.slot_owned_elsewhere` without), because the changes the old slot retained are gone:
recreate the connector to snapshot again, or, with a saved position, accept the gap once with
`logrepl.allowWALGap: true` and remove it after the first record is delivered. Do not use
`logrepl.allowSlotTakeover` to get past `slot_owned_elsewhere` here: it adopts the new slot and loses the same
changes.

## `postgres.source.slot_replaced` on a start with no saved position

### Symptom

A source with no saved position refuses to start with `postgres.source.slot_replaced`, and the message says "changed
after this start checked it" and "This start has no saved position".

### Diagnosis

The start found its slot and accepted it, then, before the stream held it, the slot of that name moved past the
`confirmed_flush_lsn` the start read: it was dropped and created again under the same name (a reset script, another
source with the same `logrepl.slotName` on its first start), or another client consumed or advanced it. Streaming
from it would skip the changes the checked slot held.

### Remediation

Stop whatever replaces or consumes the slot. Then recreate the source connector, as for
[`postgres.source.start_position_lost`](#postgressourcestart_position_lost); changes the checked slot held may be
missing at the destination.

## `postgres.source.publication_filtered`

### Symptom

A source refuses to start with `postgres.source.publication_filtered` (path `logrepl.publicationName`), naming tables
with `(row filter)` or `(column list)`.

### Diagnosis

The publication (Postgres 15+) has a row filter (`FOR TABLE t WHERE ...`) or a column list (`FOR TABLE t (a, b)`) on
a configured table, or on a partition or partition root of one. Postgres does not stream the rows the filter rejects
or the columns the list leaves out, and the source would never see them. The connector never creates such a
publication. `SELECT * FROM pg_publication_tables WHERE pubname = '<publication>'` shows the `rowfilter` and
`attnames` of each table.

### Remediation

- Remove the filters: `ALTER PUBLICATION "<publication>" SET TABLE ...` with every table of the publication and no
  `WHERE` clause or column list. Changes the filters dropped before that are not streamed: re-snapshot if the
  destination needs them.
- If the filtering is on purpose and the destination must not get those rows and columns, set
  `logrepl.allowPublicationFilters: true`. Every start then logs `postgres.source.publication_filters_accepted` with
  the filtered tables.
- If this was the connector's first start, recreate the connector after the fix (see
  [`postgres.source.start_position_lost`](#postgressourcestart_position_lost)).
