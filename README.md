# Conduit Connector PostgreSQL

The PostgreSQL connector is a [Conduit](https://github.com/ConduitIO/conduit)
plugin. It provides both, a source and a destination PostgresSQL connector.

## Compatible systems

A system is listed as compatible only when a CI job runs this connector's whole
integration suite against it (`go test -race ./...` plus the slot invalidation
run, the same as `make test`, which includes the SDK acceptance suite v2). The
jobs are in `.github/workflows/compat.yml`, the images are pinned by digest, and
`make test-compat` runs one locally. Nothing here is claimed from a vendor's
documentation.

| System | Version tested | Result | Caveats |
| --- | --- | --- | --- |
| PostgreSQL (bitnami `postgresql-repmgr`) | 17.5.0 | Pass (`test` job, every PR) | The reference. |
| TimescaleDB (`timescale/timescaledb`) | 2.32.2 on PostgreSQL 17.12 | Pass (`compat (timescaledb)`) | `TestImport_RetreatedSlotIsRefused` is skipped: servers from 17.6 refuse to move a slot back, which that test needs (stock `postgres:17.12` skips it too). The suite uses plain tables; hypertables and compressed chunks are not exercised. |
| pgvector (`pgvector/pgvector`) | 1.0.0 on PostgreSQL 17 | Pass (`compat (pgvector)`) | Same skip as above. The suite does not create `vector` columns; the connector's handling of that type is not claimed. |
| Supabase (`supabase/postgres`) | 17.12.0.006 | **Fails, not supported** | The image sets `extra_float_digits = 0`, and CDC then delivers `float4` and `float8` values rounded (3.4028235e+38 as 3.40282e+38) with no error. Tracked in [#519](https://github.com/ConduitIO/conduit-connector-postgres/issues/519). It is not in the CI matrix; `make test-compat COMPAT_COMPOSE=supabase COMPAT_PG_IMAGE=<image>` reproduces it. |
| Neon, Amazon Aurora, Google AlloyDB, Google Cloud SQL | | Untested, needs account | Not claimed. They need a cloud account, which CI does not have. |

Tests that need extra infrastructure (`test/externalstate`, `test/failover`,
`test/tls`) have their own compose files and are not part of this matrix.

<!-- readmegen:description -->
## Connection and SCRAM authentication

Source and destination connect with the `url` setting. Over TLS with SCRAM
authentication, the connector does not use channel binding unless you ask for it:
`channel_binding=prefer`, the default of the pgx driver since 5.9, is mapped to
`disable`, which is how the driver behaved in earlier releases. Channel binding
(SCRAM-SHA-256-PLUS) fails against a server with an Ed25519 certificate and behind
a proxy that terminates TLS and passes the SCRAM exchange through. Add
`channel_binding=require` to the URL, or set `PGCHANNELBINDING=require` in the
environment of the Conduit process, to require it. The driver reads
`PGCHANNELBINDING` when the URL has no `channel_binding`. An explicit `prefer`,
in the URL or in the environment, is also mapped to `disable`; `require` and
`disable` are kept.

```
postgres://user:pass@host:5432/db?sslmode=require&channel_binding=require
```

### Dialer supplied by the host

If the process that runs the connector puts a dialer on the context (see
`github.com/conduitio/conduit-commons/dialer`), the connector opens every
network connection through it: the destination connection and its reconnects,
and for the source the pool connections, the snapshot reads, the replication
connection, and the slot and publication cleanup. Host
names in the URL are then passed to the dialer unresolved, so it decides how to
resolve them. Without a host dialer, nothing changes: the driver dials and
resolves the addresses itself. A connector setting cannot supply the dialer.

### Upgrading from v0.14.x: connection string parsing

This version uses pgx 5.11, which parses connection strings like libpq does.
Most URLs are unaffected. Check yours if it relies on one of these (the full
list is in the pgx 5.11.0 changelog):

- `+` in a query value is literal, no longer a space; encode a space as `%20`.
- If a query parameter is repeated, the last one wins (the first used to).
- An IPv6 host in a URL needs brackets: `postgres://[::1]/db`.
- In a `key=value` connection string a backslash escapes the next character,
  so a Windows path must be written `sslcert=C:\\path\\to\\cert`.
- Default locations of the client certificate, key and `.pgpass` file are
  resolved from `$HOME` instead of the OS account's home directory.

## Upgrading to v0.25.2

v0.25.2 stops at what earlier versions skipped silently, so a pipeline can fail on its
first start or at its next `TRUNCATE`:

- **`postgres.source.truncate_refused`**: the stream reached a `TRUNCATE` of a captured
  table (the error names the tables and the LSN). Earlier versions skipped it with a
  warning and the destination kept the removed rows. Fix: repair the destination
  (truncate the same tables there, or re-snapshot), then start once with
  `logrepl.allowTruncateSkip: true` and remove it afterwards; while it is set every
  `TRUNCATE` is skipped with a warning.
- **`postgres.source.publication_skips_truncate`**: the publication does not publish
  `truncate`, so Postgres would drop every `TRUNCATE` unseen. Fix: run
  `ALTER PUBLICATION <publication> SET (publish = 'insert, update, delete, truncate')`
  (the error prints it with the publication's name), or accept the loss with
  `logrepl.allowTruncateSkip: true`.
- **Debezium mode**: `debezium.skipped.operations=t` (the only supported value) means no
  truncate events are emitted; it does not skip the `TRUNCATE` any more. A pipeline that
  relied on Debezium's default of skipping truncates sets
  `logrepl.allowTruncateSkip: true` to keep that behaviour.
- **`postgres.source.slot_identity_unverified`** on the first start after upgrading from
  v0.17.4 or earlier: see "Upgrading from v0.17.4 or earlier" under "Resuming on a
  replication slot that was replaced" below.
- **`postgres.source.slot_identity_unverifiable`** on Postgres 13 or a standby: the slot
  is past the saved position, which earlier versions caused themselves by advancing an
  idle slot. This is the most likely first-start failure on those servers. If nothing
  but this pipeline uses the slot, start once with `logrepl.allowUnverifiedSlot: true`
  and remove it after the first change is delivered; otherwise re-snapshot. The setting
  accepts a slot past the position with an `UNVERIFIED SLOT ACCEPTED` warning on every
  start where it is set: if another client did advance or replace the slot, the changes
  in between are skipped and never delivered. It does not accept a position that
  carries a slot identity (`postgres.source.slot_identity_unprovable`). On those servers
  the idle slot is no longer advanced, so WAL is retained while the publication is idle:
  bound it with `max_slot_wal_keep_size` or write to a published table periodically. See
  the Postgres 13 and standby item under "Resuming on a replication slot that was
  replaced" below.
- **`postgres.destination.value_not_representable`** (destination): a float with a
  fraction, NaN, an infinity or a value outside the int64 range written to an integer
  column or integer array, or a time with a part below a microsecond written to a
  `timestamp`, `timestamptz` or `time` column. Earlier versions truncated it (2.5 was
  stored as 2) and acknowledged the record. Fix: change the column to a type that holds
  the value (`numeric` or `double precision` for a fraction), or round or truncate the
  value before the destination, for example with a processor. With
  `default_query_exec_mode=exec` or `simple_protocol` the destination does not know the
  column type, so a time with a part below a microsecond is refused for every column,
  `json`, `jsonb` and `text` included. See "Keys, columns and acknowledgements" below.
- **`postgres.destination.numeric_column_type`** (destination): a decimal (`big.Rat`)
  value written to a column whose type does not store a number as a number
  (`boolean`, `date`, `timestamp`, `timestamptz`, `interval`, `bytea`, `money`,
  `json`, `jsonb`, `xml`, `bit`, `inet` and others), or whose type cannot be resolved.
  Earlier versions stored it silently (`1` as `true`, `20261012` as a date). The
  error names the column and its type, and nothing in the batch is written or
  acknowledged. Fix: change the column to `numeric`, an integer, `real` or
  `double precision` type (or `text`, `varchar`, `char` or `oid` for a value that
  fits), or convert the field before the destination, for example with a
  processor. See "Numeric columns" below.

## Source

The Postgres Source Connector connects to a database with the provided `url` and
starts creating records for each change detected in the provided tables.

Upon starting, the source takes a snapshot of the provided tables in the database,
then switches into CDC mode. In CDC mode, the plugin reads from a buffer of CDC events.

### Snapshot

When the connector first starts, snapshot mode is enabled. The connector acquires
a read-only lock on the tables, and then reads all rows of the tables into Conduit.
Once all rows in that initial snapshot are read the connector releases its lock and
switches into CDC mode.

This behavior is enabled by default, but can be turned off by adding
`"snapshotMode": "never"` to the Source configuration.

#### Rows keyed 0 or below (v0.14.0 to v0.19.0)

The initial snapshot of v0.14.0 to v0.14.6 and v0.15.0 to v0.19.0 skipped every
row whose primary key was 0 or negative: it read the table from `key > 0`. The
slot only holds changes made after the snapshot, so those rows were delivered
only if they changed later. No error was logged. A table is affected if it had
rows keyed 0 or below when its snapshot ran; tables keyed from 1 (the bigserial
default) are not.

Fixed in v0.20.0. v0.20.0 and later read them:

- A new snapshot reads every key.
- A snapshot that was in progress on an affected version resumes and first reads
  the rows keyed 0 or below that it skipped, then continues where it stopped. A
  crash during that catch-up resumes it.
- A pipeline that finished its snapshot on an affected version cannot be repaired
  by the connector. On its first start it checks each table and logs a warning
  with the code `postgres.source.snapshot_low_keys_skipped` for every table that has
  rows keyed 0 or below. The warning is shown until the first record of that run
  is acknowledged. It can be a false positive: a pipeline that never ran a
  snapshot, or whose rows changed since, lost nothing.
  The check waits at most 5 seconds per table. If a table is locked, or the
  connector's role cannot SELECT from it, it logs a warning with the same code and
  the pipeline starts anyway; the check runs again on the next start.

To recover the rows of a table the warning names, do one of the following:

- Run its snapshot again: create a new pipeline, or reset the pipeline's position.
- Touch the rows, so the stream delivers them as updates, which destinations that
  upsert by key apply as inserts: `UPDATE <table> SET <key> = <key> WHERE <key> <= 0`.

To check a table yourself: `SELECT count(*) FROM <table> WHERE <key> <= 0`.

### Change Data Capture

This connector implements Change Data Capture (CDC) features for PostgreSQL by
creating a logical replication slot and a publication that listens to changes in the
configured tables. Every detected change is converted into a record. If there are no
records available, the connector blocks until a record is available or the connector
receives a stop signal.

#### Read size, latency and memory

With `sdk.batch.size` unset (0), CDC reads up to 8192 records at a time. Before
this default it was 1000. In ConduitIO/conduit's v0.21 CDC-parity suite the
larger read raised throughput at shipped defaults by 51% with a file
destination, 24% with Kafka and 13% with S3. With a Postgres destination it
made no difference, so a Postgres-to-Postgres pipeline pays the costs below
for no gain. It has two costs:

- **Latency.** A partial batch is sent after at most about 1 s. A stream of
  1,000 to 8,192 records per second used to fill a batch in under a second and
  now waits for that timer. At 4,000 records/s, measured lag rose from 0.25 s
  to 1.0 s with a Postgres destination, and from 0.50 s to 1.25-1.50 s with
  Kafka.
- **Memory.** Every CDC position carries one short hash per captured table
  (#482), so it still grows with the number of tables: about 140 bytes at 1
  table and about 3.6 KB at 50 tables with 38-character table names (less
  with shorter names). A record is about 2 KB at 1 table and about 5.5 KB at
  50 tables. A pipeline can hold three full batches at once: about 48 MB at 1
  table, 135 MB at 50 tables and 400 MB at 200 tables. These figures are
  computed from the pinned version 6 position sizes, not measured. Positions written by
  earlier releases carry a longer history until each table has been seen
  again, so the first run after an upgrade can be larger.

Set `sdk.batch.size: 1000` on a latency-sensitive or many-table pipeline to get
the previous behaviour back.

#### Logical Replication Configuration

When the connector switches to CDC mode, it attempts to run the initial setup commands
to create its logical replication slot and publication. A source with a saved position
resumes from the slot with the configured name. A new source (no saved position) uses an
existing slot of that name only if it created it itself; see
[One slot per source](#one-slot-per-source).

The Postgres user specified in the connection URL must have sufficient privileges to
run all of these setup commands, or it will fail.

Example pipeline configuration that's using logical replication:

```yaml
version: 2.2
pipelines:
  - id: pg-to-log
    status: running
    connectors:
      - id: pg
        type: source
        plugin: builtin:postgres
        settings:
          url: "postgres://exampleuser:examplepass@localhost:5433/exampledb?sslmode=disable"
          tables: "users"
          cdcMode: "logrepl"
          logrepl.publicationName: "examplepub"
          logrepl.slotName: "exampleslot"
      - id: log
        type: destination
        plugin: builtin:log
        settings:
          level: info
```

:warning: When the connector or pipeline is deleted, the connector drops the replication
slot and the publication it created (`logrepl.autoCleanup: true`, the default; set it to
`false` to keep them). It drops only what it can prove it created, see below.

#### One slot per source

Every source defaults to the slot `conduitslot` and the publication `conduitpub`. **Give
each source on a database its own `logrepl.slotName` and `logrepl.publicationName`.** Two
sources on one slot consume each other's changes, and before v0.28.5 deleting either one
dropped the slot the other depended on, with every change it had not delivered (#557).

Since v0.28.5 the connector fails closed instead:

- Every slot identity beacon the source writes into the WAL also carries an owner tag, a
  hash of the Conduit connector ID and the slot name, and the source writes one more
  when it stops. The last owner tag a slot still decodes names the source that owns it.
  A slot created by anything else carries none.
- A source with no saved position that finds an existing slot of its name uses it only
  if the slot's owner tag is its own (an earlier start that stopped before saving a
  position). Otherwise it refuses to start with `postgres.source.slot_owned_elsewhere`,
  which names the slot and the reason: another connection streams from it, another
  source owns it, it carries no owner tag (created by hand, by another client, or by a
  version before v0.28.5 that has not run since), or the server cannot carry owner tags
  (Postgres 13, a standby). Fix: set a unique `logrepl.slotName` and
  `logrepl.publicationName`. If the slot is left over and nothing uses it, drop it
  (`SELECT pg_drop_replication_slot('<slot>')`). To take a slot over on purpose, start once
  with `logrepl.allowSlotTakeover: true` and remove it afterwards: from then on the slot
  carries this source's owner tag. Taking over a slot another source or client still uses
  is data loss for that one: it loses the changes this source consumes. It can also lose
  changes this source has not read yet: if this source ran before on a slot of this name
  and that slot was dropped and created again, the takeover adopts the new slot, and the
  changes the old one held that were never delivered are lost. Set it only when you accept
  that.
- A source with a saved position is checked by its position (see
  [Resuming on a replication slot that was replaced](#resuming-on-a-replication-slot-that-was-replaced)).
  Pipelines that ran before the upgrade keep running with no setting. If its slot carries
  another connector's owner mark (`logrepl.slotName` was changed to another source's slot),
  it refuses to start with `postgres.source.slot_owned_elsewhere`, unless
  `logrepl.allowSlotTakeover: true`.
- Deleting a source drops its slot only if the slot's last owner tag is its own, and
  never terminates the connection that streams from a slot: a slot still in use after
  10 seconds is kept. It drops the publication only if the connector created it (it
  writes an owner tag into the publication's comment) and no logical replication slot
  remains in the database, since any of them may stream from it. Everything kept is
  logged as a warning, `postgres.cleanup.slot_kept` or `postgres.cleanup.publication_kept`,
  with the reason and the statement that drops it by hand. **A kept slot retains WAL**:
  check for these warnings after deleting a source, and drop the slot once you know
  nothing uses it. Slots of sources deleted before they ever ran on v0.28.5, slots on
  Postgres 13 or a standby, and publications created before v0.28.5 are always kept.
- A kept publication is not inert: a source created later with the same
  `logrepl.publicationName` uses it as it is. Since v0.28.5 a source refuses to start
  when its publication exists and does not publish every configured table, or does not
  publish INSERT, UPDATE and DELETE, with `postgres.source.publication_mismatch` (#511):
  Postgres would stream nothing of those tables and the source would see no change,
  with no error. A publication that publishes more tables than configured (a superset,
  `FOR ALL TABLES`, `FOR TABLES IN SCHEMA`) is accepted, as before. Row filters and column
  lists on a publication you created are honoured as your choice: the connector does not
  check them, and Postgres streams only the rows and columns they select.

Two residual risks of the owner tag, accepted by the maintainers for v0.28.5:

- **Same connector ID in two Conduit instances.** The tag is derived from the Conduit
  connector ID, and a pipeline provisioned from a config file has a deterministic ID
  (`<pipeline>:<connector>`). Two Conduit instances that run the same pipeline file
  against one database with the same slot name compute the same tag, so the second
  instance's first start takes over the first instance's stopped slot, and either
  instance's delete can drop it. The other instance's next restart is then refused (the
  slot identity check, #442), so it is not silent, but changes are consumed by the wrong
  instance. Give each instance its own `logrepl.slotName` and `logrepl.publicationName`.
- **Forged owner tags.** The tag is a hash of the connector ID, not a secret, and it is
  not authenticated. Any role that can call `pg_logical_emit_message` (Postgres grants it
  to `PUBLIC`) and knows or guesses another connector's ID can write a message that names
  that connector as the slot's owner, so that connector's delete drops the slot. The role
  needs no `REPLICATION` attribute. Mitigation: revoke the function from `PUBLIC` and grant
  it only to the connector's role. The signatures differ by version (checked on 13.x,
  14.x, 16.16, 17.5 and 18.7):

  ```sql
  -- Postgres 13 to 16
  REVOKE EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text) FROM PUBLIC;
  REVOKE EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, bytea) FROM PUBLIC;
  GRANT EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text) TO <connector role>;
  -- Postgres 17 and later
  REVOKE EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text, boolean) FROM PUBLIC;
  REVOKE EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, bytea, boolean) FROM PUBLIC;
  GRANT EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text, boolean) TO <connector role>;
  ```

  The connector writes only the `text` variant; a superuser keeps both. It logs
  `postgres.source.slot_beacon_public` at start while `PUBLIC` can still call it. A
  forged message can also make a slot unprovable (its delete then keeps it, and a fresh
  start refuses it); that direction fails closed.

#### Resuming after the replication slot was lost

The slot is what keeps Postgres from discarding the changes the pipeline has not
acknowledged yet. If the pipeline has a saved position and its slot no longer
exists, a new slot starts at the current WAL and every change in between is gone.
This happens when the slot was dropped by hand, removed by `logrepl.autoCleanup`
while the position was kept, invalidated and then dropped (`max_slot_wal_keep_size`),
or not carried over by a failover or promotion to another server (slots are not
copied to a standby before Postgres 17, or without `failover=true`). The connector
does not carry on from there. It refuses to start with the error code
`postgres.source.slot_wal_gap`, which names the slot, the position the pipeline
stopped at and the WAL position a new slot would start at. The same applies to a
position saved during an initial snapshot.

A pipeline with no position creates its slot only on the connector's **first start**.
Conduit saves a position only when a record is acknowledged, so a pipeline that stopped
before its first acknowledgement (a destination that failed from the start, a crash, a
deploy) restarts with no position, on the slot its first start created. Since v0.28.5, if
that slot is gone, the source refuses to start with `postgres.source.start_position_lost`
(path `logrepl.slotName`) instead of creating a new slot at the current WAL: that would
skip everything the first run read but did not deliver and every change made while no slot
existed, and a snapshot would not bring back rows deleted in the meantime. The source tells
a first start from a restart by Conduit's lifecycle call: Conduit calls the connector's
`LifecycleOnCreated` once, before a new connector's first start, and not on a restart.
To continue, recreate the source connector (for a pipeline config file, give the connector
a new `id`), which starts it as new and accepts that changes since the first start may be
missing; or, if `logrepl.slotName` was changed, set it back. The refusal also covers a
first start that failed before it created the slot (a wrong table, a publication
mismatch), which lost nothing: the source cannot tell the two apart, so recreate the
connector after fixing the cause. A host that opens the source without the lifecycle call
(an embedder using the SDK directly, or a Conduit version without lifecycle events) must
call `LifecycleOnCreated` before a new source's first `Open`, or every such start whose slot
does not exist yet is refused.

While a source streams, a slot dropped under it (dropping an active slot terminates its
connection first) stops the read with `postgres.source.slot_lost`, and the restart is
refused as above. A slot dropped and created again under the same name while the source
streams stops the read with `postgres.source.slot_replaced`.

To recover, first check that `logrepl.slotName` is the name the pipeline has
always used. Then re-snapshot: stop the pipeline, delete the source connector and
create it again so it has no position. If the slot is still there after the delete (a
`postgres.cleanup.slot_kept` warning, or `logrepl.autoCleanup: false`), drop it first or
give the new connector its own `logrepl.slotName`: a new connector does not take over a
slot it did not create. With `snapshotMode: initial` every table is
read again and every row is delivered again, so the destination must tolerate
duplicates (an upsert or keyed destination does).

To accept the loss instead, set `logrepl.allowWALGap` to `true`. This is data
loss: the skipped changes are never delivered, and the connector logs a warning
when it takes the setting. Remove it after a record has been delivered, not
before: until a position with the new slot key is saved, a restart from the old
position is refused again. On an idle source, write a row to a captured table to
get a record through. Left on, the next lost slot is accepted with a warning only.

#### Resuming on a replication slot that was replaced

A slot dropped and created again under the same name exists and is healthy, but it
starts at the WAL of its creation, so the changes between the saved position and
then are gone just the same. Postgres gives a slot no identity to tell it from the
original, so the connector keeps one itself (since v0.17.5). Every position carries
a random slot identity, and the connector writes it into the WAL as a logical
decoding message under the prefix `conduit.postgres.slot_identity` (a beacon). A
beacon also names a WAL position before which the pipeline needed nothing more when
it was written: every change committed before it had been delivered and acked (or,
for the beacon written when a run opens the slot, the slot position that run
checked). The connector never advances an idle slot past that position of the last
beacon it received, so its own slot always still holds a beacon that covers it. On
a resume whose slot is past the saved position, the connector reads the slot without
consuming it (`pg_logical_slot_peek_binary_changes`) and looks for a beacon written
after the slot's `confirmed_flush_lsn` whose position is at or past it. A slot that
holds none is refused with the error code `postgres.source.slot_replaced`, which
names the slot, the saved position and the slot's `confirmed_flush_lsn`. The same
refusal covers the pipeline's own slot when another client advanced or consumed it
(`pg_replication_slot_advance`, `pg_logical_slot_get_changes`) past changes the
pipeline had not delivered, including changes the pipeline had received but not
acked when it stopped. A slot another client moved only over changes the pipeline
had already delivered and acked loses nothing and is accepted. A slot swapped between the check (or, on a fresh start, its creation) and the
start of streaming is refused once streaming holds it, also after a snapshot of hours.
A beacon is written only while this pipeline's own stream holds the slot (or, before
streaming starts, while the slot is idle and where the pipeline checked it), so a beacon
can never land in a slot that replaced it. Recover as from a lost slot: re-snapshot, or
accept the loss with `logrepl.allowWALGap: true` for one start.

The check also refuses a position written on another WAL history, with
`postgres.source.wal_history_changed`: every position names the cluster's system
identifier and timeline, so a different server at the same address, a point-in-time
recovery or failover that left the position's timeline before the position, a restore
to an earlier timeline, and a server whose WAL is behind the position (a restored backup,
snapshot or VM image) are refused instead of resuming at LSNs that now name other
changes. A restore on the same timeline whose new WAL has already passed the position
when the pipeline starts is caught by the position's transaction: every position also
names the xid and commit time of the transaction it was taken in (for a schema drift
marker, of the transaction it halted before), and a resume whose slot is at or below
the position checks that the slot still decodes that transaction, with the same xid and
commit time, at that commit LSN. A position written before v0.17.5 names no xid; the
check then requires a transaction committing at its commit LSN. On Postgres 15+, a
publication or row filter changed since the position can hide the transaction and
refuse a database that was not restored; start once with `logrepl.allowWALGap: true`
then. Re-snapshot pipelines after restoring their source database.

What it needs and what it costs:

- The connector's role must be able to call `pg_logical_emit_message`, which
  Postgres grants to `PUBLIC` by default. If it was revoked, the connector refuses to
  start with `postgres.source.slot_beacon_failed`; grant it back with
  `GRANT EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text) TO <role>`
  (Postgres 14 to 16) or
  `GRANT EXECUTE ON FUNCTION pg_logical_emit_message(boolean, text, text, boolean) TO <role>`
  (Postgres 17+). Peeking needs `REPLICATION`, which the connector already needs.
- A beacon holds a random nonce, a WAL position and an HMAC-SHA256 made with a secret
  key that exists only in the pipeline's position (Conduit's position store). The key
  never reaches the database or a log (logs show an 8-digit fingerprint), so a role that
  can call `pg_logical_emit_message` cannot forge a beacon, and a genuine one copied into
  a replaced slot is refused. Treat the position store as sensitive. A beacon holds no
  row data and no configuration.
- Hardening: `pg_logical_emit_message` lets any role that can connect write messages into
  the WAL, including forged slot owner tags (see "Forged owner tags" above). Revoke both
  variants from `PUBLIC` (the `text` and the `bytea` one, with the statements above for
  your version) together with the `GRANT` to the connector's role; the connector logs
  `postgres.source.slot_beacon_public` at start while PUBLIC still has it.
- **Who can read the key.** Records carry their positions, Conduit hands them to
  destinations, and its API returns the source's position (`sourceState.position`). So
  the key can be read wherever records or that API are, for example in a Kafka topic of
  OpenCDC records. Forging a beacon with it still needs the rights to drop and recreate
  the slot (`REPLICATION` or superuser) and to write into the WAL.
- `logrepl.allowWALGap` gives the slot it accepts a new key. **Remove `allowWALGap` only
  after a record has been delivered**: until a position with the new key is saved, a
  restart from the old position is refused again, so an attempt that created the slot and
  failed before saving never passes for the original. On an idle source that can take a
  while; write a row to a captured table to get a record through.
- Other logical consumers of the database that decode messages, such as Debezium with
  messages enabled, see the beacons; Debezium can filter them with
  `message.prefix.exclude.list`.
- One small transaction per start, and at most one per status interval (10 seconds)
  while the pipeline is idle, after it acked records or once the server has written at
  least 512 bytes of WAL since the last beacon. An idle database stays idle. An idle
  slot reaches the WAL end as of the last beacon about two status intervals after the
  last ack (the beacon itself, and WAL written after it, stay until the next one). Beacons commit
  with `synchronous_commit = local`, so a synchronous standby that is down does not block
  them.
- If beacons cannot be written while the pipeline runs (the connector logs
  `postgres.source.slot_beacon_unavailable` with `retained_wal_bytes`), the idle slot is
  held at the last beacon for at most `logrepl.slotIdentity.beaconFailureTimeout`
  (default 5 minutes; the WAL held back is at most that time's worth). Then the slot
  advances without beacons, so its WAL cannot fill the disk, and the connector logs the
  same code as an error. Until a beacon is written and delivered again, a restart is
  refused with `slot_replaced`. The connector keeps trying: fix the cause (usually the
  `GRANT` above) while the pipeline runs, and it recovers on its own (it logs that the
  slot can be proven again). If the pipeline was stopped in that state, start it once
  with `logrepl.allowWALGap: true`.
- The check reads the slot from its `restart_lsn`; a long-running transaction can hold
  that far back and make it slow, and so can a large backlog: it reads as far as it must,
  never giving up early. `logrepl.slotIdentity.checkTimeout` (default 10 minutes) bounds
  it; a check that times out or cannot read the slot refuses the start with
  `postgres.source.slot_identity_check_failed`, which is retried. Raise the timeout, or
  start once with `logrepl.allowWALGap: true` to take the slot unproven.
- Postgres 13 cannot send logical decoding messages to the connector, and a standby
  cannot write them. There positions carry no identity, and the only proof of the slot
  is the saved position: a slot at or below it loses nothing, whichever slot it is. So
  on such a server the connector **does not advance an idle slot past the last
  delivered change** (it logs `postgres.source.slot_identity_unsupported` at every
  start to say so): the server keeps the WAL written since that change until the next
  one is delivered. Bound it with `max_slot_wal_keep_size` (a slot that loses its WAL
  is refused with `slot_invalidated`, never skipped), or write to a table of the
  publication periodically. A slot past the saved position is refused with
  `postgres.source.slot_identity_unverifiable`: another client that advanced or
  replaced it would skip the changes in between, and nothing on such a server tells
  that slot from the pipeline's own. Expect it once after upgrading from a version
  that accepted such slots (those advanced idle slots past the position), and on a
  restart from a snapshot position (it names no LSN). If nothing but the pipeline uses
  the slot, start once with `logrepl.allowUnverifiedSlot: true` (it logs the
  `slot_identity_unverifiable` code as an `UNVERIFIED SLOT ACCEPTED` warning) and
  remove it after the first change was delivered; otherwise re-snapshot. A position
  that does carry an identity (written on a primary) is never accepted unproven there:
  it is refused with `postgres.source.slot_identity_unprovable`. A slot on a standby
  is a slot of the standby, never the primary's, even when it can decode the primary's
  beacons.

Upgrading from v0.17.4 or earlier:

- **Before the upgrade**, check that the connector's role may call
  `pg_logical_emit_message` (only databases that revoked it from PUBLIC are affected):
  `SELECT has_function_privilege('<role>', 'pg_logical_emit_message(boolean, text, text, boolean)', 'EXECUTE');`
  on Postgres 17+, or with `(boolean, text, text)` on 14 to 16. If it returns false,
  grant it, or the first start fails with `postgres.source.slot_beacon_failed`.
- A saved position from those versions has no slot identity. If the slot is not past
  it, it is proven by the position alone. Otherwise (the usual case, since older
  versions advance an idle slot to the WAL end) the connector cannot tell whether
  another client advanced or replaced the slot, and since v0.25.2 the start is refused
  with `postgres.source.slot_identity_unverified` (path `logrepl.slotName`); earlier
  versions took the slot over with only a warning. **Fix:** if nothing but this
  pipeline uses the slot, start once with `logrepl.allowUnverifiedSlot: true` and remove
  it after the first change was delivered. That start takes the slot over and logs the
  same code as a warning, with `unproven_wal_bytes`, the stretch of WAL nothing proves.
  Protection begins at the first record saved after the upgrade; until then every start
  needs the setting again. Otherwise re-snapshot the pipeline.
- Such a position also does not name the WAL history it was written on, so the first
  start logs `postgres.source.wal_history_unverified` (with a fingerprint of the server's
  system identifier and its timeline): a restore, point-in-time recovery or another server
  at the same address before the upgrade would go unnoticed. That protection, too, starts
  once the next position is saved.
- If anyone dropped and recreated a pipeline's slot, or restored or replaced its source
  database, since that pipeline last delivered a record, re-snapshot that pipeline: the
  changes in between may be gone, and nothing can tell after the fact.

Failover (Postgres 17+, `failover = true` slots synchronized to a standby): the
identity survives a promotion when the primary lists the standby's physical slot in
`synchronized_standby_slots`, the setting Postgres requires for a failover that keeps
logical consumers consistent. Without it the standby can lag behind the beacon the
slot was advanced to, and the first start after a promotion can be refused with
`postgres.source.slot_replaced` (no data is lost; check the slot and start once with
`logrepl.allowWALGap: true`). After a promotion, set `synchronized_standby_slots` on
the new primary to slots that exist there: decoding a failover slot waits for every
slot it names. The connector does not create failover slots, so a `failover = true`
slot is created by hand before the pipeline's first start, and that start needs
`logrepl.allowSlotTakeover: true` once (see [One slot per source](#one-slot-per-source)).

After a `pg_upgrade`: the new cluster can have another system identifier, and the
migrated slot is a new slot, so the start is refused with
`postgres.source.wal_history_changed` or `postgres.source.slot_replaced`. pg_upgrade
migrates logical slots only once they decoded all WAL. If the pipeline had delivered
every change before the upgrade, nothing is lost: start once with
`logrepl.allowWALGap: true` (the warning says `WAL HISTORY CHANGE ACCEPTED`), and remove
it after a record has been delivered. Otherwise re-snapshot.

Moving the slot by hand: `pg_upgrade` (which recreates logical slots), a manual
`pg_replication_slot_advance`, and a rollback to v0.17.4 or earlier that ran while
the pipeline was idle all move the slot past the last beacon. The next start is
refused with `postgres.source.slot_replaced`. When you know nothing was skipped,
start once with `logrepl.allowWALGap: true` and remove it after a record has been delivered.
`pg_upgrade` also refuses to migrate a slot that has not decoded all WAL, and the
latest beacon is always ahead of the slot. Advance the stopped pipeline's slot with
`pg_replication_slot_advance` before the upgrade, and only once the pipeline has
delivered every change to the destination.

#### Invalidated replication slots

Postgres can invalidate a slot that fell too far behind (`max_slot_wal_keep_size`):
the slot still exists, but `wal_status` is `lost` (and, on Postgres 17+,
`invalidation_reason` is set), the WAL it needs is removed and it cannot be
streamed from. The connector refuses to start on it, with a fresh start or a saved
position, with the error code `postgres.source.slot_invalidated`. `logrepl.allowWALGap`
does not apply. Drop the slot (`SELECT pg_drop_replication_slot('<slot>')`), then
re-snapshot as above; a pipeline with no position only needs the slot dropped.

#### Importing a Debezium offset

`logrepl.import.debeziumOffset` starts a pipeline from a Debezium Postgres connector's
committed offset. Debezium commits an offset past a record it failed to write to Kafka
when it runs with `errors.tolerance=all`, with `event.processing.failure.handling.mode`
set to anything other than `fail`, or with producer acks other than `all`
(`producer.override.acks` on the connector, or `producer.acks` on the worker, set to
`0` or `1`). That record is in no Kafka topic, and an import of the offset resumes after
it, so it never reaches Conduit either. The connector cannot read the Kafka Connect
config, so you have to state it: since v0.25.0, the import is refused with
`postgres.import.delivery_unconfirmed` unless
`logrepl.import.debeziumOffset.confirmNoSkippedRecords` is `true`.

Set it only if, for the whole time Debezium ran up to the exported offset, the connector
had `errors.tolerance=none`, `event.processing.failure.handling.mode=fail` and producer
acks `all` (or `-1`, the same setting), the topics had `min.insync.replicas` above 1 and unclean leader election was
off. **A false confirmation loses records, silently.** If any of these did not hold, do
not import the offset: re-snapshot with `snapshotMode: initial` instead.

Upgrading: a pipeline that already imported an offset and still carries
`logrepl.import.debeziumOffset` is refused too, even though the setting is ignored once
the pipeline has a position. Releases v0.15.0 to v0.24.1 imported with no such check, so
such a pipeline may already be missing records. First check the same Debezium and Kafka
settings for the time Debezium ran before that import. If all of them held, remove
`logrepl.import.debeziumOffset`: once the pipeline has a position, nothing more can be
skipped.

If any of them did not hold, re-snapshot as for a lost slot (see "Resuming after the
replication slot was lost"). Setting `snapshotMode: initial` on the existing pipeline does
nothing, because a pipeline with a position never snapshots. Stop the pipeline, delete the
source connector and create it again without `logrepl.import.debeziumOffset`, so it has
no position, with `snapshotMode: initial`. In a pipeline config file, editing the
connector's settings is an update that keeps the position: remove the connector from the
file, or give it a new `id`. Every row is delivered again, so the
destination must tolerate duplicates (an upsert or keyed destination does). With
`logrepl.autoCleanup: true` (the default), deleting the connector drops the replication
slot and publication it created, when it can prove it created them, and the new connector
creates them. With `false`, or for a slot the delete cannot prove the connector created (it
logs `postgres.cleanup.slot_kept`), they stay, and the new connector refuses the old slot
with `postgres.source.slot_owned_elsewhere`: drop it first, or give the new connector its own
`logrepl.slotName`. A publication is also kept while any logical replication slot remains
in the database, and always when it was created before v0.28.5 (it logs
`postgres.cleanup.publication_kept`). If the kept publication does not publish every table
the new connector is configured with (the usual reason to re-snapshot is an added table), the
new connector refuses to start with `postgres.source.publication_mismatch`: add the tables
(`ALTER PUBLICATION <name> ADD TABLE <table>`), drop the publication, or give the new
connector its own `logrepl.publicationName`.

### Table Names and `opencdc.collection`

Each entry in `tables` is one table name, quoted as a single identifier and found
through the connection's `search_path`, the same way for the snapshot, the primary key
lookup and the publication the connector creates. Case is kept (`Orders` and `orders`
are two tables). A name with a dot is not split into schema and table: `public.orders`
looks for a table named `public.orders` and, when there is none, the source refuses to
start (`relation "public.orders" does not exist`). To read a table outside `public`,
put its schema in the connection's `search_path` (for example `&search_path=sales,public`
in `url`) and list the table by its bare name. `*` lists the names of the tables in
the `public` schema, and each name is then found through `search_path` like any
other entry: with a `search_path` that puts another schema with a same-name table
first, `*` reads that schema's table.

Every record of a configured table, snapshot and CDC, carries the configured name in
`opencdc.collection`, and its Avro subjects are `<name>_payload` and `<name>_key`.
CDC recognises a configured table by the table it resolved to when the source
started, so a table moved with `ALTER TABLE ... SET SCHEMA` while the pipeline runs
keeps its configured name and key column. A table renamed while the pipeline runs
is no longer the configured table: its records carry `<schema>.<new name>` and an
empty key, so after a rename-and-swap the retired table's deletes never reach the
configured collection. If a moved table and a new table under the configured name
are both streamed, the source stops with
`postgres.source.configured_table_ambiguous` instead of delivering both as the
configured table; a restart resolves the name again. The table that holds the name
after that restart was never snapshotted, so its existing rows are not delivered,
only its changes from then on. To deliver them, re-snapshot (stop the pipeline,
delete the source connector and create it again so it has no position; every
configured table is read again), or read only that table with a separate source
connector (`tables` set to it, `snapshotMode: initial`, its own `logrepl.slotName`
and `logrepl.publicationName`). After a restart the
configured name is resolved again, so changes replayed from before it can carry a
different collection than when they were first delivered if the name now means
another table.

A publication that already exists under `logrepl.publicationName` is used as it is, so
it can stream tables that are not in `tables` (in Debezium import mode, the publication
can cover more of Debezium's tables). The records of such a table carry the
schema-qualified name, `<schema>.<table>`, in `opencdc.collection` and in their Avro
subjects (the Avro record name stays `<table>_payload`/`<table>_key`, so a schema
name that is not a valid Avro name, such as `sales-eu`, still works), have no
snapshot and an empty key, and the connector logs a `WARN` with the
code `postgres.source.unconfigured_table` once per table. Up to v0.21.0 they carried
the bare table name, so a same-name table in another schema was merged into the
configured table's collection and keyed by its key column. Use a publication that
covers only the configured tables.

### Key Handling

The connector will automatically look up the primary key column(s) for the specified tables
and use them as the key value. If that can't be determined, the connector will return
an error.

A single-column primary key gives a record key with that one field, as it always did.
A **composite primary key** (more than one column) gives a record key with one field per
key column. The key is structured data, so its fields are listed by name, not in key
order; the order of the key columns (`pg_index.indkey`, the order of the `PRIMARY KEY (...)`
clause) is what the snapshot pages by and what the position records. Only the key columns
count: the `INCLUDE` columns of a primary key are not part of the key. The Postgres
destination already upserts and deletes on every key column, so a composite table needs
no destination setting.

- **Snapshot.** A composite key is read in key order with a row comparison
  (`(a, b) > (last_a, last_b) ORDER BY a, b`), which Postgres evaluates and serves from the
  primary key index. The snapshot of a composite key supports `smallint`, `integer` and
  `bigint` columns, like a single-column key. A table with another type in its primary key
  stops the start with `postgres.snapshot.composite_key_type_unsupported` while a snapshot
  would run; set `snapshotMode: never` for change data capture only, which works for any
  key types.
- **Replica identity.** The table's `REPLICA IDENTITY` must carry every primary-key
  column in deletes. `DEFAULT` and `FULL` always do. `USING INDEX` does only if the index
  includes every key column; otherwise Postgres sends deletes without the missing columns,
  and they cannot be applied downstream. The source refuses to open on such a table with
  the error code `postgres.replica_identity.excludes_key`, which names the missing
  columns. Fix it with `ALTER TABLE <table> REPLICA IDENTITY FULL`, or use a unique index
  that includes the primary key.
- **A primary key that changes.** Every position records each table's key columns and
  the primary key constraint. A start from a position written with another primary key is
  refused with `postgres.source.primary_key_changed`, and a primary key that changes while
  the pipeline runs stops it before any record under the new shape is emitted. Dropping and
  adding the same primary key counts. See "Primary Key Changed" below.
- **An update that changes a key column** (of a single-column or a composite key) is two
  records, from v0.28.4 on ([#553](https://github.com/ConduitIO/conduit-connector-postgres/issues/553)):
  a `delete` of the old key, then a `create` of the new key. The delete is the one a `DELETE`
  of the old row would give (its `Before` is the old row under `REPLICA IDENTITY FULL`); the
  create carries the new row. Any destination that applies records by key, this connector's
  destination included, then ends with the source's rows; no destination needs to read
  connector metadata. The Debezium output is unchanged (one record, which the Debezium
  processor writes as delete, tombstone and create).
  - **Positions.** The create has the change's own position. The delete's position carries
    the change key just below it and `key_change_delete: true`, so a restart after only the
    delete was acknowledged delivers the create, and nothing else of the change. A restart
    whose first change is not that key change stops with
    `postgres.source.key_change_resume_mismatch`.
  - **What still stops the source.** `postgres.source.key_change_unsupported`: a
    `DEFERRABLE` primary key, an unchanged TOASTed column the new row lacks
    ([#530](https://github.com/ConduitIO/conduit-connector-postgres/issues/530)), or a key
    type outside integer, `numeric`, text, `uuid`, `bool`, `bytea`, date, time, timestamp,
    `interval`, enum types and domains over them (a float or array key). See "Update That
    Changes a Primary Key".
  - **Records from v0.27.0 to v0.28.3** are one `update` with the old key in the metadata
    fields `postgres.key.old` and `postgres.key.check`. The Postgres destination still
    applies them as before: it checks that the record's Key is the key the check was made
    for (`postgres.destination.old_key_mismatch`) and that the key column types match
    (`postgres.destination.old_key_type_mismatch`), then deletes the row under the old key
    and upserts the new one in one transaction. Other destinations keep the old row for those
    records.
  - **Transactions at the destination.** The Postgres destination writes the delete and the
    create in one transaction when they are in one batch, which is the usual case. When a
    batch ends between them, the row is absent until the next batch commits.
  - **Rollback** to v0.28.2 or v0.28.3 from a position at such a delete delivers that key change again
    as one update: a duplicate, never a gap. Key changes after it are emitted the old way.
- **Partitioned tables.** A leaf partition's rows arrive under the leaf's own name and
  carry an empty key; see Limitations.

### Before Image of Updates and Deletes

`Payload.Before` is set only when Postgres sends the whole old row, which it does
under `REPLICA IDENTITY FULL`. Under `DEFAULT` and `USING INDEX`, Postgres sends only
the identity columns of the old row, so deletes and key-changing updates carry no
`Before`. The deleted row's key is in the record `Key`. A key-changing update is a
`delete` of the old key and a `create` of the new key; the delete carries the old row as
`Before` only under `REPLICA IDENTITY FULL`. If you need the old row, set
`REPLICA IDENTITY FULL` on the table.

A primary-key-changing `UPDATE` is delivered as a delete of the old key and a create of the
new key, so every destination that applies records by key removes the old row (v0.27.0 to
v0.28.3 sent one update with the old key in `postgres.key.old`, which only the Postgres
destination read, [#553](https://github.com/ConduitIO/conduit-connector-postgres/issues/553);
before v0.27.0 even the Postgres destination kept the old row,
[#386](https://github.com/ConduitIO/conduit-connector-postgres/issues/386)).

### Delete With a Missing Key

**Symptom.** The pipeline fails and keeps failing after restarts with
`postgres.replica_identity.excludes_key: delete on table "<table>" (WAL LSN <a>, in the
transaction that commits at LSN <b>) arrived without a value for key column ...`.
The replication slot retains WAL while it is stuck.

**Diagnosis.** The table's `REPLICA IDENTITY` was changed while the pipeline was
running, to `USING INDEX` on an index whose key columns do not include the primary key
(columns in `INCLUDE` do not count), or the identity index was dropped. Postgres then
sends the delete without the key. Check with
`SELECT relreplident FROM pg_class WHERE oid = '<table>'::regclass` (`i` is
`USING INDEX`).

**Remediation.**

1. Fix the identity so that new deletes carry the key:
   `ALTER TABLE <table> REPLICA IDENTITY FULL`, or `REPLICA IDENTITY DEFAULT`, or
   `REPLICA IDENTITY USING INDEX <index>` on a unique index that has the primary key
   among its key columns. This does not repair the change already in the WAL. A restart
   alone fails on it again.
2. Stop the pipeline. Postgres refuses to read or advance a slot while a connection
   uses it.
3. Find the row. The error carries no row values, because they would end up in logs.
   Read the stuck transaction from the slot instead, as a superuser or a role with
   `REPLICATION`. Peeking does not consume anything. `<c>` is the commit LSN `<b>`
   from the error with its low hex part incremented by one (`0/40C5318` becomes
   `0/40C5319`); the error prints it:

   ```sql
   SELECT xid, lsn, encode(data, 'escape') AS message
   FROM pg_logical_slot_peek_binary_changes(
          '<slot name>', '<c>', NULL,
          'proto_version', '1', 'publication_names', '<publication name>');
   ```

   Use the values of `logrepl.slotName` and `logrepl.publicationName` (defaults
   `conduitslot` and `conduitpub`).
   The output can start with earlier transactions that the pipeline already delivered
   but Postgres has not yet been told about (the connector reports its position
   periodically). They can contain the same value as the stuck delete, so do not read
   them. Read only the transaction (`xid`) that contains the `D` row whose `lsn` is the
   WAL LSN `<a>` in the error.
   Each row is one pgoutput message. `B` and `C` begin and commit the transaction. `R`
   names a table and its columns. `I`, `U` and `D` are the changes. A `K` tuple follows
   the table's object id: a 2-byte column count, then one entry per column, `n` for NULL
   or `t`, a 4-byte length and the text value. For this error the only non-null columns
   are those of the identity index, so the readable text is the value to look for, for
   example `222` in a `D` row that shows `K ... n t ... 222 n`. Postgres only accepts a
   unique index as a replica identity, so that value identifies the row in the
   destination. Only tables in the publication appear, which are the tables the pipeline
   captures.
4. Delete that row from the destination yourself. The change has no key, so the pipeline
   cannot do it. Then work out what else step 5 would skip. It skips every change the
   peek lists before the stuck one, and the other changes of the stuck transaction.
   Postgres has not been told they are done, and the pipeline may have read them
   without the destination writing them before it stopped. Get the source connector's
   last acknowledged position from Conduit:
   `GET /v1/connectors/<source connector id>`, field `sourceState.position`. It is
   base64 of JSON, for example
   `{"version":2,"type":2,"last_lsn":"0/40845E8","tx_commit_lsn":"0/40846E8","tx_seq":1}`
   (decode it with `base64 -d`). Conduit sets it only when the destination acknowledges a
   record, never when the source reads one, so `last_lsn` is the WAL LSN of the last
   change the destination has confirmed. If Conduit was restarted since the pipeline
   stopped, it reports the last position it saved, which can be slightly older; that errs
   on the safe side. Find the peek row of kind `I`, `U` or `D` whose `lsn` equals
   `last_lsn`. Ignore `B` and `C` rows: a `C` row can show the same number as the first
   change after it. If several rows share that `lsn` (a `COPY` or another statement
   that changes many rows can do that), use `tx_seq`. It numbers the transaction's
   `I`, `U`, `D` and `T` (truncate) rows in the order listed, starting at 1 after its
   `B` row. `R` (relation), `Y` (type) and `O` (origin) rows are not counted. The row
   with that number is the one to match, and it is an `I`, `U` or `D` row. The matched row
   itself and everything listed before it are in the destination. For each change
   listed after it, up to the stuck one and including the rest of the stuck transaction,
   check the destination for its rows and apply any that are missing by hand (`I` and
   `U` carry the full new row; `D` carries the identity columns). If no row matches,
   treat every listed change as unconfirmed. A position without `last_lsn` (a pipeline
   still in its snapshot) matches nothing.
5. Skip the transaction. Use the same `<c>` as in step 3. Writing it as a literal is
   deliberate: `'<b>'::pg_lsn + 1` only works from Postgres 14.
   - Postgres 11 or later:
     `SELECT pg_replication_slot_advance('<slot name>', '<c>');`
   - Postgres 10 has no such function. Consume the changes up to `<c>` instead. This
     skips exactly the same changes and needs no new snapshot:
     `SELECT count(*) FROM pg_logical_slot_get_binary_changes('<slot name>', '<c>', NULL, 'proto_version', '1', 'publication_names', '<publication name>');`

   Advancing to `<c>` is what skips the transaction. Advancing to the change LSN
   (`<a>`) or to the commit LSN `<b>` itself does not: Postgres replays the transaction
   and the pipeline fails on the same delete.
6. Start the pipeline. The advance moved the slot past the pipeline's saved position, so the
   connector refuses it once with `postgres.source.slot_replaced` (see "Resuming on a
   replication slot that was replaced"): a slot past the position with nothing to prove the
   skipped changes were delivered is what that guard exists to stop, and an advance is exactly
   that. The way past it is one start under `logrepl.allowWALGap: true`, which accepts more than
   the skip you mean. For the whole start it also accepts a **missing slot** (created at the
   current WAL, so everything since is skipped), a **replaced or unprovable slot**, a **slot
   moved between the identity check and the start of the stream**, and a **changed WAL
   history** (a server restored from a backup). Each is a gap accepted with only a warning. So:
   - **Before the start**, check that the slot is exactly where you put it. `ok` must be `t`
     (`<c>` is the same literal as in step 5); if it is not, do not start:

     ```sql
     SELECT confirmed_flush_lsn = '<c>'::pg_lsn AS ok, confirmed_flush_lsn
     FROM pg_replication_slots WHERE slot_name = '<slot name>';
     ```

   - Start the pipeline with `logrepl.allowWALGap: true`.
   - **Remove the setting as soon as the first record is acked.** Do not leave it on.

   Skipping the transaction is your decision, taken in step 4. A narrower opt-in, which would
   accept a slot advanced to exactly one LSN you type and keep every other guard, is tracked in
   [#531](https://github.com/ConduitIO/conduit-connector-postgres/issues/531).

**Skipping the transaction skips that change, and it skips the whole transaction,
including its other changes to captured tables.** Skipping data is your decision and the
connector cannot check it for you.

### Primary Key Changed

**Symptom.** The pipeline stops, at start or while running, with
`postgres.source.primary_key_changed`, and keeps stopping after restarts. The message
names the table and the key it expects.

**Diagnosis.** The primary key of a captured table is not the one the pipeline's saved
position (or the running pipeline) was started with: a column was added, dropped or
reordered, a single-column key became composite or the other way round, or the primary
key was dropped and added again, which counts even with the same columns (and a change
that was reverted counts too). Check with
`SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid = '<table>'::regclass AND contype = 'p'`.
Records keyed by other columns cannot be applied downstream, and two rows can collide on
the old key (the destination merges them), so the connector does not continue.

**Remediation.** A primary key change always means a **re-snapshot** of the table: start
a new pipeline (a new position), or reset the position. A pipeline that lags can halt
before it has emitted the valid records ahead of the change, so there is no safe place in
the old position to resume from; the destination upserts, so re-delivery is idempotent.
Rebuild the destination table for the new key first when the key's shape changed.

One more case: a composite table on a position written before key columns were recorded
(by v0.26.0 or earlier, or by v0.26.0 after a rollback) is refused once, because the
position cannot say whether the table was single-column then. If the table is new to the
pipeline, or its destination was rebuilt for the composite key, remove it from `tables`
for one start and add it back. **That does not re-snapshot the table on a CDC position,
and its records change key shape from then on.** If it was single-column, re-snapshot as
above.

### Update That Changes a Primary Key

**Symptom.** The pipeline stops, and keeps stopping after restarts, with
`postgres.source.key_change_unsupported: an update on table "<table>" (WAL LSN <a>, in the
transaction that commits at LSN <b>) changed a column of its primary key ..., and its old key
cannot be carried: <reason>`. The replication slot retains WAL while it is stuck.

**Diagnosis.** An `UPDATE` changed a primary-key column. Normally that is delivered as a
delete of the old key and a create of the new one. The source stops
only where the old key cannot be carried, and the error says which: the primary key is
`DEFERRABLE` (its rows are only unique when the statement ends, so `UPDATE t SET id = id + 1`
passes through keys that are still taken and cannot be applied one record at a time), the key
column is a float or an array, or the new row lacks a value (an unchanged TOASTed column, which
only `REPLICA IDENTITY FULL` sends in full;
[#530](https://github.com/ConduitIO/conduit-connector-postgres/issues/530)). An update that
leaves the key alone never stops the source, whatever the replica identity sends.

**Remediation.** The change is in the WAL and replays on every restart, so it has to be
skipped, after its effect is applied by hand.

1. Stop the pipeline. Postgres refuses to read or advance a slot while a connection uses
   it.
2. Read the stuck transaction as in "Delete With a Missing Key", step 3 (`<c>` is the
   commit LSN `<b>` from the error plus one, which the error prints). The `U` row of the
   WAL LSN `<a>` carries the new row and, in a `K` or `O` tuple, the old key.
3. **In the destination, delete the row under the old key and upsert the row under the
   new key** (the old key is the key columns of the `K` or `O` tuple, the new row is the
   new tuple).
4. Reconcile the rest of the transaction and the changes before it that the destination
   may not have, exactly as in "Delete With a Missing Key", step 4: skipping the transaction
   skips all of it.
5. Skip the transaction with `SELECT pg_replication_slot_advance('<slot name>', '<c>');`
   (Postgres 11 or later; Postgres 10: see "Delete With a Missing Key", step 5). Advancing
   to `<a>` or `<b>` does not skip it.
6. Start the pipeline. The advance moved the slot past the pipeline's saved position, so the
   connector refuses it once with `postgres.source.slot_replaced` (see "Resuming on a
   replication slot that was replaced"): a slot past the position with nothing to prove the
   skipped changes were delivered is what that guard exists to stop, and an advance is exactly
   that. The way past it is one start under `logrepl.allowWALGap: true`, which accepts more than
   the skip you mean. For the whole start it also accepts a **missing slot** (created at the
   current WAL, so everything since is skipped), a **replaced or unprovable slot**, a **slot
   moved between the identity check and the start of the stream**, and a **changed WAL
   history** (a server restored from a backup). Each is a gap accepted with only a warning. So:
   - **Before the start**, check that the slot is exactly where you put it. `ok` must be `t`
     (`<c>` is the same literal as in step 5); if it is not, do not start:

     ```sql
     SELECT confirmed_flush_lsn = '<c>'::pg_lsn AS ok, confirmed_flush_lsn
     FROM pg_replication_slots WHERE slot_name = '<slot name>';
     ```

   - Start the pipeline with `logrepl.allowWALGap: true`.
   - **Remove the setting as soon as the first record is acked.** Do not leave it on.

   Skipping the transaction is your decision, taken in step 4. A narrower opt-in, which would
   accept a slot advanced to exactly one LSN you type and keep every other guard, is tracked in
   [#531](https://github.com/ConduitIO/conduit-connector-postgres/issues/531).

### Unchanged TOASTed Columns

Postgres stores large field values (`text`, `bytea`, `jsonb`, and other
variable-length types past a size threshold) out-of-line using
[TOAST](https://www.postgresql.org/docs/current/storage-toast.html). When a row is
updated but a TOASTed column is **not** changed, Postgres omits that column's value
from the logical-replication message to avoid re-transmitting large unchanged data.

For such columns, this connector **omits the field from the record payload** rather
than emitting it as `NULL`. Emitting `NULL` would be silent data corruption — a
downstream sink cannot distinguish "the value was set to NULL" from "the value did
not change". Omission preserves that distinction: absence means "unchanged".

What this means for your destination:

- **Partial-update / upsert sinks** (including this connector's own Postgres
  destination, which builds its `ON CONFLICT DO UPDATE SET` clause only from the
  fields present in the payload) handle omission correctly — an absent field is left
  untouched in the target row.
- **Full-row / full-document replace sinks** must treat an absent field as
  "unchanged" and preserve the existing target value. If a sink cannot do this, set
  `REPLICA IDENTITY FULL` on the source table. Under `REPLICA IDENTITY FULL` the old
  row image carries every column, and this connector backfills unchanged TOASTed
  values from it so the payload is always complete.

With `logrepl.withAvroSchema: true` (the default) and the default `REPLICA IDENTITY`,
such an update stops the source with the error code `postgres.avro.unchanged_toast`,
which names the table, the columns and the LSN. The Avro payload schema gives a
nullable column a default of `null`, so encoding the record without the column would
deliver `NULL` in its place. Before v0.21.0 the same update stopped the source with
`avro: missing required field`. To continue, restart with
`logrepl.withAvroSchema: false`, which delivers the update without the unchanged
columns, and set `REPLICA IDENTITY FULL` on the table if you want to keep Avro
schemas. A per-record schema without the unchanged columns is proposed in
[#388](https://github.com/ConduitIO/conduit-connector-postgres/issues/388).

So that this does not come as a surprise, `Open` logs a warning with the code
`postgres.avro.toast_identity`, once per captured table, for every table that has a
column that can be TOASTed and a replica identity other than `FULL`, when
`logrepl.withAvroSchema` is on. Such a column is only at risk once a value is stored
out of line, which Postgres does only for rows above about 2 kB: a table whose rows
stay smaller never stops this way. The warning names the table, its replica identity
and the columns, and gives the `ALTER TABLE ... REPLICA IDENTITY FULL` statement. It
never stops `Open`.

### Avro Schema

With `logrepl.withAvroSchema: true` (the default) the source registers an Avro schema
for each table's payload and key and attaches it to every record. The nullability of
each field comes from the catalog (`pg_attribute.attnotnull`; from Postgres 18 a
`NOT NULL NOT VALID` constraint does not count, because existing rows may still be
`NULL`):

- A column declared `NOT NULL`, including every primary-key column, is a plain field
  of its type, for example `{"name":"id","type":"long"}`.
- Any other column is a union with `null` first and a default of `null`, the shape
  Debezium's Avro converter uses for an optional column:
  `{"name":"price","type":["null",{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}],"default":null}`.
  A `NULL` value is delivered as `null` for every type, logical types included.

Change data capture reads the nullability when Postgres sends a table's
relation message: at the start of streaming and after every `ALTER TABLE`, including
`SET NOT NULL` and `DROP NOT NULL`. It reads the catalog as it is at that moment. If
the connector is behind and a column was made `NOT NULL` after a change that stored
`NULL` in it, the source makes that column's field `["null", T]` again, registers the
new payload schema version, delivers the `NULL` as `null` and logs a warning with the
code `postgres.avro.null_in_not_null_column`, the table and the column. The field
stays nullable until the connector restarts. If the schema registry rejects the new
version (a subject with `FORWARD` or `FULL` compatibility), the source stops with the
same code; allow `BACKWARD` on the subject, or restart with
`logrepl.withAvroSchema: false`. A `SET NOT NULL` that commits while a snapshot
runs does not affect the snapshot: it reads the catalog in its `REPEATABLE READ`
transaction, as of the same point in time as its rows, so the two agree. A column
that is no longer in the catalog (dropped
or renamed since the change was written) is nullable.

**Upgrading from v0.20.x or earlier.** Earlier versions registered every column as a
plain field, so any `NULL` in a nullable column stopped the source
([#326](https://github.com/ConduitIO/conduit-connector-postgres/issues/326)). After the
upgrade, the first record of each table that has a nullable column registers a new
schema version for its payload subject (`<table>_payload`). Tables whose columns are
all `NOT NULL`, and every key subject keyed on a primary key, register the same schema
text as before, so no new version. Changing a field from `T` to `["null", T]` is
`BACKWARD` compatible (a consumer on the new schema reads records written with the
old one) and not `FORWARD` compatible (a consumer still on the old schema cannot read
a `null`). If you copy these schemas to a registry that enforces `FORWARD` or `FULL`
compatibility on these subjects, the new version is rejected: relax the subject's
compatibility for the upgrade or upgrade the consumers first. Consumers that read the
field as `T` must now handle `null`. Rolling back to an earlier version registers the
old shape again, and that version stops on the first `NULL` it reads, as before.

A `NULL` in a `uuid` column used to be delivered by the snapshot as an empty string
(change data capture delivered `null`). It is now `null` in both, with or without an
Avro schema.

### Value Representation

Values do not depend on the time zone of the machine running the connector or on the
version of the Postgres driver. The same row gives the same record everywhere, for
snapshot and CDC.

| Postgres type | Without an Avro schema | With an Avro schema (`logrepl.withAvroSchema`, the default) |
| --- | --- | --- |
| `timestamp` | The wall clock stored in Postgres, as a time with no offset information (`2024-01-02T03:04:05Z` for `2024-01-02 03:04:05`). | `local-timestamp-micros` of the same wall clock. |
| `timestamptz` | The instant, in UTC (`Z`). | `timestamp-micros`. |
| `date` | Midnight UTC of the date. | `date`. |
| `tsvector` | Postgres text form, `'a':1 'cat':3A,4B`. | `string`, same text. |
| `json`, `jsonb` | A string holding the text Postgres prints for the value (`json` as written, `jsonb` in its canonical form). | `string` named `io.debezium.data.Json`, same text (since v0.21.0, `bytes` before). |
| `infinity`, `-infinity` | The strings `infinity` and `-infinity`. | The source halts with error code `postgres.source.temporal_not_representable`. |
| Years before 1 BC or after 9999 AD | Postgres text, for example `0044-03-15 12:00:00 BC`. | As above, up to what 64-bit microseconds hold; beyond that the same error. |
| Arrays, ranges, multiranges of these | Element and bound values as above. | Not supported by the Avro schema. |

A range or multirange is a JSON object `{"Lower":...,"Upper":...,"LowerType":105,
"UpperType":101,"Valid":true}`, and a multirange is an array of them. `LowerType` and
`UpperType` are the ASCII codes of the bound kind: `105` (`i`) inclusive, `101` (`e`)
exclusive, `85` (`U`) unbounded (the bound is `null`), `69` (`E`) empty range. Bounds
follow the rules above. Arrays of `tsmultirange`, `tstzmultirange` and `datemultirange`
are emitted as the Postgres text of the array.

If the source halts with `postgres.source.temporal_not_representable`, set
`logrepl.withAvroSchema` to `false`. Removing the row does not help a change that is
already in the WAL, because it is read again after every restart.

### Float Columns and `extra_float_digits`

`real` (`float4`) and `double precision` (`float8`) values are exact in every record. Postgres
writes a float as text with 6 (`float4`) or 15 (`float8`) digits when `extra_float_digits` is 0,
which Supabase's image and some roles, databases and poolers set, and that text is not the stored
value (`3.4028235e+38` becomes `3.40282e+38`). Change data capture always reads that text, and the
snapshot does when the URL sets `default_query_exec_mode=simple_protocol`. So the connector starts
every connection with `extra_float_digits=3`, overriding the server, database, role and a value in
the URL, and reads the setting back. If the session still reports another value (a pooler that
drops the startup parameter and swallows `SET`), the connection is refused with
`postgres.source.float_digits_unpinned` instead of delivering rounded values, and a snapshot with
text results checks the setting again inside its transaction. Connect to Postgres directly, or
through a session-mode pooler, or run `ALTER ROLE <role> SET extra_float_digits = 3`.

### json and jsonb Columns

> **Upgrade note: check consumers on a database that is not UTF8.** If the source
> database's `server_encoding` is not `UTF8` (in practice `SQL_ASCII`), a `json` or
> `jsonb` value whose text is not valid UTF-8 is delivered by default as the base64 of
> its bytes, with the column named in the record metadata `postgres.json.raw_bytes`.
> A consumer that does not check `postgres.json.raw_bytes` reads that base64 text as if
> it were the JSON value. For pipelines whose consumers cannot be updated, set
> `json.invalidUTF8: halt`: the source then stops on such a value (fail closed)
> instead of delivering it. The startup warning `postgres.source.json_server_encoding`
> tells you whether your database can hold such values. Details below.

A `json` or `jsonb` value is a string holding exactly the text Postgres prints for it:
nothing is parsed, reformatted or rounded, so object keys keep their order,
`12345678901234567890` keeps every digit and `1.50` keeps its zero. `jsonb` text is
the canonical form Postgres stores (keys in jsonb's storage order, duplicate keys
removed, whitespace normalized), `json` text is the document as it was written. The JSON literal `null` is the string `"null"`; a SQL
`NULL` is `NULL`. Elements of `json[]` and `jsonb[]` are strings too. This is what
Debezium emits.

In the Avro schema a `json` or `jsonb` field has the type
`{"type":"string","connect.name":"io.debezium.data.Json","connect.version":1}`: a
plain Avro string with the Kafka Connect name Debezium gives these columns, written
the way Confluent's Avro converter writes it for Debezium. Consumers and sinks that
look for `io.debezium.data.Json` see a json column. The `connect.*` properties are not
part of the Avro type: readers, schema resolution and compatibility checks ignore
them. A nullable `json` or `jsonb` column is `["null", <that type>]` with a default of
`null`, the optional field Debezium emits; a `NOT NULL` one is the plain type (see Avro
Schema). One difference from Debezium remains: `json[]` and `jsonb[]` have no Avro
schema here, like every array type, so they need `logrepl.withAvroSchema: false`;
Debezium emits them as an Avro array of optional `io.debezium.data.Json` strings.

A value whose text is not valid UTF-8 is delivered, never replaced, dropped or
skipped. This can only happen when the database's `server_encoding` is `SQL_ASCII`,
which stores bytes unchecked: every other server encoding checks json text on input.
`json.invalidUTF8` decides how it is delivered:

- `base64` (the default): the field holds the standard base64 (RFC 4648, with padding)
  of the value's exact bytes, and the record's metadata `postgres.json.raw_bytes` names
  the column. For a `json[]` or `jsonb[]` column with one such element, every non-`NULL`
  element of that value is base64 (`NULL` elements stay `NULL`), so a listed array
  column is decoded element by element. Valid values, in the same record or another, are
  the exact text as above, and a record with none has no `postgres.json.raw_bytes`.
- `halt`: the source stops with the error `postgres.source.json_not_utf8`, and stops
  again on the same row after every restart.

`postgres.json.raw_bytes` is a JSON array of column names, sorted, each once, for
example `["doc","tags"]` (a JSON array, because a column name can contain a comma). It
covers the record's key and `payload.after`; `postgres.json.raw_bytes.before` covers
`payload.before` (an `UPDATE` or `DELETE` under `REPLICA IDENTITY FULL`). A field
named in one is base64 only in the part of the record that key covers: an `UPDATE` that
corrects the value lists the column in `postgres.json.raw_bytes.before` and not in
`postgres.json.raw_bytes`. The field stays an Avro string, so the schema does not
change.

Debezium handles such text differently: it decodes it with replacement, so each invalid
byte becomes U+FFFD (`�`) and the original bytes are lost. This connector keeps them, in
the OpenCDC format and in the Debezium record format (`sdk.record.format: debezium/json`
on a destination), where the metadata is in the envelope's `payload.source` object.
A consumer written for Debezium that ignores `postgres.json.raw_bytes` sees a base64
string where Debezium would have sent text with `�` in it.

At startup the source logs a warning (`code` `postgres.source.json_server_encoding`)
when `server_encoding` is not `UTF8` and a captured table has a `json`, `jsonb`,
`json[]` or `jsonb[]` column, naming the columns and what `json.invalidUTF8` will do.
The first value of each table and column that is encoded as base64 logs one more
warning (`code` `postgres.source.json_not_utf8`); later values of that column are
encoded without one. The connector exposes no metrics, so these warnings and the
metadata are the signals. See the runbook below.

#### Runbook: postgres.source.json_not_utf8

**Symptom.** With `json.invalidUTF8: base64` (the default), a warning like

```
{"level":"warn","code":"postgres.source.json_not_utf8","table":"orders","column":"doc",
"row":"columns id, key hash 3f2a...","path":"cdc","metadata":"postgres.json.raw_bytes",...}
```

and records whose metadata has `postgres.json.raw_bytes` (or
`postgres.json.raw_bytes.before`). The pipeline keeps running. Consumers that do not
read the metadata see base64 where they expect JSON, and may fail to parse it.

With `json.invalidUTF8: halt`, the pipeline stops with an error like

```
postgres.source.json_not_utf8: json value in column "doc" of table "orders"
(row columns id, key hash 3f2a...) is not valid UTF-8 (first invalid byte at offset 16),
and json.invalidUTF8 is halt, ...
```

and stops again with the same error after every restart. The source resumes at the
position of the last record it delivered, so it reads the same row again. Nothing after
that row is delivered, and nothing is lost: the row was never acknowledged.

The warning and the error name the table, the column and the key columns, never a
value. The key hash correlates log lines of one process; it differs after a restart and
cannot be used to look the row up.

**Diagnosis.**

1. Check the encoding: `SHOW server_encoding;` in the source database. It is
   `SQL_ASCII` (or the startup warning named it).
2. Find the rows whose text is not valid UTF-8, by table and column from the warning
   or the error:

   ```sql
   CREATE FUNCTION pg_temp.is_utf8(b bytea) RETURNS boolean LANGUAGE plpgsql AS $$
   BEGIN
     PERFORM convert_from(b, 'UTF8');
     RETURN true;
   EXCEPTION WHEN character_not_in_repertoire OR untranslatable_character THEN
     RETURN false;
   END $$;

   SELECT id FROM orders WHERE NOT pg_temp.is_utf8(convert_to(doc::text, 'SQL_ASCII'));
   ```

   Replace `orders`, `doc` and `id` with the table, the column and the key columns.
   For a `json[]` or `jsonb[]` column the same query finds the rows.
3. With `halt`, find out whether the source stopped in the snapshot or in CDC: a
   snapshot error contains `fetcher for table`, a CDC error contains
   `logical replication error`.

**Remediation.**

- **Consumers (base64).** Decode the fields `postgres.json.raw_bytes` names from base64
  to get the exact bytes Postgres stored, then decode them with the encoding the writer
  used, or keep them as bytes. Decode nothing else: an unlisted field is JSON text,
  even when it happens to look like base64. For example, in Python:

  ```python
  import base64, json

  def json_columns(record):
      after = record["payload"]["after"]
      raw = set(json.loads(record["metadata"].get("postgres.json.raw_bytes", "[]")))
      for col in raw:
          v = after[col]
          if isinstance(v, list):  # json[] / jsonb[]: every non-NULL element
              after[col] = [None if e is None else base64.b64decode(e) for e in v]
          elif v is not None:
              after[col] = base64.b64decode(v)  # bytes; e.g. .decode("latin-1")
      return after
  ```

  Use `postgres.json.raw_bytes.before` the same way for `payload.before`, and
  `postgres.json.raw_bytes` for the key. This connector's destination does this
  itself: it writes the bytes of every listed column, which a `SQL_ASCII` target
  stores exactly and a `UTF8` target rejects with SQLSTATE 22021 (see "json text that
  is not valid UTF-8" under Destination).
- **Halted pipeline.** Set `json.invalidUTF8: base64` and restart: the row is delivered
  as base64 with the metadata, and the pipeline goes on. A snapshot row can instead be
  corrected and the source restarted; a change already in the WAL is read again with
  the bytes it was written with however the row is corrected afterwards, so for CDC
  base64 is the way past it. Do not drop or advance the replication slot to get past
  it: that skips every change before the new position, for every table of the slot.
- **Correct the data.** If you know the encoding the writer used, convert the value,
  for example from LATIN1:

  ```sql
  UPDATE orders
  SET doc = convert_from(convert(convert_to(doc::text, 'SQL_ASCII'), 'LATIN1', 'UTF8'), 'SQL_ASCII')::json
  WHERE id = ...;
  ```

  The update is delivered as valid text (under `REPLICA IDENTITY FULL` its Before is
  still base64 and listed in `postgres.json.raw_bytes.before`).
- **Prevent it.** Move the database to `UTF8` (dump it and restore it into a database
  created with `ENCODING 'UTF8'`, converting the data from the encoding the writers
  used), then start a new pipeline with a snapshot. Until then, make sure every writer
  stores valid UTF-8 in `json` and `jsonb` columns.

#### Upgrading to v0.21.0: json and jsonb change from bytes to string

v0.20.0 and earlier emitted `json` and `jsonb` as Avro `bytes` and as Go `[]byte`
values. v0.21.0 emits Avro `string` and Go `string`. Positions and the data are not
affected; the type of the field is.

- **Schema registry.** The first record of each table after the upgrade registers a
  new schema version for its subjects (payload, and key if the key is a `jsonb`
  column) with the field typed `string` and named `io.debezium.data.Json`. The Avro
  specification allows promoting `bytes` to `string` and `string` to `bytes` in schema
  resolution, and the `connect.*` properties are ignored by it, so for a `NOT NULL`
  column the new version is `BACKWARD`, `FORWARD` and `FULL` compatible with the old
  one; the Avro library this connector uses agrees
  (`source/schema/avro_json_compat_test.go`). A nullable column also becomes
  `["null", string]` in this release (see "Upgrading from v0.20.x or earlier" under
  Avro Schema), and that version is only `BACKWARD` compatible with the old `bytes`
  one: a registry that enforces `FORWARD` or `FULL` on the subject rejects it, so
  relax the subject's compatibility for the upgrade or upgrade the consumers first.
  Conduit sets compatibility `NONE` on subjects it creates and its built-in registry
  does not check compatibility, so nothing is rejected there either way.
- **Consumers.** A consumer that resolves records against its own reader schema keeps
  working: with the old schema it still reads `bytes`, with the new one a `string`, from
  records written before or after the upgrade (the wire encoding is identical: a length
  followed by the UTF-8 text). A consumer that decodes with the writer's schema and
  expects bytes (for example code that casts the field to `ByteBuffer` or `[]byte`)
  must accept a string. Without an Avro schema, JSON serializers used to print the
  `[]byte` as base64; they now print the document as a JSON string.
- **Processors** in built-in pipelines that type-assert the field to `[]byte` must
  accept `string`.
- **json text that is not valid UTF-8** (possible only in a `SQL_ASCII` database) was
  emitted as the raw bytes. It is now the base64 of those bytes with the column named
  in `postgres.json.raw_bytes` (see above), or a halt with `json.invalidUTF8: halt`.
- **`json[]` and `jsonb[]`** elements were parsed into Go maps and numbers, which
  reordered keys, rounded large numbers and stopped the source on numbers beyond the
  range of a float64. They are now the exact text of each element.
- **Schema drift.** With the `evolve` policy, a column type change between `bytea` and
  `json`/`jsonb` is no longer admitted automatically (the value changes from bytes to a
  string), and a change between `json`/`jsonb` and any other type still halts.
  `json` to `jsonb` and back is admitted.
- **Destination.** This connector's destination writes a `json` or `jsonb` column from
  a string or from bytes, so records produced before and after the upgrade both land as
  the same document. A column listed in `postgres.json.raw_bytes` is base64-decoded and
  written as its bytes (see "json text that is not valid UTF-8" under Destination).
  Upgrade the destination with the source, or before it: an older destination writes
  the base64 text of such a column.
- **Rolling back** to v0.20.0 registers the `bytes` version again on the next record.
  For a `NOT NULL` column that is compatible in every mode. For a nullable column,
  `bytes` after `["null", string]` is not `BACKWARD` compatible, so a registry that
  enforces `BACKWARD` or `FULL` on the subject rejects it. v0.20.0 emits json text that
  is not valid UTF-8 as raw bytes again, without `postgres.json.raw_bytes`. Positions
  and state are unchanged, so the rollback is otherwise safe.

### Numeric Columns

A `numeric` column with a precision and scale, `numeric(p,s)`, is an Avro
`decimal(p,s)` and its values are `big.Rat`.

A `numeric` column **without** a precision and scale can hold any value Postgres
can store, which no Avro `decimal` can. With `logrepl.withAvroSchema: true` (the
default) it is an Avro `string` holding the exact text of the value, with its
scale (`1.50` stays `1.50`), and `NaN`, `Infinity` and
`-Infinity` as those three words: **a consumer of such a column must handle
them**, a plain decimal parser will reject them. Earlier versions used `decimal(65535, 65531)`, which could not encode a
value of 10000 or more and stopped the pipeline. The first record after an
upgrade registers a new schema version for the table; consumers must read the
field as a string. This connector's destination writes the string to a `numeric`
column exactly.

**Known issue:** a zero with a display scale reads as `0` in the snapshot and as
`0.000` (its stored text) in change data capture. The values are numerically
equal; only the text differs. Tracked in
[#391](https://github.com/ConduitIO/conduit-connector-postgres/issues/391).

So the Go type of an unconstrained `numeric` depends on the setting: a `string`
with `logrepl.withAvroSchema: true`, a `big.Rat` with `false`. Changing a column
between `text`/`varchar` and an unconstrained numeric is accepted by the
`evolve` schema-drift policy only when `withAvroSchema` is `true` (the Avro
shape does not change); with `false` the value's type changes, so it halts.

Without an Avro schema, a `numeric` is a `big.Rat`; `NaN`, `Infinity` and
`-Infinity` are the strings `"NaN"`, `"Infinity"` and `"-Infinity"`, and the same
applies to the elements of `numeric[]` (finite elements are unchanged). A `NULL`
stays `NULL`.

`NaN` in a `numeric(p,s)` column (the infinities cannot be stored there) cannot
be an Avro decimal, and the connector never replaces it with `NULL` or a number:
the source stops with the error code `postgres.source.numeric_not_representable`,
which names the table, the column, the value and the row's key. To continue:

- **Change data capture:** restart once with `logrepl.withAvroSchema: false`
  from the same position. The value is delivered as a string. **Then set it
  back to `true` as soon as that record has been delivered.** Without an Avro
  schema a finite `numeric` is a `big.Rat`, which a standalone connector
  cannot send to Conduit (#378): the next finite numeric would stop the
  pipeline. Built-in pipelines are not affected.
  On a standalone connector the SDK also fails the whole read batch on the
  first record it cannot send, so if the NaN/Infinity record or its batch
  contains any finite numeric, it is never delivered with Avro off and this
  workaround does not help (#378 is the fix). While Avro is off,
  JSON-serializing destinations receive a finite numeric as the string `"3/2"`.
- **Snapshot:** `UPDATE` the row to a finite value (or `NULL`) and restart.
- Removing the row, or adding a `CHECK` constraint, does not help for a change
  that is already in the WAL: it is read again after every restart. Do not drop
  the replication slot to get past it, that loses the position. A constraint
  only keeps new bad values out.

### Debezium-compatible output (preview)

With `debezium.enabled: true` the source emits records for Conduit's
`debezium.encode` processor, which writes the bytes a Debezium Postgres
connector writes for the same changes (design:
ConduitIO/conduit `docs/design-documents/20261012-debezium-compatible-output.md`).
The records themselves are not Debezium messages: they carry Debezium-typed
values (every column, `null` for SQL NULL) and `debezium.*` metadata
(`debezium.topic`, `debezium.op`, `debezium.descriptor`, `debezium.old_key`,
`debezium.source.*`, `debezium.tx.*`). `opencdc.collection` is
`<schema>.<table>` in this mode.

What this version does:

- **Built-in connector only.** A standalone build refuses the mode with
  `debezium.config_invalid`: records crossing the plugin boundary turn int64
  into float64 and bytes into base64.
- **Change data capture only.** Set `snapshotMode: never`, or resume from a
  Debezium offset with `logrepl.import.debeziumOffset`. The snapshot (`op: r`)
  comes in a later version. Truncate events are not emitted
  (`skipped.operations=t`), so a `TRUNCATE` stops the source unless
  `logrepl.allowTruncateSkip` is set, which gives Debezium's default behaviour of
  skipping it (see Limitations).
- **Logical decoding messages stop the pipeline.** Debezium writes every
  `pg_logical_emit_message` message to `<prefix>.message`; this version cannot
  yet (planned for a later release). When the database emits one, the source
  stops with `debezium.logical_message_unsupported`, which names the message
  prefix and its LSN. The message is already in the WAL, so a restart reads it
  again and fails the same way, and stopping new messages does not clear it. To
  continue, set `debezium.skipLogicalMessages: true` on the source and restart:
  the message is skipped and lost. The opt-in loses them: each skipped message is logged at warn
  level with its prefix and LSN and counted (`skipped_total` in the log line),
  and nothing is delivered. Before Postgres 14 pgoutput sends no messages, so
  nothing is refused there. The slot identity beacons the connector writes
  itself are never refused.
- **Debezium's default handling modes only** (`decimal.handling.mode=precise`,
  `time.precision.mode=adaptive`, `binary.handling.mode=bytes`,
  `interval.handling.mode=numeric`, `hstore.handling.mode=json`). Any other
  value fails validation with `debezium.config_invalid`. A type the mode does
  not map stops the pipeline with `debezium.unsupported_type`; a value the
  Debezium type cannot hold (`NaN` or infinity in a numeric, an array with
  more than one dimension) stops it with `debezium.value_out_of_range` or
  `debezium.unsupported_type`. Nothing is rounded or replaced. Infinite
  dates and timestamps are written as Debezium writes them: `infinity` and
  `-infinity` for `timestamptz`, and Debezium's sentinel numbers for `date`
  and `timestamp`, which differ between `debezium.compat` 2.6 and 3.5.
- **Keys.** The record key is the primary key's columns in key order;
  tables without one have a null key. Composite keys work. A primary-key
  change is one record (`debezium.op=u` with the old key in
  `debezium.old_key`), which the processor writes as delete, tombstone and
  create, as Debezium does.
- **Before images follow Debezium.** Under `REPLICA IDENTITY FULL` updates
  and deletes carry the old row. Under `DEFAULT` updates carry none, and
  deletes and primary-key changes carry the key with every other `NOT NULL`
  column set to its literal default or its type's zero, as Debezium writes
  them. Unchanged TOAST values hold `debezium.unavailable.value.placeholder`.
  A table whose `REPLICA IDENTITY USING INDEX` does not contain the primary
  key is refused at start and while streaming with
  `debezium.replica_identity_index_not_key`.
- **Positions are the default mode's.** The mode changes what a record holds,
  not where it is in the WAL: acks, restarts and the exact mid-transaction
  resume work as in the default mode, and the transaction orders continue
  across a restart.
- **Schema drift.** `debezium.schema.drift` replaces
  `logrepl.schemaDrift.policy` in this mode; only `evolve` is accepted for
  now. A narrowing change still halts with a drift marker. The marker
  carries no `debezium.*` metadata, and the `debezium.encode` processor does
  not pass markers through yet, so such a halt stops at the processor and a
  restart cannot approve it. `halt` is refused until that is fixed.
- **Catalog skew (`debezium.catalog_skew`).** Symptom: the pipeline stops
  with `debezium.catalog_skew` naming a table and column. Cause: the change
  being read was written before a DDL on that table (most often
  `ALTER COLUMN ... TYPE`, or a primary key change) that ran while the
  connector was stopped or behind; pgoutput describes the change with the
  old shape and the catalog has the new one. The connector reads the catalog
  three times, then stops rather than decode the old value as the new type.
  Every restart replays the same change, so it stops again. Remedy: run the
  table in the default mode until the slot is past the DDL, or recreate the
  pipeline (a new slot) after the DDL. A DDL that races the catalog read
  while streaming clears on the retry.
- **Tables are named relative to the `search_path`**, as in the default
  mode; tables outside it cannot be selected.
- `source.sequence` starts with `null` for the first transaction after each
  start, where Debezium restores the previous commit's LSN from its offset.

### Limitations

- **Partitioned tables: a leaf partition's rows carry an empty key.** pgoutput reports
  a row under the leaf partition's own name, which is not a configured table, so no key
  is resolved for it and `requireDeleteKey` does not apply to it. This is not changed by
  composite key support (the key and primary-key checks of the Relation message do not run
  for a relation the connector has no key for). Tracked in
  [#528](https://github.com/ConduitIO/conduit-connector-postgres/issues/528).
- **`TRUNCATE` stops the source.** OpenCDC has no truncate operation and the
  Debezium mode emits no truncate event, so a `TRUNCATE` cannot be delivered, and
  skipping it would leave the removed rows in the destination. Since v0.25.2 the
  source stops at the first `TRUNCATE` of a captured table with
  `postgres.source.truncate_refused` (it names the tables and the LSN), before
  acknowledging anything at or past it, so a restart stops there again. A
  publication that does not publish `truncate` (for example
  `publish = 'insert, update, delete'`) would make Postgres drop them unseen, so
  the start is refused with `postgres.source.publication_skips_truncate`; the one the
  connector creates publishes everything. **Fix:** repair the destination (truncate
  the same tables there, or re-snapshot), then start once with
  `logrepl.allowTruncateSkip: true` to skip it. While that setting is on, every
  `TRUNCATE` is skipped with a `WARN` ("TRUNCATE was NOT propagated") naming the
  table and the LSN, at most once a minute per table; the `suppressed` field counts
  the TRUNCATEs of that table the rate limit swallowed since the previous warning,
  and a count still pending when the process exits is lost. Inserts, updates and
  deletes around a skipped `TRUNCATE` are delivered as usual. Before v0.25.2 every
  `TRUNCATE` was skipped this way by default.

## Destination

The Postgres Destination takes a Conduit record and stores it using a SQL statement.
The Destination is designed to handle different payloads and keys. Because of this,
each record is individually parsed and upserted.

### Handling record operations

Based on the `Operation` field in the record, the destination will either insert,
update or delete the record in the target table. Snapshot records are always inserted.

If the target table already contains a record with the same key as a record being
inserted, the record will be updated (upserted). This can overwrite and thus potentially
lose data, so keys should be assigned correctly from the Source.

If the target table does not contain a record with the same key as a record being
deleted, the record will be ignored.

If there is no key, the record will be simply appended.

### Keys, columns and acknowledgements

- **Upsert key.** With a structured record key (or a raw key that is a JSON object),
  a create, update or snapshot record is `INSERT ... ON CONFLICT (<key columns>) DO
  UPDATE SET` every other field of the record. The key columns must carry a primary
  key or unique constraint, otherwise Postgres rejects the statement. When a record has
  no field besides its key columns (a table whose columns are all key columns), the
  statement is `ON CONFLICT DO NOTHING`, so a redelivery is a no-op.
- **Columns.** Each record is written with exactly its own fields. A field the table has
  no column for fails the write; the destination does not create or alter tables. A
  field the record lacks is not written: an insert gets the column default, an existing
  row keeps its value. A create, update or snapshot record without fields fails with
  `postgres.destination.payload_empty`.
- **Key values** must be one non-null scalar per key column, for upserts and deletes. A
  null value fails with `postgres.destination.key_column_missing` (a delete would match
  every row with a NULL there, an upsert would append a new row on every redelivery), and
  a list or object fails with `postgres.destination.key_value_not_scalar` (a delete would
  match several rows or none).
- **Deletes** need a key and delete the rows matching every key column.
- **Raw JSON** keys and payloads are decoded without going through `float64`: an integer
  literal is an `int64` (or `uint64`), and any other number keeps its literal, so
  `numeric`, `text` and `json`/`jsonb` columns store it exactly. Integer columns take a
  whole value in any form (`1e3`, `7.0`) and reject a fraction; `real` and `float8`
  columns store the nearest float. Structured data that arrives over the plugin protocol
  has already passed through a double (ConduitIO/conduit#3100), so integers above 2^53
  sent that way are rounded before the destination sees them.
- **Values are never changed on the way in.** A float (`float64` or `float32`) is written
  to a `smallint`, `integer` or `bigint` column, or as an element of an array of those,
  only when it is a whole number in range; a fraction, NaN, an infinity or a value
  outside the int64 range fails the write with
  `postgres.destination.value_not_representable`, naming the column (before v0.25.2,
  2.5 was stored as 2). A delete keyed by such a float is refused the same way. A
  `time.Time` with a part below a microsecond fails with the same code when the column
  is `timestamp`, `timestamptz` or `time` (or an array of those), which store at most
  microseconds; a `json`, `jsonb` or `text` column stores it exactly. With
  `default_query_exec_mode=exec` or `simple_protocol` the destination does not know the
  column type: a float is sent as text and Postgres refuses it itself (SQLSTATE 22P02 or
  22003, which does not name the column), and a time below a microsecond is refused for
  every column. What Postgres itself does to a value for a column's declared precision
  is unchanged: `numeric(p,s)` rounds to s digits, `timestamp(p)` to p digits, `real` to
  the nearest float4, and `varchar(n)`/`char(n)` drop trailing spaces beyond n, as for
  any client; a value that does not fit otherwise is refused by Postgres.
- **Names** of the table and columns are quoted as Postgres identifiers, so reserved
  words, upper case and double quotes work. A name with a NUL byte or longer than 63 bytes
  fails with `postgres.destination.invalid_identifier`, because Postgres would address a
  different table or column. The table name is one identifier: a dot is part of the name,
  not a schema separator.
- **Acknowledgements.** A write is one implicit transaction. If any statement or the
  commit fails, nothing from that write is stored and no record of it is acknowledged;
  the records are redelivered (at-least-once). Keyed upserts make redelivery
  idempotent; keyless inserts append again.

### json text that is not valid UTF-8

This connector's source delivers a `json` or `jsonb` value whose text is not valid
UTF-8 (possible only in a `SQL_ASCII` database) as the base64 of its bytes and lists
its column in the record metadata `postgres.json.raw_bytes` (see json and jsonb
Columns under Source). For every listed column, in the key and in the payload, the
destination decodes the base64 and writes the bytes, never the base64 text. For a
list (a `json[]` or `jsonb[]`) it decodes every element and keeps `NULL` elements.
Unlisted columns are written as they are.

- A `SQL_ASCII` target database stores the bytes exactly as the source read them, in
  `json`, `jsonb` and `text` columns and in `jsonb[]` and `text[]` columns, and a
  delete by a listed `jsonb` key matches the row by those bytes.
- A `UTF8` target database cannot hold them: Postgres rejects the write with its own
  error, SQLSTATE `22021` (invalid byte sequence for encoding "UTF8"), and nothing of
  that write is stored or acknowledged. Move the target to `SQL_ASCII`, fix the data at
  the source (see the source runbook), or transform the column before the destination
  and remove it from the metadata.
- The bytes are sent in the session's `client_encoding`, which is the database's
  encoding unless the url sets it. A url that sets `client_encoding=UTF8` on a
  `SQL_ASCII` target makes Postgres reject them as on a `UTF8` one. For that reason
  `default_query_exec_mode=simple_protocol` cannot write to a `SQL_ASCII` target: pgx
  refuses every simple-protocol query unless `client_encoding` is `UTF8`, and with it
  Postgres rejects the listed values. Use `describe_exec` (the default),
  `cache_statement`, `cache_describe` or `exec`.
- A metadata value that is not a JSON array of column names, a listed column that the
  record's key and payload do not have, or a listed value that is not standard padded
  base64 (or a list of such strings and nulls) fails the write with
  `postgres.destination.json_raw_bytes_invalid`, naming the table and the column, never
  the value. A processor that renames, drops or rewrites a listed column must update
  the metadata, or remove the column from it. The destination cannot always tell a
  rewritten value from base64: a new value that happens to be valid padded base64,
  such as `true` or `1234`, is decoded and its bytes are written without an error.
- `postgres.json.raw_bytes.before` is ignored: the destination does not write
  `payload.before`.

### Schema-drift markers

When the Postgres source halts on schema drift it emits a drift marker: a create
record with no key and no payload, with the metadata `postgres.schema.drift=true`.
The destination skips and acknowledges a marker without writing a row, but only
when the record's position proves the Postgres source produced it as a marker for
the table named in `postgres.schema.drift.table`. The metadata alone is not proof,
because any processor or upstream system can set it.

- A record that carries the metadata but not a marker's position, and has a key
  or a payload, is written as an ordinary record. One WARN per batch reports it.
- A record shaped like a marker (no key, no payload) without a marker's position
  stops the pipeline with `postgres.destination.drift_marker_unverified`. Nothing
  in that batch is written or acknowledged.
- A proven marker that a processor added a key or a payload to stops the pipeline
  with `postgres.destination.drift_marker_modified`. Nothing in that batch is
  written or acknowledged. The error names the added fields (not their values):
  skipping the marker would drop what the processor produced, and writing it
  would insert a wrong row. Give the processor a condition that skips drift
  markers, `condition: '{{ ne (index .Metadata "postgres.schema.drift") "true" }}'`,
  or, if the marker was meant to become a row, fix the processor. A processor
  that only adds metadata to a marker, or changes its operation without adding
  data, leaves it a marker: it is skipped and acknowledged (the operation change
  with a WARN).

A marker loses its position when it passes through another system, such as Kafka
or a file, because records read from there carry that system's position. In a
Postgres to Kafka to Postgres setup, drop drift markers before the hop with a
filter processor on the `postgres.schema.drift` metadata.

The proof relies on the engine not letting processors change a record's
position. Conduit's classic engine refuses that; the arch-v2 engine lets a
processor rewrite positions, so there a processor could forge a marker. The
forged record would be skipped, which a processor with that power could do to
any record anyway.
### Column type changes on a running pipeline

By default the destination describes every statement on the connection that
runs it (pgx's `describe_exec` query mode), so after `ALTER TABLE ... ALTER
COLUMN ... TYPE` the next write uses the new column types. A value the new
type cannot hold exactly fails the write instead of being converted.

The cached modes, `cache_statement` and `cache_describe`, are opt-in. They
reuse prepared statements and check a per-table schema fingerprint with
every batch: after a column type change the batch is rolled back, the
statement cache is cleared, and the batch is retried with the new types. A
fired check is logged at Info with the table name and the running count
(`schema_changes_total`). The destination warns at startup when a cached
mode is set.

**The cached modes are safe only on a direct connection, or behind a pooler
that does not share prepared statements between clients.** A pooler that
shares them hands a statement one client prepared before a column type
change to every client that sends the same SQL; the fingerprint check
cannot see that, and values are converted without an error (5/2 stored as 3
in a column that became `integer`). v0.17.0 and v0.17.1 used
`cache_statement` by default; see the v0.17.2 release notes.

If pgx closes the connection after a failed batch (for example a value
that does not encode into a parameter type, on any record but the first),
the destination reconnects and, in a cached mode, retries the batch once
on an empty statement cache; nothing of a batch that fails this way was
committed. A value that does not fit fails the write, and the error names
the index of the record that holds it.

One benchi run on a dedicated machine (`benchi/destination-exec-mode`:
keyed upserts into a two-column table) measured cached statements
*without* the fingerprint check against `describe_exec`: describing every
statement cost 35% fewer rows per second at `sdk.batch.size: 1` and 16%
fewer at 1000. Cached statements with the check have not been measured
with benchi; that run is pending (the `pg-guarded` arm). The Go
microbenchmark `BenchmarkDestination_Write_Upsert` compares the two modes on
a local machine; it is indicative only, not a benchi result.

### Connection poolers

Behind PgBouncer, at any `max_prepared_statements`, use the default
(`describe_exec`) or `exec`. That likely applies to other poolers that
share or route prepared statements (Supavisor, PgCat, Odyssey), which have
not been tested. With `max_prepared_statements` above 0, PgBouncer shares
prepared statements between clients, so a cached mode can convert values
silently after a column type change. With `max_prepared_statements=0`, a
batch can reach a server that does not have its statement; the destination
retries batches that fail with SQLSTATE 26000 (prepared statement does not
exist) or 42P05 (prepared statement already exists) on an empty statement
cache, up to three times, but a cached mode still fails some batches
there. `describe_exec` was tested with PgBouncer 1.26 in both settings.

### Numeric columns

Decimal values (`big.Rat`) are sent to Postgres as exact decimals, and
Postgres applies the column's precision and scale itself when it stores the
value. The destination never reads or caches a column's scale, so an
`ALTER TABLE ... ALTER COLUMN ... TYPE numeric(p,s)` takes effect on the next
write without restarting the pipeline, and the table is resolved through the
connection's `search_path` like the rest of the statement.

Postgres rounds half away from zero when a value has more fractional digits
than the column's scale, and rejects a value that exceeds the column's
precision (`numeric field overflow`). A rejected batch is not acknowledged.

A decimal that has no finite expansion, such as 1/3, is truncated toward zero
after 1001 fractional digits before it is sent. So is a decimal that terminates
but needs more than 16383 fractional digits, which Postgres rejects on every
numeric column. Postgres allows a column scale of at most 1000, so the
truncation never changes the result of the column's rounding. An unconstrained
`numeric` column stores all 1001 digits.

A decimal is bound by the type of the column it is written to. With the default
`describe_exec` and the caching modes that is the type Postgres describes for
the statement's parameter; with `exec` and `simple_protocol`, which describe none,
the destination reads the column types from the catalog before each batch that
carries a decimal, and re-reads them when the table's schema changes. A domain is
taken as its base type. These column types take a decimal:

- `numeric`: stored with the column's precision and scale, as above.
- `smallint`, `integer`, `bigint`: only a whole number in range. A fraction is
  refused with `postgres.destination.value_not_representable`, never truncated.
- `real`, `double precision`: only a value the float holds unchanged, which is
  a value that reads back as the same decimal text (0.1 and 2.5 qualify, 1/3
  and 16777217 in a `real` do not). Anything else is refused with
  `postgres.destination.value_not_representable`.
- `text`, `varchar(n)`, `char(n)`: the exact decimal text. A decimal without a
  finite expansion (1/3) is refused with
  `postgres.destination.value_not_representable` instead of being truncated;
  a value longer than `n` is rejected by Postgres.
- `oid`: a whole number from 0 to 4294967295.

Every other column type is refused with `postgres.destination.numeric_column_type`:
`boolean`, `date`, `time`, `timestamp`, `timestamptz`, `interval`, `bytea`,
`money`, `json`, `jsonb`, `xml`, `bit`, `inet`, enums and the rest. The error names
the column and its type, and nothing in the batch is written or acknowledged.
Fix the column's type, or convert the field before the destination, for example
with a processor. A decimal is also refused when the column's type cannot be
resolved (a column that does not exist). Earlier versions stored these silently
(`1` in a boolean column became `true`, `20261012` in a date column became a
date, `5/2` in a `bytea` column became the bytes of `2.5`).<!-- /readmegen:description -->

## Source Configuration Parameters

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "postgres"
        type: source
        settings:
          # Tables is a List of table names to read from, separated by a comma,
          # e.g.:"table1,table2". Use "*" if you'd like to listen to all tables
          # of the public schema. Each name is one identifier, case-sensitive,
          # found through the connection's search_path; a dot does not separate
          # a schema. Records carry the name as configured in
          # opencdc.collection.
          # Type: string
          # Required: yes
          tables: ""
          # URL is the connection string for the Postgres database. With TLS,
          # SCRAM authentication does not use channel binding by default
          # (`channel_binding=disable`); add `channel_binding=require` to the
          # URL to require SCRAM-SHA-256-PLUS.
          # Type: string
          # Required: yes
          url: ""
          # CDCMode determines how the connector should listen to changes.
          # Type: string
          # Required: no
          cdcMode: "auto"
          # BinaryHandlingMode is Debezium's binary.handling.mode. Only "bytes"
          # is supported in this version.
          # Type: string
          # Required: no
          debezium.binary.handling.mode: "bytes"
          # Compat is the Debezium version boundary the output emulates: "2.6"
          # (Debezium 2.6 to 2.7) or "3.5" (3.5 and later).
          # Type: string
          # Required: no
          debezium.compat: "3.5"
          # DecimalHandlingMode is Debezium's decimal.handling.mode. Only
          # "precise" is supported in this version.
          # Type: string
          # Required: no
          debezium.decimal.handling.mode: "precise"
          # Enabled switches the output mode. Off by default; with it off the
          # connector's output is unchanged.
          # Type: bool
          # Required: no
          debezium.enabled: "false"
          # FormatVersion is the revision of Conduit's emulation; only 1 exists.
          # Type: int
          # Required: no
          debezium.format.version: "1"
          # HstoreHandlingMode is Debezium's hstore.handling.mode. Only "json"
          # is supported in this version.
          # Type: string
          # Required: no
          debezium.hstore.handling.mode: "json"
          # IntervalHandlingMode is Debezium's interval.handling.mode. Only
          # "numeric" is supported in this version.
          # Type: string
          # Required: no
          debezium.interval.handling.mode: "numeric"
          # MoneyFractionDigits is Debezium's money.fraction.digits, the scale
          # of money columns.
          # Type: int
          # Required: no
          debezium.money.fraction.digits: "2"
          # ProvideTransactionMetadata is Debezium's
          # provide.transaction.metadata: fill each event's transaction block.
          # The transaction topic is not produced.
          # Type: bool
          # Required: no
          debezium.provide.transaction.metadata: "false"
          # SchemaDrift is the schema drift policy in this mode, used instead of
          # logrepl.schemaDrift.policy. Only "evolve" (additive changes pass,
          # narrowing ones halt) is supported in this version; "halt" is refused
          # until the debezium.encode processor passes drift markers through.
          # Type: string
          # Required: no
          debezium.schema.drift: "evolve"
          # SkipLogicalMessages skips Postgres logical decoding messages
          # (pg_logical_emit_message) instead of stopping on the first one.
          # Debezium writes every message to <prefix>.message; this version
          # cannot yet, so by default the source stops with the error
          # `debezium.logical_message_unsupported`, naming the message prefix
          # and LSN. With this on, each skipped message is logged (prefix, LSN)
          # and counted, and is NOT delivered: THAT IS DATA LOSS for any
          # consumer of <prefix>.message. Use it only when nothing depends on
          # those messages.
          # Type: bool
          # Required: no
          debezium.skipLogicalMessages: "false"
          # SkippedOperations is Debezium's skipped.operations. Only "t" (no
          # truncate events, Debezium's default) is supported in this version. A
          # TRUNCATE still stops the source unless logrepl.allowTruncateSkip.
          # Type: string
          # Required: no
          debezium.skipped.operations: "t"
          # TimePrecisionMode is Debezium's time.precision.mode. Only "adaptive"
          # is supported in this version.
          # Type: string
          # Required: no
          debezium.time.precision.mode: "adaptive"
          # TopicDelimiter is Debezium's topic.delimiter.
          # Type: string
          # Required: no
          debezium.topic.delimiter: "."
          # TopicPrefix is Debezium's topic.prefix: the first part of every
          # topic name, source.name, and the schema names. Required when
          # enabled.
          # Type: string
          # Required: no
          debezium.topic.prefix: ""
          # UnavailableValuePlaceholder is Debezium's
          # unavailable.value.placeholder, written for unchanged TOAST values.
          # Type: string
          # Required: no
          debezium.unavailable.value.placeholder: "__debezium_unavailable_value"
          # Version is the source.version value. Empty means the release the
          # output was verified against for the compat level (2.7.4.Final for
          # 2.6, 3.7.0.Final for 3.5). Set it by hand to the Debezium version
          # that produced the offset; no Conduit command sets it.
          # Type: string
          # Required: no
          debezium.version: ""
          # JSONInvalidUTF8 is what the source does with a json or jsonb value
          # (or an element of a json[] or jsonb[]) whose text is not valid
          # UTF-8, which only a database with server_encoding SQL_ASCII can
          # hold: - "base64" (default): the field holds the standard base64 (RFC
          # 4648, padded) of the value's bytes, and the record's metadata
          # postgres.json.raw_bytes (postgres.json.raw_bytes.before for Before)
          # lists the column as a JSON array of column names, for example
          # ["doc"]. For an array column every non-NULL element is base64.
          # Nothing is replaced, dropped or skipped. A consumer that does not
          # read that metadata reads the base64 text as if it were the JSON
          # value; set "halt" to fail closed instead. - "halt": the source stops
          # with the error postgres.source.json_not_utf8. Valid text is emitted
          # unchanged either way.
          # Type: string
          # Required: no
          json.invalidUTF8: "base64"
          # LogreplAllowPublicationFilters lets the source stream from a
          # publication that has a row filter (`FOR TABLE t WHERE ...`) or a
          # column list (`FOR TABLE t (a, b)`) on a configured table (Postgres
          # 15+). Postgres then leaves out the rows the filter rejects and the
          # columns not listed, before the source sees them and with no error,
          # so the start is refused by default with
          # `postgres.source.publication_filtered`. Set this only if the
          # publication filters on purpose and the destination must not get
          # those rows or columns (DATA LOSS otherwise: they are never
          # delivered); every start then logs a warning naming the filtered
          # tables.
          # Type: bool
          # Required: no
          logrepl.allowPublicationFilters: "false"
          # LogreplAllowSlotTakeover lets a source with no saved position (a new
          # connector, or one that never saved a position) use a replication
          # slot that already exists although it cannot prove it created that
          # slot. Two sources on the same slot consume each other's changes, and
          # deleting one drops the slot the other depends on, so this is refused
          # by default with the error `postgres.source.slot_owned_elsewhere`:
          # most often a second source on the same database that kept the
          # default `logrepl.slotName`. Give each source its own
          # `logrepl.slotName` and `logrepl.publicationName` instead. Set this
          # only to take over a slot on purpose (DATA LOSS for any other source
          # or client still using it: it loses the changes this source
          # consumes), and remove it after the first start: from then on the
          # slot carries this connector's owner mark. It can also lose changes
          # this source has not read yet: if this source ran before on a slot of
          # this name and that slot was replaced, the takeover adopts the
          # replacement, and the changes the old slot held that were never
          # delivered are lost. Set it only when you accept that.
          # Type: bool
          # Required: no
          logrepl.allowSlotTakeover: "false"
          # LogreplAllowTruncateSkip lets the logical replication source skip a
          # TRUNCATE. OpenCDC has no truncate operation (and the Debezium mode
          # does not emit truncate events), so a TRUNCATE cannot be delivered,
          # and the rows it removed would stay in the destination. Leave it
          # false (the default) and the source stops at the first TRUNCATE of a
          # captured table with `postgres.source.truncate_refused`, before
          # acknowledging anything past it, and refuses to start on a
          # publication that does not publish TRUNCATE with
          # `postgres.source.publication_skips_truncate`, because Postgres would
          # then drop them without the source ever seeing them. Setting it skips
          # every TRUNCATE with a warning that names the tables (DATA LOSS: the
          # destination keeps the truncated rows; repair it another way, for
          # example by re-snapshotting). It applies to both output modes.
          # Type: bool
          # Required: no
          logrepl.allowTruncateSkip: "false"
          # LogreplAllowUnverifiedSlot lets the connector resume from a saved
          # position on a replication slot that is past that position when
          # nothing can prove the slot is the pipeline's own: on Postgres 13, or
          # a standby, which cannot carry the connector's slot identity beacons
          # (refused otherwise with
          # `postgres.source.slot_identity_unverifiable`), and for a position
          # written by a connector version before v0.17.5, which carries no slot
          # identity (refused otherwise with
          # `postgres.source.slot_identity_unverified`). A slot another client
          # advanced or replaced looks the same as the pipeline's own there.
          # Setting it accepts the slot with a warning on every start where it
          # is past the position; if another client did move it, the changes in
          # between are skipped and never delivered (DATA LOSS). Set it once
          # after upgrading from a version that accepted such slots, or to
          # resume from a snapshot position, and remove it after the first
          # change was delivered.
          # Type: bool
          # Required: no
          logrepl.allowUnverifiedSlot: "false"
          # LogreplAllowWALGap lets the connector resume from a saved position
          # when the replication slot no longer exists and has to be created
          # again, or when the slot that exists is not the one the position was
          # taken from (it was dropped and created again under the same name, or
          # another client advanced it). Such a slot starts after the saved
          # position, so every change in between is skipped and never delivered:
          # this setting accepts that DATA LOSS. Leave it false (the default)
          # and the connector refuses to start with the error
          # `postgres.source.slot_wal_gap` or `postgres.source.slot_replaced`
          # instead. Use it only after deciding that the destination can be
          # repaired some other way, and remove it after a record has been
          # delivered (until a position with the new slot key is saved, a
          # restart from the old position is refused again).
          # Type: bool
          # Required: no
          logrepl.allowWALGap: "false"
          # LogreplAutoCleanup determines if the replication slot and
          # publication should be removed when the connector is deleted. Either
          # is removed only if this connector created it (it carries this
          # connector's owner mark, written since v0.28.5), and the publication
          # only if no other logical replication slot remains in the database;
          # anything else is kept and logged with `postgres.cleanup.slot_kept`
          # or `postgres.cleanup.publication_kept`. Another backend that streams
          # from the slot is never terminated.
          # Type: bool
          # Required: no
          logrepl.autoCleanup: "true"
          # LogreplImportDebeziumOffset starts the pipeline from a Debezium
          # Postgres connector's committed offset instead of a snapshot. You set
          # it by hand; no Conduit command writes it into a pipeline config yet.
          # It applies only while the pipeline has no position: the first
          # acknowledged record writes an ordinary position, and from then on
          # the connector ignores the offset and logs a warning. Remove the
          # setting once the import is complete. Configuration is validated
          # before the connector checks for a position, so a config that still
          # sets this value without
          # logrepl.import.debeziumOffset.confirmNoSkippedRecords is refused
          # with `postgres.import.delivery_unconfirmed` even after the import
          # finished; remove the setting, or confirm it. Requires snapshotMode
          # "never" and cdcMode "logrepl", and an existing slot and publication,
          # which import mode never creates. Requires Conduit v0.19.0 or later,
          # which acks a record only after its position is persisted.
          # Type: string
          # Required: no
          logrepl.import.debeziumOffset: ""
          # LogreplImportDebeziumOffsetConfirmNoSkippedRecords is the operator's
          # attestation that the Debezium connector whose offset
          # logrepl.import.debeziumOffset imports delivered every record up to
          # that offset to Kafka. Without it, a config that sets
          # logrepl.import.debeziumOffset is refused with
          # `postgres.import.delivery_unconfirmed`, on every start, whether or
          # not the pipeline already has a position. Set it to true only if, for
          # the whole time Debezium ran up to the exported offset, its Kafka
          # Connect config had `errors.tolerance=none`,
          # `event.processing.failure.handling.mode=fail`, and producer acks
          # `all` (or `-1`, the same setting) in the connector's
          # `producer.override.acks`, or the worker's `producer.acks`, with the
          # topics' `min.insync.replicas` above 1 and unclean leader election
          # off. Under any other setting Debezium can commit an offset past a
          # record that never reached Kafka, and the import skips that record: A
          # FALSE CONFIRMATION LOSES RECORDS. The connector cannot read the
          # Kafka Connect config, so it cannot check this itself.
          # Type: bool
          # Required: no
          logrepl.import.debeziumOffset.confirmNoSkippedRecords: "false"
          # LogreplPublicationName determines the publication name in case the
          # connector uses logical replication to listen to changes (see
          # CDCMode).
          # Type: string
          # Required: no
          logrepl.publicationName: "conduitpub"
          # LogreplSchemaDriftPolicy determines how the connector handles schema
          # drift (a DDL that changes a table's shape during CDC; DBZ-3 B1): -
          # "halt" (default): emit a drift marker record, checkpoint before it,
          # and stop with a terminal error until the pipeline is restarted to
          # approve the change. - "evolve": accept additive changes silently;
          # incompatible (narrowing) changes still halt. "dlq" is reserved for a
          # future version and rejected at validation.
          # Type: string
          # Required: no
          logrepl.schemaDrift.policy: "halt"
          # LogreplSlotIdentityBeaconFailureTimeout is how long the connector
          # keeps an idle replication slot from advancing past its last identity
          # beacon while new beacons cannot be written (#442). After it, the
          # slot advances without a beacon so its WAL cannot fill the disk, and
          # the connector logs `postgres.source.slot_beacon_unavailable` as an
          # error. Until a beacon is written and delivered again, a restart is
          # refused with `postgres.source.slot_replaced` (an outage, never a
          # loss). The connector keeps trying, and recovers on its own once
          # beacons can be written. The WAL held back meanwhile is at most what
          # the server writes in this time.
          # Type: duration
          # Required: no
          logrepl.slotIdentity.beaconFailureTimeout: "5m"
          # LogreplSlotIdentityCheckTimeout bounds the replication slot identity
          # check at start (#442), which reads the slot without consuming it to
          # find the connector's identity beacon. It decodes from the slot's
          # restart_lsn, so a long-running transaction that holds restart_lsn
          # far back makes it slower; on Postgres 17+ it also waits for the
          # standbys in synchronized_standby_slots. When it times out the start
          # is refused with postgres.source.slot_identity_check_failed and
          # retried.
          # Type: duration
          # Required: no
          logrepl.slotIdentity.checkTimeout: "10m"
          # LogreplSlotName determines the replication slot name in case the
          # connector uses logical replication to listen to changes (see
          # CDCMode). Can only contain lower-case letters, numbers, and the
          # underscore character.
          # Type: string
          # Required: no
          logrepl.slotName: "conduitslot"
          # WithAvroSchema determines whether the connector should attach an
          # avro schema on each record.
          # Type: bool
          # Required: no
          logrepl.withAvroSchema: "true"
          # Snapshot fetcher size determines the number of rows to retrieve at a
          # time (the snapshot cursor page size). It must be greater than 0:
          # Postgres answers a FETCH with a negative count with zero rows, which
          # would end the snapshot of a table without emitting any record. This
          # is now the only setting for the page size: `sdk.batch.size` no
          # longer sets it.
          # Type: int
          # Required: no
          snapshot.fetchSize: "50000"
          # SnapshotMode is whether the plugin will take a snapshot of the
          # entire table before starting cdc mode.
          # Type: string
          # Required: no
          snapshotMode: "initial"
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0s"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "false"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "false"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

## Destination Configuration Parameters

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "postgres"
        type: destination
        settings:
          # URL is the connection string for the Postgres database. With TLS,
          # SCRAM authentication does not use channel binding by default
          # (`channel_binding=disable`); add `channel_binding=require` to the
          # URL to require SCRAM-SHA-256-PLUS. The destination describes every
          # statement before it runs it (`describe_exec`), so a column type
          # change on a running pipeline takes effect on the next write. Set
          # `default_query_exec_mode` (in the URL or in a service file) to
          # `exec`, `simple_protocol`, `cache_statement` or `cache_describe` to
          # override. The cached modes save a round trip per batch and check a
          # per-table schema fingerprint, but they are safe only on a direct
          # connection or behind a pooler that does not share prepared
          # statements between clients. Behind PgBouncer (at any
          # `max_prepared_statements`) or another statement-sharing pooler, keep
          # `describe_exec`: a cached mode can convert values silently after a
          # column type change.
          # Type: string
          # Required: yes
          url: ""
          # Table is used as the target table into which records are inserted.
          # Type: string
          # Required: no
          table: "{{ index .Metadata \"opencdc.collection\" }}"
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "100ms"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "1000"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->

## Testing

Run `make test` to run all the unit and integration tests, which require Docker
to be installed and running. The command will handle starting and stopping
docker containers for you.

## References

- https://github.com/bitnami/bitnami-docker-postgresql-repmgr
- https://github.com/Masterminds/squirrel

![scarf pixel](https://static.scarf.sh/a.png?x-pxid=1423de19-24e7-4d64-91cf-0b893ca28cc6)
