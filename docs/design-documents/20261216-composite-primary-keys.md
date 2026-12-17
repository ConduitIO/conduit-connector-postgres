# Source: composite primary keys in the default mode

## Summary

Today the default (non-Debezium) mode refuses a table whose primary key has more than one
column: `getPrimaryKey` returns `composite keys are not supported` and `Open` fails for the
whole source (`source.go:396-427`, called at `source.go:128`). A join table such as
`work_order_parts` (PK `(work_order_id, part_id)`) cannot be captured. The Debezium mode keys
on the catalog's PK, composite included, but cannot snapshot (`source/logrepl/combined.go:196`).

Decision proposed:

- The key of a table is the ordered list of its primary key's key columns, read from the
  catalog (`pg_index.indkey` order, first `indnkeyatts` entries). A single-column PK gives a
  list of one, and every record, position and error of that table stays byte for byte what it
  is today.
- A composite record key is an `opencdc.StructuredData` with one entry per key column. That is
  the shape the single-column key already has (a map with one entry), so the destination, which
  already upserts and deletes on every key column (`destination.go:1391-1412`, `:1533`),
  needs no change.
- Snapshot pagination uses a row-value comparison, `(a,b) > (last_a,last_b) AND (a,b) <=
  (end_a,end_b) ORDER BY a,b`, with all comparison done by Postgres. Verified to use the PK
  index and to equal the lexicographic order (see "Verified premises").
- Snapshot progress of composite tables goes in a new position field, not in the existing
  `snapshots` entries, so a build that does not know it never reads a composite entry as an
  integer one (position format version 7). The key columns of every composite table are
  carried in every position, so a PK change between runs is refused with a coded error.
- Snapshot of a composite table is limited to the integer key types the single-column snapshot
  supports today (`smallint`, `integer`, `bigint`). Any other member type is refused with a
  coded error when a snapshot would run. CDC works for any key types.
- No new config parameter. Every key is read from the catalog; there is no `tableKeys`
  setting to disagree with it (see Context).

Tier 1. Roadmap: Kafka Connect migration parity (a KC JDBC/Debezium source keys on the whole PK,
and `conduit migrate kafka-connect` must not drop tables the source cannot read). Invariants
touched: 2 (positions), 3 (no record dropped by a refused or mis-resumed table), 6 (key never
silently reshaped).

## Context

### Every place that assumes one key column (origin/main 5c2904b, v0.26.0)

| Place | What it assumes |
| --- | --- |
| `source.go:396-427` `getPrimaryKey` | Returns one `string`. Joins `pg_attribute` on `attnum = ANY(indkey)`, so the row order is `attnum` order, not key order, and it does not stop at `indnkeyatts`: a PK with `INCLUDE` columns returns more than one row and is refused as "composite" (verified below). The second row fails with the error at `:424`. |
| `source.go:48,62,128,134,192` | `tableKeys map[string]string`, filled at `Open`, handed to the logrepl `Config.TableKeys`. Internal: there is no `tableKeys` connector parameter (`source/config.go`, `connector.yaml`, README "Key Handling": "automatically look up the primary key column"). |
| `source/logrepl/combined.go:187-195` | `Config.Validate` requires `TableKeys[t] != ""` outside the Debezium mode. |
| `source/logrepl/replica_identity.go:56-85` `CheckReplicaIdentity` | Takes one `keyColumn`; `USING INDEX` passes if that one column is among the index's key columns. For a composite key an index that holds only some of the columns would pass, and deletes would arrive without the rest (verified below). |
| `source/logrepl/handler.go:927-936` `buildRecordKey` | Builds a map with the one key column from the new tuple (or old tuple for deletes, `:829`). Called for insert `:646`, update `:762`, delete `:829`. |
| `source/logrepl/handler.go:973-1003` `requireDeleteKey` | Refuses a delete whose one key column is missing or nil (`ErrorCodeReplicaIdentityExcludesKey`). |
| `source/logrepl/handler.go:820,919` | Raw-JSON handling and `warnRawJSON` name the row by the one key column. |
| `source/logrepl/handler.go:1946,1962,2093` `buildRelationAvro` | Passes the one key column to `schema.Avro.ExtractLogrepl(..., keyColumn)`. `Extract` already takes `fieldNames ...string` (`source/schema/avro.go:96,115`), so several key columns work; it sorts fields by name. |
| `source/logrepl/low_key_gap.go:79-85,151` | Probes "key <= 0" on the one key column, for positions written before format version 5. A composite table cannot have such a position. |
| `source/snapshot/iterator.go:45,175,208` | `TableKeys map[string]string`; `Snapshots[d.Table] = d.Position` writes one `SnapshotPosition` per table. |
| `source/snapshot/fetch_worker.go:44-48,642-681` | `supportedKeyTypes` and `validateKey`: the key column must be `smallint`, `integer` or `bigint`; a non-PK column only logs a warning. |
| `source/snapshot/fetch_worker.go:353-367` `createCursor` | `WHERE key > $after AND key <= $through ORDER BY key`, bounds as `%d` literals (a `DECLARE CURSOR` takes no parameters). |
| `source/snapshot/fetch_worker.go:382-398` `updateSnapshotEnd` | `SELECT COALESCE(max(key), 0)`, scanned into one `int64`. |
| `source/snapshot/fetch_worker.go:530-560` `buildSnapshotPosition` | `keyInt64(value)` into `LastRead int64`. |
| `source/snapshot/fetch_worker.go:576-615,701-760` | The record key map has the one key column; the Avro key schema is extracted for it. |
| `source/position/position.go:82,199-224` | `SnapshotPosition{LastRead, SnapshotEnd int64; FromMin bool; LowPassLastRead *int64}`, one per table in `Snapshots`. `CurrentPositionVersion = 6`. Readers ignore unknown keys and read versions above their own (`:72-76`). |
| `source/position/ack_position.go:56-78` | The fast ack scanner hands any position with a field it does not know to the full parse. A new field carried in CDC positions would put every ack on the slow path (#482) unless the scanner learns it. |
| `destination.go:1314-1412,1519-1533` | Already generic: delete builds `WHERE` on every key column, upsert builds `ON CONFLICT (every key column)`, key columns sorted by name. **Composite keys are not forced on the destination by this change.** |
| `test/chaos/child.go:364` | Ledger identity is `rec.Key.Bytes()`, which works for any map key. |
| `source_default_output_test.go:44` | The default-output golden leaves out tables with a composite key; it gains one table, with no change to an existing line. |

The task's premise that `Config.Validate` requires a user-supplied `tableKeys` is not what the
code does: `TableKeys` is internal and always filled from the catalog. So "a user-supplied
config that disagrees with the catalog" cannot happen and this design must not introduce one.

### What the positions hold today

A snapshot position holds, per table, the last key read and the end of the range as `int64`s
(`position.go:204-224`). The snapshot is read in key order, so the entry says how far it got.
Resuming runs `key > last_read AND key <= snapshot_end` (`fetch_worker.go:289-307`). The
snapshot's own invariants (read from the lowest key, `FromMin`) are set by
`20261102-snapshot-keys-at-or-below-zero.md` and do not change.

## Constraints

- Single-column tables: records, positions, error messages and golden files unchanged. A
  pipeline upgraded to this build must resume and emit what it did before.
- Invariant 2: positions monotonic and crash-safe; a resume never skips a row. Invariant 3:
  a refusal beats a skip. Invariant 6: no silent reshaping of a key.
- The comparison that decides which rows are "after the position" is done by Postgres, with
  the column's own type and ordering, never by the connector.
- No new dependency. No change to `conduit-connector-protocol` or the SDK.

## Decision

### 1. Key resolution

`getPrimaryKey` becomes `primaryKeyColumns` and returns `[]string`:

```sql
SELECT a.attname
FROM pg_index i
CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
WHERE i.indrelid = $1::regclass AND i.indisprimary AND k.ord <= i.indnkeyatts
ORDER BY k.ord
```

Key order, key columns only. This also fixes a wrong refusal: a single-column PK with an
`INCLUDE` column (`PRIMARY KEY (a) INCLUDE (c)`) returned two rows and failed Open as
"composite"; it resolves to `[a]` now and starts. That is a refusal removed for a table that
is a plain single-column key, and the record it emits is the single-column shape.

A table with no PK keeps today's error (`no table keys found`); nothing here changes it.

### 2. Record key

`buildRecordKey` (CDC) and `buildRecordData` (snapshot) put every key column in the
`StructuredData` key. For one column this is the code path and the bytes that exist today.
`StructuredData` is a map, so "PK order" is not representable in the record and is not
promised there: the JSON bytes are sorted by column name, and the Avro key schema sorts fields
by name (`source/schema/avro.go`, `slices.SortFunc`), as it does for payload schemas. The PK
order lives in the position (`key_columns`) and in the catalog, where the pagination needs it.
Every key value is `types.CloneValue`d as today (invariant 6, #425).

`requireDeleteKey` requires every key column present and non-nil
(`// guard: delete-key-all-columns`). A delete missing any one is refused with the existing
`postgres.replica_identity.excludes_key`, naming the missing column.

### 3. Replica identity

`CheckReplicaIdentity` takes the key columns and requires every one of them to be among the
identity index's key columns (`indnkeyatts`), for `USING INDEX`. `DEFAULT` and `FULL` carry the
whole PK. Same error code and same fixes, listing the columns the index lacks
(`// guard: replica-identity-covers-all-key-columns`).

### 4. Snapshot pagination

Per composite table the fetch worker runs the same passes as today (a new snapshot has one
pass with no lower bound; a resumed one has one pass after `last_read`; no low pass, since no
composite entry predates format 5):

```sql
SELECT * FROM t WHERE (a, b) > (L1, L2) AND (a, b) <= (E1, E2) ORDER BY a, b
```

- End of range: `SELECT a, b FROM t ORDER BY a DESC, b DESC LIMIT 1` inside the snapshot
  transaction (the analogue of `max(key)` at `fetch_worker.go:382`); an empty table has no end
  and no pass, as `COALESCE(max, 0)` gives no rows today.
- Bounds are `%d` literals of the stored integers, as today, because a cursor query takes no
  parameters. Values are `int64` read from the row, never text.
- The ordering is the one Postgres uses, by construction. The connector never compares two
  keys: not to order rows, not to decide that a position is "past" another, not to detect the
  end. `last_read` is only ever echoed back into the query. Verified: for `smallint` and
  `bigint` members the row comparison equals the lexicographic expansion on every probe, and an
  out-of-range literal does not error.
- Collation: the snapshot supports integer members only, which have no collation. A text,
  uuid, date or numeric member is refused (`postgres.snapshot.composite_key_type_unsupported`,
  the column, its type, and the fix: `snapshotMode: never` for CDC only, or a PK of integer
  columns). Extending it needs a position encoding for the type and a collation story
  (collation version drift reorders keys between runs; Postgres 15+ has
  `pg_collation.collversion` to check); that is a design of its own and is not smuggled in
  here. The single-column message and behavior are unchanged.
- Index: with the PK index, the plan is an index scan with the row comparison as the index
  condition (verified below). No expanded `a > x OR (a = x AND b > y)`: it plans as a filter.

Each emitted record's position carries `last_read` as the row's key columns, in key order.
Rows are sent in the order read and positions only move forward within a pass (invariant 2).
A crash mid-batch resumes after the last row of a batch that completed sending, as today
(`fetch_worker.go:469-479`).

### 5. Position format version 7

Two additive, `omitempty` fields on `Position`, written only when the source has a composite
table:

```json
"composite_keys":      {"work_order_parts": ["part_id", "work_order_id"]},
"composite_snapshots": {"work_order_parts": {"last_read": [4, 17], "snapshot_end": [900, 3]}}
```

- `composite_keys` is carried by every position (snapshot and CDC), threaded the way
  `SnapshotLowWatermarkLSN` is (`CDCHandler.positionAt`). Cost: tens of bytes per composite
  table per checkpoint; nothing for single-column tables.
- `composite_snapshots` exists while the snapshot runs, like `snapshots`. Its arrays are in
  `composite_keys` order; the length must equal it (`// guard: composite-entry-arity`).
- The version is 7. The code keys on field presence, not the number (`position.go:72-76`).
- `ParseAckPosition` learns the two keys (or `composite_keys` is skipped by the scanner) and
  `TestParseAckPosition_PropertyAgreesWithFullParse` gains generators for them, so CDC acks of
  a composite pipeline stay on the fast path and agree with the full parse.

Why a separate field and not new fields on `SnapshotPosition`: an older build reading a
`snapshots` entry without `last_read` gets 0, 0 and `FromMin=false`, runs a low pass over
`key <= 0`, then `key > 0 AND key <= 0`, finishes with no rows and marks the table done. That
is a silent skip. An older build ignores `composite_snapshots` entirely, so a table without a
`snapshots` entry starts fresh (duplicates, never a gap).

### 6. Reading old positions and refusing mismatches (N+1)

On `Open`, for every captured table, with the catalog's `keyColumns` and the position:

| Table in catalog | Position says | Result |
| --- | --- | --- |
| single | legacy `snapshots[t]` entry or nothing | unchanged |
| single | `composite_keys[t]` or `composite_snapshots[t]` | refuse `postgres.source.primary_key_changed` |
| composite | `composite_keys[t]` equal (same names, same order) | resume |
| composite | `composite_keys[t]` different | refuse `postgres.source.primary_key_changed` |
| composite | legacy `snapshots[t]` entry | refuse: every v<=6 entry was written for a single-column key |
| composite | no mention (new table, or a position written before this change) | adopt; the first position carries `composite_keys[t]` |

The refusal names the table, the columns the position was written with, the catalog's columns,
and the fix (re-snapshot: a new pipeline or a reset position; the destination upserts, so
re-delivery is idempotent). No `allow*` opt-in: a re-snapshot is the remedy, and the connector
does not guess that the new key is compatible with the old one. Guards:
`// guard: pk-changed-at-open`, `// guard: legacy-entry-for-composite-table`.

A single-column table's key column name is not in v<=6 positions, so a single-column PK that
changes to another single column between runs is undetected today and stays so (see Open
questions: it is a gap this change does not widen).

### 7. A PK change while the pipeline runs

`pgoutput` marks, per column of every RelationMessage, whether the column is part of the
replica identity key; the connector checks it for composite tables. Verified: under `DEFAULT`
the flagged set is the PK columns, under `USING INDEX` it is the index's columns, under
`FULL` every column is flagged. The handler, on each RelationMessage of a composite table:

- identity `d`: the flagged set must equal the key columns;
- identity `i`: the flagged set must contain every key column;
- identity `f`: every column is flagged, so it cannot tell; accepted (the PK cannot be read
  from the stream; Open's check and the schema-drift policy are what is left, see failure modes).

A mismatch stops the source with `postgres.source.primary_key_changed` before the first change
of the new shape is built (`// guard: relation-key-flags-match`). The single-column path does
not run this check, so existing pipelines see no new halt.

### 8. No interim state

The change ships in one PR (see Delivery), so there is no release in which a composite table is
read by CDC but refused by the snapshot.

## Alternatives

| Alternative | Why it lost |
| --- | --- |
| A synthetic key: hash of the key columns (or a delimiter join) as the record key | Changes what a key is: the destination's `ON CONFLICT` and `DELETE` need the real columns (`destination.go:1406-1533`), so a hash needs a second channel for them, and a delimiter join is ambiguous for text. It also invites collisions, which are silent row merges (invariant 6). |
| Require the Debezium mode and add snapshot there | The Debezium mode emits Debezium envelopes (a different contract and a different set of destinations), and the snapshot is the large part of the work either way. It makes the join-table user adopt a new output format to get a key the default mode can carry. The default mode with a map key is smaller. Debezium-mode snapshot remains its own track (`combined.go:196`). |
| `ctid` pagination | Not stable: `ctid` changes on update and `VACUUM FULL`, so a resumed position can skip or repeat rows; and it is not a key, so it cannot order the pages across a crash. Rejected on invariant 2. |
| Expanded predicate `a > x OR (a = x AND b > y)` instead of the row comparison | Same rows (verified) but planned as a filter on an index scan, not an index condition (verified). |
| One `snapshots` entry with new optional fields | An older build reads such an entry as 0/0 and finishes the table with no rows (section 5). |
| Positions as `[]any` of any type now (uuid, text, timestamp) | Needs a collation-versioned encoding and a decision on each type's text form; no user needs it yet, and a wrong order silently skips rows. Refused with a code now, extended by its own design. |
| Persist the key columns of every table, single-column included | Closes the same-width PK change for existing pipelines, but changes the bytes of every existing position and the ack scanner. Not needed for composite and not "no change for existing pipelines"; offered as a follow-up (Open questions). |

## Failure modes

| Case | Behavior |
| --- | --- |
| Crash mid-snapshot of a composite table (SIGKILL in a batch, between batches, mid-checkpoint) | Resume at the last position acked and carried (`composite_snapshots[t].last_read`), `(a,b) > last AND (a,b) <= end`. Rows after the last durable position are read again (at-least-once). The end is not recomputed on resume (as `fetch_worker.go:382-388`). Chaos test below. |
| Resume without the transaction snapshot pin | Same as single-column: records are tagged `postgres.snapshot.resumed`, and the CDC replay from the slot reconciles (DBZ-3 Area 1). Unchanged. |
| PK columns added, dropped or reordered between runs | Open refuses (`primary_key_changed`, section 6). Reordered counts: the order is the pagination order. |
| PK changed while the snapshot runs | The snapshot transaction holds `ACCESS SHARE` on the table from its first query, so `ALTER TABLE ... DROP/ADD PRIMARY KEY` waits for it. Not a reachable race; a test confirms the wait. |
| PK changed while CDC runs | Section 7 for identity `d` and `i`; for `f` the schema-drift policy sees only column-set changes, so a PK change under `FULL` is not detected until the next Open (which refuses it, section 6). The stream's keys until then are those of the Open-time PK; the destination upserts on its own constraint and fails loudly if it no longer matches. Stated, not assumed away. |
| Replica identity not covering all key columns | Open refuses (`excludes_key`, section 3). Changed while running: `requireDeleteKey` refuses the delete (section 2). Verified: a `USING INDEX` on one of the key columns delivers a delete with that column only. |
| An UPDATE that changes one key column | Postgres sends the old key (all key columns under `DEFAULT`, verified) and the new row. The record is an update with the new key, exactly as for a single-column key. **The destination still leaves the row under the old key** (README, #386); composite keys do not create that, but they make it likelier (any of several columns changing). Surfaced to DeVaris, Open question 1. |
| Mixed single and composite tables in one source | Per-table `[]string`; each table follows its row of the section 6 table. One composite table does not change the shape or position of another. |
| A snapshot of a composite table with a non-integer member | Refused before any row is read, coded (section 4), table and column named. |
| NULLs in a key | A PK column is `NOT NULL`. A row that has one anyway (catalog and rows disagreeing) is delivered as `nil` in the key, and the destination refuses a nil key (`checkKeyValues`). Unchanged. |
| Table with a unique index but no PK | Unchanged: refused at Open. |
| A partitioned table's leaf (pgoutput reports it under its own name) | Unchanged: no key resolved for it, empty key; this change neither fixes nor worsens it. |
| Position written by this build, read by v0.26.0 | See "Upgrade and rollback". |

## Upgrade and rollback

- **Upgrade (N to N+1).** A v<=6 position is read as today. A pipeline of single-column tables
  writes the same fields as before plus `version: 7`; no new key appears. A composite table
  newly added to `tables` starts a snapshot of its own (it has no entry). Test: a position
  captured from v0.26.0 (single-column snapshot mid-table and CDC) resumes on this build and
  produces the records the v0.26.0 build would, and its rewritten form has no composite fields.
- **Rollback (N+1 to v0.26.0).** v0.26.0 refuses to start while any captured table has a
  composite PK (`composite keys are not supported`), whatever the position holds. It cannot
  misread: if the composite table is removed from `tables` before the rollback, the older
  build ignores `composite_keys` and `composite_snapshots` and reads only `snapshots`, which a
  composite table never has. The one hazard (a table that went composite to single through a
  PK change, with a composite entry left in the position) resumes that table's snapshot from the
  beginning on the older build: duplicates, not a gap.
- **Deprecation policy.** Nothing is deprecated; the new fields are additive.
- **Rollback of the code change itself.** Revert the PRs in reverse order. Positions written
  with `composite_*` fields are ignored by the reverted build (the reason for section 5).

## Observability

- `Open` logs one line per composite table: table, key column names, count (names are schema,
  not data). Key values are never logged: progress and errors use `internal.KeyHash` and
  `internal.RowRef` as the single-column worker does (`fetch_worker.go:403-414`).
- The snapshot progress log has no percentage (as today, a percentage leaks the end key).
- Error codes (stable, with path and fix, per the project's rules):
  `postgres.source.primary_key_changed`, `postgres.snapshot.composite_key_type_unsupported`,
  and the existing
  `postgres.replica_identity.excludes_key`.
- README "Key Handling" and `connector.yaml` are updated in the code PRs (below); README gains
  an operator entry for `primary_key_changed` (symptom, diagnosis, remediation). `llms` files
  of the repo, if any embed the README text, regenerate in the same PR.

## Verified premises

Server: `PostgreSQL 17.5 on aarch64-unknown-linux-gnu`, from this repo's
`test/docker-compose.yml` (`bitnamilegacy/postgresql-repmgr:17.5.0`, `wal_level = logical`),
`docker compose -p pgcomposite -f test/docker-compose.yml up -d --wait pg-0`, queried with
`psql`. Other major versions are covered by the compat matrix (`make test-compat`) once the
integration tests exist; the premises below are version-sensitive only at the places marked.

1. **`indkey` order is key order, not `attnum` order.** `CREATE TABLE wop (work_order_id int,
   part_id int, other text, c bigint, PRIMARY KEY (part_id, work_order_id))`. `indkey` is
   `2 1`. The query at `source.go:399` returns `work_order_id, part_id` (attnum order); the
   `unnest(indkey) WITH ORDINALITY` query returns `part_id (1), work_order_id (2)`.
2. **`INCLUDE` columns are in `indkey` but not key columns.** `PRIMARY KEY (a,b) INCLUDE (c)`:
   `indkey 1 2 3`, `indnkeyatts 2`, `indnatts 3`. The existing query returns 3 rows (so a
   `(a)`-keyed table with an `INCLUDE` would be refused as composite); the new one returns
   `a, b`.
3. **Row comparison equals lexicographic order, with mixed types.** Table `rc (a smallint, b
   bigint, PRIMARY KEY (a,b))`, rows `a,b` in `-3..3`. Over all rows and probes `-4..4`:
   `count(*) WHERE ((a,b) > (x,y)) IS DISTINCT FROM (a > x OR (a = x AND b > y))` is `0`.
   `WHERE (a,b) > (1,-1) ORDER BY a,b LIMIT 3` returns `(1,0) (1,1) (1,2)`. `ORDER BY a DESC,
   b DESC LIMIT 1` returns `(3,3)`. `(a,b) > (40000, 9223372036854775807)` and `(a,b) >
   (-40000, -9223372036854775807)` run without error (0 and 49 rows).
4. **Index usage.** `big (a int, b int, PRIMARY KEY (a,b))`, 200000 rows, analyzed.
   `EXPLAIN (COSTS OFF) SELECT * FROM big WHERE (a,b) > (1000,50) AND (a,b) <= (1900,100) ORDER
   BY a,b` is `Index Scan using big_pkey on big / Index Cond: ((ROW(a, b) > ROW(1000, 50)) AND
   (ROW(a, b) <= ROW(1900, 100)))`, no sort. The expanded `a > 1000 OR (a = 1000 AND b > 50)`
   is an `Index Scan` with a `Filter`, not an index condition.
5. **Delete and key-changing update carry every key column under `DEFAULT`.** `wop2
   (work_order_id, part_id, qty, PRIMARY KEY (work_order_id, part_id))`, `test_decoding`:
   `UPDATE: old-key: work_order_id[integer]:1 part_id[integer]:10 new-tuple: ...part_id:11...`
   and `DELETE: work_order_id[integer]:2 part_id[integer]:20`. A non-key update has no old key.
6. **`USING INDEX` on a partial index drops key columns from deletes.** After `ALTER TABLE wop2
   REPLICA IDENTITY USING INDEX wop2_part` (unique on `part_id`): `DELETE: part_id[integer]:11`.
   `CheckReplicaIdentity` as written would pass (it tests one column); the all-columns check
   (section 3) refuses.
7. **pgoutput's per-column key flag follows the replica identity.** A `pgoutput` Relation
   message read with `pg_logical_slot_get_binary_changes` on `kw (a, b, c NOT NULL, PRIMARY KEY
   (b, a))` with a unique index on `c`: identity `d` flags `a=1 b=1 c=0`; after `REPLICA
   IDENTITY USING INDEX kw_c`, identity `i` flags `a=0 b=0 c=1`; after `FULL`, `a=1 b=1 c=1`.
   Section 7 depends on this and the integration test re-reads it per supported major.

The scratch SQL is reproducible from the commands above; the integration tests in
`source/snapshot` and `source/logrepl` repeat 1, 2, 5 and 6 against the compose server so a
server behaviour change fails the suite.

## Tests

Each guard is marked `// guard: <name> tests=<regexp>`, listed in `.github/guardmut-guards.txt`,
and removed from none without a `guardmut-removed:` line. The baseline stays empty.

Unit:
- Catalog resolution: key order, `INCLUDE`, single column, no PK (table-driven, with a fake
  querier, plus the integration cases above).
- `buildRecordKey`, `requireDeleteKey`, `CheckReplicaIdentity` with composite keys and partial
  identity indexes; single-column cases are the existing tests, untouched.
- Position: a v6 position parses unchanged; round trip of `composite_keys` and
  `composite_snapshots`; arity mismatch refused; ack scanner agreement.

Property (`pgregory.net/rapid`, run in `test` at `RAPID_CHECKS=100`, nightly at 20000, named
`*Property*`):
- Round trip: any composite position (1..8 columns, any `int64` values, any column names the
  catalog allows) encodes and decodes to itself, and `ParseAckPosition` agrees with
  `ParseSDKPosition`.
- Resume ordering: for a generated table of integer tuples and a generated crash point, a
  fake cursor over `(a,b) > last` in tuple order reads, across the crash, a sequence with every
  row at least once and the positions strictly increasing within a pass.

Integration (repo compose, own project and port, as `external-state.yml` does):
- Snapshot then CDC of `(smallint, bigint)`, `(int, int)` and three-column tables, negative
  and `int64` extreme values, key columns declared in a different order than `attnum`,
  a table with `INCLUDE`, and a single-column table in the same source (its records equal the
  golden). Destination round trip into a table with the same composite PK: insert, update of a
  non-key column, delete.
- Refusals: non-integer member under `initial` (and accepted under `never`), partial identity
  index at Open and mid-run, PK changed between runs (add, drop, reorder), PK changed while
  CDC runs under `d` and `i`, legacy entry for a now-composite table.

Chaos (`tests/chaos`, SIGKILL, race, x3 as the required job does): kill mid-batch, between
batches and mid-checkpoint during a snapshot of a composite table with the fetch size set below
the row count; the ledger must show every row at least once and no gap (invariants 2 and 3).

Upgrade: a v0.26.0 position (single-column table, snapshot mid-table, and CDC) resumed by this
build, and a v7 position with `composite_*` fields run through v0.26.0 under `test/downgrade`'s
pattern: it refuses to start while the composite table is configured, and ignores the fields
once it is removed.

Default-output golden: gains one composite table; no existing line changes (a diff that
touches an existing line is the failure the golden exists for).

Guards (name: test): `delete-key-all-columns`: `TestHandler_DeleteMissingCompositeKeyColumnRefused`;
`replica-identity-covers-all-key-columns`: `TestCheckReplicaIdentity_PartialIndexRefused`;
`pk-changed-at-open`: `TestSource_CompositeKeyChangedRefusedAtOpen`;
`legacy-entry-for-composite-table`: `TestOpen_LegacyEntryForCompositeTableRefused`;
`composite-entry-arity`: `TestPosition_CompositeEntryArityRefused`;
`relation-key-flags-match`: `TestCDC_CompositeKeyChangedMidRunHalts`;
`snapshot-composite-key-type`: `TestFetchWorker_CompositeNonIntegerMemberRefused`.

## Delivery

DeVaris decided (2026-12-16) to ship this immediately, ignoring the vacation freeze. The code is
one Tier 1 PR, stacked on this document's branch: it carries the catalog keys, CDC, snapshot,
position format 7, every guard above, the tests (unit, property, integration, chaos, upgrade)
and the README and `connector.yaml` changes. One PR because the interim snapshot refusal of
section 8 is then never released: section 8 is dropped from the shipped code, and a composite
table is either fully supported or refused with a code.

Rollout: no flag. A composite table that used to fail Open now opens; nothing existing changes.

## Open questions

1. **Key-changing UPDATE leaves the old row at the destination (#386).** Composite keys make a
   key change more frequent, and the October rules do not allow "document and defer" for a gap
   that duplicates or leaves wrong data. This design does not fix it (it is the destination's
   delete of the old key, and the source drops the old key for `DEFAULT` identities). Options:
   fix #386 first or in the same PR (source emits the old key, destination deletes it); or make a
   composite table fail closed on a key-changing update (the old-key tuple's presence is
   visible in the stream) until #386 is fixed. Recommendation: fail closed, since it is
   cheap and reversible. DeVaris decides; a written deferral still needs the fail-closed interim.
2. **Stamp the key columns of single-column tables too.** It would detect a same-width PK
   change (and a single-to-composite change while stopped on a CDC position) for existing
   pipelines. It changes the bytes of every position. Recommendation: a separate follow-up
   after this lands.
## Related

- `20261102-snapshot-keys-at-or-below-zero.md` (snapshot passes, `FromMin`, position format 5)
- `20261130-compact-schema-history.md` (position size, format 6)
- `20260724-dbz3-postgres-cdc-parity.md` ("Upgrade / rollback", resumed snapshot)
- `20260821-dbz3-b0-kill-harness.md` (chaos harness)
- `20261206-legacy-position-slot-fail-closed.md` (fail-closed on a position this build cannot trust)
- `docs/guard-markers.md`
- #386 (key-changing update at the destination)
