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
  list of one, and every record of a single-column table stays byte for byte what it is today.
- A composite record key is an `opencdc.StructuredData` with one entry per key column. That is
  the shape the single-column key already has (a map with one entry), so the destination, which
  already upserts and deletes on every key column (`destination.go:1391-1412`, `:1533`),
  needs no change for keys.
- Snapshot pagination uses a row-value comparison, `(a,b) > (last_a,last_b) AND (a,b) <=
  (end_a,end_b) ORDER BY a,b`, with all comparison done by Postgres. Verified to use the PK
  index and to equal the lexicographic order (see "Verified premises").
- Position format version 7 stamps the key columns of **every** captured table
  (`key_columns`), so a primary key changed between runs is refused with a coded error for
  single and composite tables alike, and composite snapshot progress lives in its own field
  (`composite_snapshots`) so a build that does not know it never reads it as an integer entry.
  A position written before this change carries no stamps: a composite table is refused on
  the first start from one (a table that was single-column cannot be told from one that is
  new), with the fix in the error.
- On every Relation message of a composite table the connector re-reads the PK from the catalog
  and halts with `postgres.source.primary_key_changed` if it differs, because the replica
  identity flags cannot see a PK-only change under `USING INDEX` (verified).
- A key-changing UPDATE is detected by comparing the key columns' old and new values (not by the
  presence of an old tuple, which `USING INDEX` and `FULL` send for other reasons). The record
  carries the old key, and the destination deletes it and upserts the new row in one transaction
  (DeVaris, 2026-12-16; closes #386, at the Postgres destination: other destinations ignore the
  metadata and keep the stale row; the Debezium mode's delete, tombstone, create is the option for
  them).
- Snapshot of a composite table is limited to the integer key types the single-column snapshot
  supports today. Any other member type is refused with a coded error when a snapshot would
  run. CDC works for any key types.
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

- Single-column tables: records, error messages and golden lines unchanged. Their positions
  carry one more field (`key_columns`, the table's key stamp) and the version number; v0.26.0
  ignores both, so a pipeline upgraded to this build resumes and emits what it did before.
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
WHERE i.indrelid = $1::regclass AND i.indisprimary
  AND k.ord <= COALESCE((to_jsonb(i)->>'indnkeyatts')::int, i.indnatts)
ORDER BY k.ord
```

`indnkeyatts` is read through `to_jsonb(i)`, as `CheckReplicaIdentity` does
(`replica_identity.go:50`): it exists from Postgres 11, and a direct reference would fail Open
for every table on Postgres 10 (`indnatts` is the fallback, all columns being key columns
there).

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

Four additive, `omitempty` fields on `Position`:

```json
"key_columns":         {"orders": ["id"], "work_order_parts": ["part_id", "work_order_id"]},
"pk_constraints":      {"orders": 16410, "work_order_parts": 16454},
"composite_snapshots": {"work_order_parts": {"last_read": [4, 17], "snapshot_end": [900, 3]}}
```

- `key_columns` is the key columns, in key order, of **every** captured table, carried by every
  position (snapshot and CDC), threaded the way `SnapshotLowWatermarkLSN` is
  (`CDCHandler.positionAt`). It is what lets Open tell a table whose key changed from one that
  is new. Cost: one short list per table per checkpoint, the same order of size as
  `schema_history`'s one entry per table (#482); the ack scanner learns the key so acks stay on
  the fast path. v0.26.0 ignores it (plain `json.Unmarshal`, `position.go:69-76`).
- `pk_constraints` is the OID of the primary key **constraint** (`pg_constraint`, `contype =
  'p'`) of **every** captured table, single-column included (one integer per table), carried
  like `key_columns` and decoded as `uint32`. The columns say what the key is; the OID says it
  is the same key object. A PK dropped and re-added, even with identical columns, gets a new
  constraint OID, and a `REINDEX CONCURRENTLY` keeps it (verified, premise 10), so the OID,
  unlike the index OID, does not change on routine maintenance. It closes the change-and-revert
  window of section 7 for every table, including while the pipeline is stopped. A dump and
  restore into another cluster changes every OID; the slot does not survive it either, and the
  slot-identity refusal (`20261021-slot-identity.md`) fires first, so that false positive is
  pre-empted.
- `composite_snapshots` exists while the snapshot of a composite table runs, like `snapshots`.
  Its arrays are in `key_columns` order and have that length (`// guard: composite-entry-arity`).
  They are decoded into `[]int64`, never `[]any`, which would pass through `float64` and lose
  the low bits of a `bigint` (the property test's +-2^63 values cover it).
- The version is 7 for every position. The code keys on field presence, not the number
  (`position.go:72-76`).

Why composite progress is a separate field and not new fields on `SnapshotPosition`: an older
build reading a `snapshots` entry without `last_read` gets 0, 0 and `FromMin=false`, runs a low
pass over `key <= 0`, then `key > 0 AND key <= 0`, finishes with no rows and marks the table
done. That is a silent skip. An older build ignores `composite_snapshots` entirely, so a table
without a `snapshots` entry starts fresh (duplicates, never a gap).

### 6. Reading old positions and refusing mismatches (N+1)

On `Open`, for every captured table, with the catalog's key columns and the position:

| Position says about the table | Result |
| --- | --- |
| a stamp equal to the catalog's columns (same names, same order) | resume |
| a stamp that differs (a column added, dropped, reordered, or single to composite or back) | refuse `postgres.source.primary_key_changed` |
| a `pk_constraints` entry that differs from the catalog's constraint OID (columns equal: the PK was dropped and re-added, or changed and reverted, while stopped), any table | refuse `postgres.source.primary_key_changed`; dropping and re-adding an identical PK is a false positive that fails closed with the same fix |
| no `pk_constraints` entry (a position of version 6 or below) | adopt the current OID and stamp it, exactly what v0.26.0 did with the key. The upgrade-boundary window: a PK changed and reverted while the pipeline ran on v0.26.0 is adopted, as v0.26.0 itself would have, because nothing in a v6 position can show it |
| no stamp, the position is the empty start position | adopt |
| no stamp, the position is version 7 and stamps other tables | the table is new to the run: adopt (see Upgrade: for a CDC position nothing is snapshotted, as for any table added today) |
| no stamp, the position is version 6 or earlier and not empty, the table is single-column | adopt (what v0.26.0 does) |
| no stamp, the position is version 6 or earlier and not empty, the table is composite | refuse `postgres.source.primary_key_changed` |
| a legacy `snapshots` entry, the table is composite | refuse (every entry of format version 6 or below was written for a single-column key) |
| a `composite_snapshots` entry of the wrong arity | refuse |

The unstamped-composite refusal is the one case that cannot be proven either way: the position
cannot say whether the table was single-column when it was written, and v0.26.0 refused the
composite table at Open, so a table that is composite now and in a v6 position either was
single-column then (a PK change: unsafe) or is new to the pipeline (safe). The fix in the error:
remove the table from `tables` for one start (the position is rewritten with stamps), then add
it back, which is then a new table. Be clear what that means: on a CDC position the table is
**not** re-snapshotted, and its records change key shape from that point on (`{id}` to `{id,
ver}`), so the operator must confirm the table really is new, or that the destination was
rebuilt for the new key; the error and the README say so. No `allow*` opt-in: the first start without the table is
the remedy, and the connector does not guess that the new key is compatible with the old one.

Other refusals name the table, the columns the position was written with, the catalog's
columns, and the fix (restore the key, or re-snapshot: a new pipeline or a reset position; the
destination upserts, so re-delivery is idempotent). Guards:
`// guard: pk-changed-at-open`, `// guard: unstamped-composite-table`,
`// guard: legacy-entry-for-composite-table`, `// guard: composite-entry-arity`.

A single-column table whose key column changed is now refused too (a stamp that differs). That
is a new refusal for existing pipelines, but only for a position written by this build or later,
and only where v0.26.0 would have emitted records keyed by a column the saved position never
mentioned (invariant 6).

### 7. A PK change while the pipeline runs

Postgres re-sends the Relation message of a table after a PK-only change (verified under `d`
and under `i`). On every Relation message of a composite table, before the first change of the
new shape is built, the handler re-reads the PK from the catalog (by relation OID, through the
same query as section 1) and halts with `postgres.source.primary_key_changed` if its columns
differ from the run's (`// guard: relation-pk-matches-catalog`).

The replica identity flags are a cross-check, not the check: under `d` they equal the PK
columns; under `i` they are the index's columns and do not move on a PK change (verified: a PK
change `(a,c)` to `(a,b)` under a covering index re-sends the same flags), and under `f` every
column is flagged. The flag check (`// guard: relation-key-flags-match`) stays because, under
`d`, it is point-in-time (it comes from the WAL) where the catalog read is "as of now".

The catalog read compares the columns and the PK **constraint OID** with the run's
(`pk_constraints`), at Open and on the Relation message of **every** captured table, single-column
included, and a mismatch is `primary_key_changed` (`// guard: relation-pk-oid-matches`). That
closes the window a columns-only read leaves: a PK changed and changed back gets a new constraint
OID, so the re-read sees it is not the key the run started with, whichever replica identity is in
use (verified under `d`, `i` and `f`: the Relation message is re-sent on each PK change, and the
re-read runs on each). The loss it prevents: PK `(a,b)` to `(a,c)`, a row colliding with row Y on
`(a,b)` is inserted (the destination's upsert overwrites Y), then deleted (the destination
deletes Y's key), then the PK goes back to `(a,b)`; Y would be in the source and gone from the
destination. It also catches the same sequence while the pipeline is stopped, which a
columns-only stamp misses, because the WAL replay re-sends the intermediate rows and the catalog
looks unchanged. The false positive: dropping and re-adding an identical PK halts with the
`primary_key_changed` fix (re-snapshot), which is safe.

For a single-column table this is a new halt for existing pipelines: a PK that changes while the
pipeline runs (`(id)` to `(id, ver)`, say) stopped nothing before and the stream kept keying on
`id`. It is the same invariant (3 and 6) and the same code, so it is not left to composite
tables; it halts before any record under the new shape is emitted. The identity-flag
cross-check stays composite-only.

### 8. Key-changing UPDATE (decided by DeVaris, 2026-12-16)

A composite key changes more often, and #386 (the destination leaves the row under its old key)
is an open stale-row gap. Decision: the update record carries its old key, and the destination
deletes the row under it and upserts the new one in one transaction. This fixes #386 for single
and composite tables under `d`, `i` and `f`.

**Source.** Detection compares the key columns' old and new values with the comparison the
Debezium mode already uses (`debezium.TupleKeyChanged`, the shared form of
`source/debezium/rows.go:145`, including an unchanged TOASTed column as "not a change"). A
presence check would be wrong: under `USING INDEX (a,b,c)` with PK `(a,b)`, changing `c` sends a
`K` old tuple though the PK did not change, and under `FULL` an `O` tuple comes with every update
(verified). A key-changing update is still ONE record with ONE position; its metadata
`postgres.key.old` holds the old key columns as a JSON object of column to the **text of its
old value as pgoutput sent it** (`{"a":"1","b":"x"}`), and its Key is the new key.

**Where the old key lives, and why.** In metadata, not in `Payload.Before`: Before is the old
*row*, which the source sends only under `FULL`, and under Avro it is encoded against the payload
schema (a key-only Before is a row of NULLs, which is what #379 was); a metadata field is copied
with the record by processors and by the dead-letter queue, needs no schema, and other
destinations ignore it. Why text and not typed JSON: the destination binds each value as a text
parameter and Postgres parses it with the column's own input function, which is exact for every
type carried and needs no type mapping on the destination (JSON would lose `bytea`, `numeric`
and big integers; pgx sends a Go string in text format whatever the parameter type).

**Which types are carried.** `bool`, `bytea`, `name`, `int2`, `int4`, `int8`, `oid`, `text`,
`varchar`, `bpchar`, `numeric`, `uuid`, **`date`, `time`, `timetz`, `timestamp`, `timestamptz`
and `interval`**, enums, and domains over any of these. Not carried: floats (a `float4` source key
written to a `float8` destination column leaves a stale row, since the `float4` text `0.100000001`
is not the widened value) and arrays. The dates, times and intervals are carried because the old
tuple is decoded before it is carried (`RelationSet.decodeValue`, pgx v5.11.0), and pgx's text
decoders accept the ISO `DateStyle` and the `postgres` `IntervalStyle` only, so a text that
decoded is canonical; the canonical text parses to the same value under any `DateStyle`,
`IntervalStyle` and `TimeZone` of the destination (the offset is in the text; premise 11). The
default mode's replication connection is also pinned to `DateStyle = ISO, MDY`,
`IntervalStyle = postgres`, `extra_float_digits = 3` and `bytea_output = hex`
(`DefaultSessionParams`, the Debezium mode's `ReplicationSessionParams` without `TimeZone` and
`lc_monetary`, which would change what existing pipelines emit for `timestamptz` and `money`), which
also fixes the default mode under a non-ISO `DateStyle` (it stopped before). An enum or a domain
arrives with the user type's OID, so it is resolved through `pg_type` (`typtype = 'e'`;
`typbasetype` for a domain, followed up to eight levels); a type that cannot be resolved is not
carried.

**Binding the old key to the new key.** The old key is only meaningful next to the key it was
emitted with. A processor that transforms key values (a hash, a prefix, a cast, a time zone shift,
a lookup that remaps uuids, a rescale of a numeric) leaves `postgres.key.old` raw, and a delete of
the raw value can hit an unrelated row. So the source also stamps `postgres.key.check`: the text of
**every** key column of the new key, as pgoutput sent it (`{"new":{"a":"5","b":"x"}}`). The
destination does not canonicalise the record's Key in Go, because a Key has no common canonical
form on the way (a `time.Time`, an RFC 3339 string, a `*big.Rat`, a JSON number, base64 bytes);
it makes the database compare. Before any delete, in the same batch and transaction, it runs
`SELECT CASE WHEN EXISTS (SELECT 1 FROM json_populate_record(NULL::<table>, $1::json) AS p WHERE
p.<col> = $2 AND ...) THEN 1 ELSE (SELECT 1 / count(*) FROM pg_class WHERE false) END`, with the
check's text as `$1` and the record's Key values, formatted as the upsert formats them, as the other
parameters. `json_populate_record` parses each text through the column's own input function, so
both sides of the `=` are values of the column's type and equal means equal in Postgres's sense (a
numeric `2.50` and `2.5` are one key; two timestamptz in different zones that are one instant are
one key). A Key that does not match raises a division by zero (the failing branch is a subselect, so
the planner does not fold it), which rolls the batch back and which the destination reports as
`postgres.destination.old_key_mismatch`; a Key with other columns than the check, or a missing or
unreadable check, is refused the same way before anything is queued. Nothing is deleted and nothing
is upserted in any of those cases. Every carried type is tested with a processor-style rewrite
(`TestDestination_KeyChangeCheckPerType`: integers, text types, uuid, bool, bytea, numeric, date,
time, timetz, timestamp, timestamptz, interval, an enum and a domain, with the Key as a Go value, a
JSON number or a string). A processor that rewrites a key must still rewrite or drop both metadata
fields, which the README says, but a processor that does not is refused, not trusted. Replaying a
dead-letter-queue record out of order can delete a row that was later re-inserted under the old
key, which is the replay's nature; the README says so.

**The destination's column types must be the source's.** The check compares through the
*destination* column's input function, and so does the delete, so they can agree on the wrong row
when that type reads the source's text differently. Verified by the reviewer on Postgres 17.5: a
`timestamptz` source key `2026-07-01 11:00:00+01` into a `timestamp` destination column drops the
offset and the delete removed an unrelated row (`2026-07-01 11:00:00`), while the check, whose new
key's offset is `+00` in winter, passed. The same holds for `timetz` into `time`, a `numeric(10,2)`
value rounding into `numeric(10,0)`, and a `bigint` overflowing an `integer`. So `postgres.key.check`
also carries each key column's source type, as `format_type` writes it (`"timestamp with time
zone"`, `"numeric(10,2)"`; `types.KeyCheck.Types`, read through `pg_type` with the typmod), and the
destination refuses the key change with `postgres.destination.old_key_type_mismatch`, before
anything is deleted, unless each column's type is the source's or one of these exact equivalences
(`types.AllowedKeyTypes`). The comparison is a statement of the batch (`keyTypeCheckSQL`), not a
catalog read made while the plan is built: it runs in the write's transaction, on the connection
`ensureConn` has just checked and `withConn` runs on a context pgx cannot watch, and it reads the
column types as the batch will write them, so a type altered between planning and the batch, or a
connection that was closed and replaced, are handled (`TestDestination_KeyChangeTypeCheckRunsInTheBatch`).
The statement also scans the destination table (a scan that returns no row), which takes
ACCESS SHARE on it for the rest of the transaction: the check itself reads only catalogs, so
without it an `ALTER ... TYPE` of a key column could commit between the check and the delete in the
`exec` and `simple_protocol` modes, which have no schema guard (the caching modes roll such a
batch back at the guard). With it the ALTER waits for the batch to commit
(`TestDestination_KeyTypeCheckHoldsTheTableLockUntilCommit`: the check runs in an open
transaction, an ALTER from another connection fails on `lock_timeout`, and succeeds after the
commit; it fails without the scan).
A **domain** is compared by name *and* by its base type, resolved through any number of domains with
its modifier (`KeyCheck.Bases`, read at the source and at the destination by a recursive query over
`pg_type`): a destination domain of the source's name over `timestamp` is not the source's over
`timestamptz`, and is refused. The equivalences: `smallint` into `integer`
or `bigint` and `integer` into `bigint` (a widening: every value is the same number), and
`character varying(n)` or `character varying` into `text` (no padding and no cut: the string is the
string). Not equivalent: `text` into `character varying(n)` (can be cut), `character(n)` in either
direction (pads), a narrowing integer, any other pair. The type check closes the class. **`TimeZone`
is not pinned to UTC on the replication session** (the reviewer proposed it as well): it would
change how existing pipelines render `timestamptz` values (`Z` against `+05:30`), and with the type
check it is not needed, because the old key's text is only ever compared in a column of the same
type, where its offset is part of the value.

**Destination.** `handleUpdate` reads `postgres.key.old` (`types.ParseOldKey`: a non-empty JSON
object of strings; a number, `null`, an array or an empty object is an error), verifies the check,
plans a `DELETE ... WHERE <old key>` and then the record's usual upsert. Both statements are in the
write's one `pgx.Batch`, one implicit transaction: a failure between them rolls the delete back
(`TestDestination_KeyChangeRollsBackAndReplays`) and a replay converges, since the delete of an
absent key is a no-op and the upsert is idempotent. An update without the metadata is written
exactly as before. An unreadable value refuses the record with
`postgres.destination.old_key_invalid`. The refusals are guarded
(`destination-old-key-delete`, `-invalid`, `-mismatch`, `-type`, `-check-refuses`). A data exception
(SQLSTATE class 22: a rewritten value that does not parse as the column's type, a text that does
not fit it, the division by zero) of the check statement is reported as `old_key_mismatch` too.

**An in-place `UPDATE ... SET <key and present columns> WHERE <old key>` instead of delete and
insert** would keep an unchanged TOASTed value the new tuple does not send, and so would avoid
the stop for it. It was considered and not done, because it breaks two things: when a row already
exists under the new key (a stale row, a replay after a partial application, a key reused in the
same batch) the update is a unique violation where the upsert overwrites it, and when the old row
is absent (a replay after the commit, a destination that never had it) it affects no row and needs a
conditional insert in the same statement (a data-modifying CTE), which adds statement shapes to the
statement cache and the exact-value paths. The stop for an unchanged TOASTed column stays; it is
tracked in #530 with its own design.

**Where the old key cannot be carried, the source stops** with
`postgres.source.key_change_unsupported`, with the LSNs and the way out (the README runbook):

| Identity | Old key available? |
| --- | --- |
| `d` (DEFAULT) | Yes: Postgres sends a `K` tuple with the old key columns whenever the key changes. |
| `i` (USING INDEX) | Yes: the `K` tuple holds the index's key columns, which cover the PK (checked at Open and on every delete). |
| `f` (FULL) | Yes: the `O` tuple is the whole old row. |
| `n` (NOTHING) | Not reached: Postgres rejects an UPDATE of a table in a publication that publishes updates. |

So the stop is for the cases that remain, each guarded and tested: the old tuple has no text value
for a key column (a guard, not a case that arises); **the primary key is `DEFERRABLE`**
(`pg_constraint.condeferrable`, read with the constraint OID): its rows are only unique when the
statement ends, so `UPDATE t SET id = id + 1` under `FULL` sends 1 to 2 and then 2 to 3, and applying
the records one at a time deletes the row just written under 2 (verified: the destination ends with
`[3,row2]` for the source's `[2,row1 3,row2]`); a key type that is not carried (a float or an
array) or text that is not valid UTF-8; and the new row lacks a column (an unchanged TOASTed value
that `d` and `i` do not send and `f` backfills), where delete-and-insert would lose that value.

**The runbook ends with `logrepl.allowWALGap`, and the design said it would not.** The earlier
text promised a resume past the advanced slot without tripping the slot guards. It does trip them,
by design: the guards refuse a slot that is past the saved position with nothing to prove the skipped
changes were delivered (`postgres.source.slot_replaced`), and an operator who advanced the slot
past a transaction is exactly that case. Making the connector accept it would need the halt to be
remembered across restarts (the LSN it printed, in the position or the slot), which turns a refusal
that protects against a replaced slot into one that can be talked around by a stale note; the cost
of keeping the guard is one start under `logrepl.allowWALGap: true`, the same as for "Delete With a
Missing Key". With the types carried, the stop is rare. The integration test asserts the refusal
and the resume.

The flag accepts more than the skip the operator means. For the whole start it also accepts a
**missing slot** (created at the current WAL), a **replaced or unprovable slot**, a **slot moved
between the identity check and the stream start**, and a **changed WAL history** (a server restored
from a backup): each is a gap accepted with a warning. So the runbook has the operator check, before
the start, that the slot's `confirmed_flush_lsn` equals `<c>` exactly, and remove the flag as soon
as the first record is acked. A narrow opt-in that accepts one typed LSN and keeps every other
guard is #531.

### 9. No interim state

The change ships in one PR (see Delivery), so there is no release in which a composite table is
read by CDC but refused by the snapshot.

## Alternatives

| Alternative | Why it lost |
| --- | --- |
| A synthetic key: hash of the key columns (or a delimiter join) as the record key | Changes what a key is: the destination's `ON CONFLICT` and `DELETE` need the real columns (`destination.go:1406-1533`), so a hash needs a second channel for them, and a delimiter join is ambiguous for text. It also invites collisions, which are silent row merges (invariant 6). |
| Require the Debezium mode and add snapshot there | The Debezium mode emits Debezium envelopes (a different contract and a different set of destinations), and the snapshot is the large part of the work either way. It makes the join-table user adopt a new output format to get a key the default mode can carry. The default mode with a map key is smaller. Debezium-mode snapshot remains its own track (`combined.go:196`). |
| `ctid` pagination | Not stable: `ctid` changes on update and `VACUUM FULL`, so a resumed position can skip or repeat rows; and it is not a key, so it cannot order the pages across a crash. Rejected on invariant 2. |
| Detect a key-changing UPDATE by the presence of an old-key tuple | Wrong: `USING INDEX` sends a `K` tuple for changes to a non-PK index column and `FULL` sends an `O` tuple with every update (verified). It would halt on ordinary updates. The values are compared instead. |
| Check the PK only from the replica identity flags | Under `USING INDEX` the flags are the index columns and do not move when the PK does (verified). The catalog is re-read on every Relation message instead. |
| Expanded predicate `a > x OR (a = x AND b > y)` instead of the row comparison | Same rows (verified) but planned as a filter on an index scan, not an index condition (verified). |
| One `snapshots` entry with new optional fields | An older build reads such an entry as 0/0 and finishes the table with no rows (section 5). |
| Positions as `[]any` of any type now (uuid, text, timestamp) | Needs a collation-versioned encoding and a decision on each type's text form; no user needs it yet, and a wrong order silently skips rows. Refused with a code now, extended by its own design. |

## Failure modes

| Case | Behavior |
| --- | --- |
| Crash mid-snapshot of a composite table (SIGKILL in a batch, between batches, mid-checkpoint) | Resume at the last position acked and carried (`composite_snapshots[t].last_read`), `(a,b) > last AND (a,b) <= end`. Rows after the last durable position are read again (at-least-once). The end is not recomputed on resume (as `fetch_worker.go:382-388`). Chaos test and a real-Postgres crash-and-resume test checked against `ORDER BY pk` below. |
| Resume without the transaction snapshot pin | Same as single-column: records are tagged `postgres.snapshot.resumed`, and the CDC replay from the slot reconciles (DBZ-3 Area 1). Unchanged. |
| PK columns added, dropped or reordered between runs | Open refuses (`primary_key_changed`, section 6), for single and composite tables. Reordered counts: the order is the pagination order. The remedy is always a re-snapshot (README runbook "Primary Key Changed"): a pipeline that lags can halt before it has emitted the valid records ahead of the change, so there is no safe place in the old position to resume from. |
| Single-column PK becomes composite between runs | Open refuses: the position's stamp is the old single column (version 7), or the table is composite with no stamp in a version 6 position (section 6). v0.26.0 refused it at Open too. |
| PK changed between Open's catalog read and the snapshot's first read | Open reads the catalog on a pool connection; the worker takes its lock later. The window is harmless: the snapshot reads the rows of the exported snapshot of the slot's consistent point (first run) or under the stored end (resume), whatever key they are paged by, and a PK change after the slot's creation reaches the CDC check of section 7 as a Relation message. |
| PK changed while CDC runs | Section 7: catalog re-read (columns and constraint OID) on every Relation message of every table, flags as a cross-check for composite tables; the constraint OID closes the change-and-revert window. |
| Replica identity not covering all key columns | Open refuses (`excludes_key`, section 3). Changed while running: `requireDeleteKey` refuses the delete (section 2). Verified: a `USING INDEX` on one of the key columns delivers a delete with that column only. |
| An UPDATE that changes a key column | Detected by value comparison (section 8); the record carries the old key and the destination deletes it and upserts the new row in one transaction, for single and composite tables. Fails closed (`key_change_unsupported`) only where the old key cannot be carried. |
| Mixed single and composite tables in one source | Per-table `[]string`; each table follows its row of the section 6 table. One composite table does not change the shape of another table's records. |
| A snapshot of a composite table with a non-integer member | Refused before any row is read, coded (section 4), table and column named. A domain over `int` reports its domain name through `::regtype` and is refused the same way (fails closed). The type lookup is schema-qualified (`regclass`), since `validateKey` looks a table up by `relname` alone today (`fetch_worker.go:647`). |
| NULLs in a key | A PK column is `NOT NULL`. A row that has one anyway (catalog and rows disagreeing) is delivered as `nil` in the key, and the destination refuses a nil key (`checkKeyValues`). Unchanged. |
| Table with a unique index but no PK | Unchanged: refused at Open. |
| A partitioned table's leaf (pgoutput reports it under its own name) | Unchanged, and filed as #528 (with a repro): no key is resolved for a leaf relation, so its rows carry an empty key and `requireDeleteKey` returns nil for it (`handler.go`, the "unknown relation" branch). The per-table Relation check does nothing for a relation with no resolved key (`len(cols) == 0`, it returns before reading the catalog), so this change neither fixes nor worsens it, and it is not widened here. |
| `low_key_gap` probe | `tablesWithLowKeys` (`low_key_gap.go:79,151`) probes every configured table; it skips composite tables explicitly (`len(keys[t]) != 1`), since the probe is "key <= 0" on one column and only runs for positions older than format 5. |
| Position written by this build, read by v0.26.0 | See "Upgrade and rollback". |

## Upgrade and rollback

- **Upgrade (N to N+1).** A v<=6 position is read as today. Single-column tables adopt their
  stamps at the first position written (`version: 7`, `key_columns`); records and the integer
  `snapshots` entries are unchanged. A composite table on a non-empty v<=6 position is refused
  once (section 6). On a snapshot-type position a table added to `tables` is snapshotted; on a
  CDC position nothing is snapshotted for it (`combined.go:262,416`), exactly as for a
  single-column table added today.
- **Rollback (N+1 to v0.26.0).** v0.26.0 refuses to start while any captured table has a
  composite PK (`composite keys are not supported`), whatever the position holds. If the
  composite table is removed from `tables` first, v0.26.0 ignores `key_columns` and
  `composite_snapshots` and reads only `snapshots`, which a composite table never has. A table
  that went composite to single through a PK change, with a composite entry left in the
  position, resumes its snapshot from the beginning on v0.26.0: duplicates, not a gap.
- **Roll forward again (v0.26.0 to N+1).** v0.26.0 rewrites the position without `key_columns`
  on its first write. N+1 then sees a non-empty version 6 position: single-column tables are
  adopted, a composite table is refused once with the remove-and-re-add fix (section 6). Never
  silent. The upgrade test covers N+1, then v0.26.0, then N+1.
- **Deprecation policy.** Nothing is deprecated; the new fields are additive.
- **Rollback of the code change itself.** Revert the PR. Positions written with the new fields
  are ignored by the reverted build.

## Observability

- `Open` logs one line per composite table: table, key column names, count (names are schema,
  not data). Key values are never logged: progress and errors use `internal.KeyHash` and
  `internal.RowRef` as the single-column worker does (`fetch_worker.go:403-414`).
- The snapshot progress log has no percentage (as today, a percentage leaks the end key).
- Error codes (stable, with path and fix, per the project's rules):
  `postgres.source.primary_key_changed`, `postgres.source.key_change_unsupported`,
  `postgres.snapshot.composite_key_type_unsupported`, and the existing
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

8. **A PK-only change is invisible to the identity flags under `USING INDEX`** (reviewer,
   Postgres 17.5, `pgoutput` Relation messages): `kw(a,b,c,d)` with the unique index
   `kw_abc (a,b,c)` as the replica identity; the PK `(a,c)` to `(a,b)`: the Relation message
   is re-sent and its flags are `a=1 b=1 c=1 d=0` before and after. Under `d` the same change
   moves the flags (`a=1 b=1` to `a=1 c=1`). Postgres re-sends the Relation message on a
   PK-only change in both cases, so the catalog re-read of section 7 runs.
9. **Old tuples are sent for reasons other than a key change** (reviewer, same server):
   under `USING INDEX (a,b,c)` with PK `(a,b)`, changing `c` sends a `K` old tuple though the PK
   did not change; under `FULL` an `O` tuple comes with every update (`UPDATE ... SET d='q'`
   sent `old O [4 4 4 w]`); under `DEFAULT` a non-key update and `SET b=b` send none, and a key
   change sends `K`. So a key change is a comparison of values.

10. **The PK constraint OID tells a re-added PK from a reindexed one** (reviewer, Postgres 17.5):
    `SELECT oid, conindid FROM pg_constraint WHERE conrelid = 'rx'::regclass AND contype = 'p'`
    gives `16454|16453`; after `REINDEX INDEX CONCURRENTLY rx_pkey` it gives `16454|16455` (the
    constraint OID is kept, only the index OID changes); after `ALTER TABLE rx DROP CONSTRAINT
    rx_pkey, ADD PRIMARY KEY (a,b)` with the same columns it gives `16457|16456` (both change).
    Under `FULL` the Relation message is re-sent on each PK change with identical flags.

11. **Canonical text parses back exactly under hostile destination settings** (reviewer, Postgres
    17.5, pgx v5.11.0): pgx's text decoders reject every non-ISO `DateStyle` (`12/17/2026 10:00:00`,
    `Thu Dec 17 10:00:00 2026`) and both non-postgres `IntervalStyle`s, so a decoded old key is in the
    ISO and postgres forms. Source text produced under `ISO, MDY` / `postgres` / `Asia/Kolkata`
    (`2026-05-06 15:30:00.123456+05:30`, `2026-05-06`, `10:11:12.5+03`, `-1 days -02:00:00`, ...)
    parsed back under `DateStyle 'SQL, DMY'`, `'German'`, `IntervalStyle 'sql_standard'` and
    `TimeZone 'America/Los_Angeles'` compares equal. pgoutput sends a domain or enum column with
    the user type's OID (a domain 24318, an enum 24320), not the base type's.
12. **A `DEFERRABLE` primary key sends key shifts through taken keys** (reviewer, Postgres 17.5):
    `PRIMARY KEY (id) DEFERRABLE INITIALLY IMMEDIATE`, rows 1 and 2, `REPLICA IDENTITY FULL`,
    `UPDATE t SET id = id + 1` gives `U old [1 row1] new [2 row1]` then `U old [2 row2] new [3 row2]`.
    Under `DEFAULT` Postgres refuses updates on such a table (a deferrable key is not an identity).

The scratch SQL is reproducible from the commands above; the integration tests in
`source/snapshot` and `source/logrepl` repeat 1, 2, 5 and 6 against the compose server so a
server behaviour change fails the suite.

## Tests

Each guard is marked `// guard: <name> tests=<regexp>`, listed in `.github/guardmut-guards.txt`,
and removed from none without a `guardmut-removed:` line. The baseline stays empty.

Unit:
- Catalog resolution: key order, `INCLUDE`, single column, no PK (table-driven, with a fake
  querier, plus the integration cases above), and the Postgres 10 fallback of `indnkeyatts`
  (the legacy-server hook `CONDUIT_POSTGRES_LEGACY_URL` the replica identity test uses).
- `buildRecordKey`, `requireDeleteKey`, `CheckReplicaIdentity` with composite keys and partial
  identity indexes; single-column cases are the existing tests, untouched.
- Key-change detection by values: PK unchanged under `K` and `O` tuples (no halt), one column
  changed, unchanged TOAST column.
- Position: a v6 position parses unchanged; round trip of `key_columns` and
  `composite_snapshots`; arity mismatch refused; ack scanner agreement; the reconciliation
  table of section 6, every row.

Property (`pgregory.net/rapid`, run in `test` at `RAPID_CHECKS=100`, nightly at 20000, named
`*Property*`):
- Round trip: any position with composite fields (1..8 columns, any `int64` values including
  +-2^63, any column names the catalog allows) encodes and decodes to itself, and
  `ParseAckPosition` agrees with `ParseSDKPosition`.
- Resume ordering against real Postgres (not a fake cursor, which would test the fake): a
  random composite table (random integer tuples, 2 or 3 columns, key order, column-name order and
  `attnum` order all different), a random crash point across several fetch batches, resume; the
  union of emitted keys equals `SELECT key ORDER BY pk` with no gap, and duplicates occur only
  after the crash point.

Integration (repo compose, own project and port, as `external-state.yml` does):
- The key-order table: columns declared `(z, a, m)` with `PRIMARY KEY (m, z, a)`, so PK order,
  name order and `attnum` order all differ, with several values of the second column per value
  of the first and the reverse, so a wrong bound order is a visible gap. Snapshot, resume from
  every k, then CDC.
- `(smallint, bigint)`, `(int, int)` and three-column tables, negative and `int64` extreme
  values, a table with `INCLUDE`, and a single-column table in the same source (its records equal
  the golden, its position carries only its stamp).
- Refusals: non-integer member under `initial` (and accepted under `never`), partial identity
  index at Open and mid-run, PK changed between runs (add, drop, reorder, single to composite),
  PK changed while CDC runs under `d`, `i` with a covering index (the case the flags miss) and
  `f`, a PK changed and reverted (new constraint OID, same columns) while running under `i`
  and `f` and while stopped, a `REINDEX CONCURRENTLY` that must not halt, and on a
  **single-column** table: (a) the PK goes `(id)` to `(id, ver)` while running and halts before
  any record under the new shape is emitted, (b) `(id)` to composite and back to `(id)`, while
  running and while stopped, (c) the PK dropped and re-added with the same column, unstamped composite table on a v6 position, key-changing UPDATE (and the non-changing
  updates that must not halt, under `d`, `i` and `f`).

Chaos (`test/chaos`, SIGKILL, race, x3 as the required job does): kill mid-batch, between
batches and mid-checkpoint during a snapshot of the key-order table with the fetch size set
below the row count; the ledger must show every row at least once and no gap (invariants 2
and 3).

Upgrade: a v0.26.0 position (single-column table, snapshot mid-table, and CDC) resumed by this
build; then N+1, v0.26.0, N+1 under `test/downgrade`'s pattern: v0.26.0 refuses to start while
the composite table is configured, ignores the fields once it is removed and drops
`key_columns` on its first write, and N+1 then refuses the composite table once and adopts the
single-column ones.

Default-output golden: gains one composite table; no existing line changes (a diff that
touches an existing line is the failure the golden exists for).

Runbook: the `key_change_unsupported` procedure run once against a real server, then the source
resumes past the advanced slot (no slot-identity or WAL-gap refusal).

Key-change tests (section 8): the #386 repro from a Postgres source to a Postgres destination
(ids 3, 4 and 5, then 5 to 20: the destination ends with 3, 4 and 20; single and composite keys, with
and without Avro); a key change in the middle of a batch and a chain of them; a kill between the
delete and the upsert (a failed upsert rolls the delete back, the redelivery and a replay converge);
the DEFERRABLE shift stopping at the source; the old key refused when its check does not match (a
processor that transformed or renamed the key, a missing or unreadable check); source and
destination under hostile `DateStyle`, `IntervalStyle` and `TimeZone` with date, time, timestamp,
timestamptz, timetz and interval keys; random statement sequences run against a real source table
whose rows the destination must end with (the expected state is the source's `SELECT`, not a model
of the destination), and a rapid property test whose expected state is a real model table that
Postgres applied the same operations to. Chaos: SIGKILL in the middle of a fetch batch, in the
middle of the second batch after the first was acked, and between batches with rows delivered and
not acked.

Guards (name: test): `delete-key-all-columns`: `TestHandler_DeleteMissingCompositeKeyColumnRefused`;
`replica-identity-covers-all-key-columns`: `TestCheckReplicaIdentity_PartialIndexRefused`;
`pk-changed-at-open`: `TestSource_CompositeKeyChangedRefusedAtOpen`;
`legacy-entry-for-composite-table`: `TestOpen_LegacyEntryForCompositeTableRefused`;
`composite-entry-arity`: `TestPosition_CompositeEntryArityRefused`;
`relation-key-flags-match`: `TestCDCHandler_CompositeKeyChangedMidRunHalts`;
`relation-pk-matches-catalog`: `TestCDCHandler_CompositeKeyCatalogReread`;
`relation-pk-oid-matches`: `TestCDCHandler_CompositeKeyCatalogReread`;
`unstamped-composite-table`: `TestReconcileCompositeKeys`;
`key-change-fail-closed`: `TestCDCHandler_CompositeKeyChangeDetection`;
`snapshot-composite-key-type`: `TestFetchWorker_CompositeNonIntegerMemberRefused`.

## Delivery

DeVaris decided (2026-12-16) to ship this immediately, ignoring the vacation freeze. The code is
one Tier 1 PR, stacked on this document's branch: it carries the catalog keys, CDC, snapshot,
position format 7, every guard above, the tests (unit, property, integration, chaos, upgrade)
and the README and `connector.yaml` changes. One PR so that a composite table is either
fully supported or refused with a code in every release.

Rollout: no flag. A composite table that used to fail Open now opens. **Single-column pipelines
change too**: they get new `primary_key_changed` refusals at Open (a stamp that differs, a
constraint OID that differs) and new mid-run halts (section 7), both fail-closed, and their
positions carry `key_columns` and `pk_constraints`. The release notes
(`docs/releases/v0.27.0.md`) carry a behaviour-change entry for it.

## Open questions

1. ~~Key-changing UPDATE and #386~~: decided by DeVaris on 2026-12-16 (section 8).
2. **Debezium-mode key query includes `INCLUDE` columns** (`source/debezium/catalog.go:115-120`
   and `:204`): issue #527; both modes should share one fixed helper, which this change introduces
   for the default mode (`internal.PrimaryKeyColumns`).
3. **Partitioned leaves carry an empty key** (#528): unchanged by this change.

## Related

- `20261102-snapshot-keys-at-or-below-zero.md` (snapshot passes, `FromMin`, position format 5)
- `20261130-compact-schema-history.md` (position size, format 6)
- `20260724-dbz3-postgres-cdc-parity.md` ("Upgrade / rollback", resumed snapshot)
- `20260821-dbz3-b0-kill-harness.md` (chaos harness)
- `20261206-legacy-position-slot-fail-closed.md` (fail-closed on a position this build cannot trust)
- `docs/guard-markers.md`
- #386 (key-changing update at the destination)
