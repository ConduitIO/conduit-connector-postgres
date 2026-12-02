# Keep one short hash per table in the position's schema history

## Summary

Every CDC position carries `SchemaHistory`: up to 10 shapes per table, and each shape is a 64-character SHA-256 hex
hash plus the LSN where it was first seen. Positions are written on every record, so position size grows with the
number of tables and with the number of DDL changes (#482).

Restart drift detection reads only the latest hash of each table. This change keeps exactly that, in a shorter form.

- Each table keeps one entry, not ten.
- The hash is cut to its first 16 hex characters (64 bits).
- `first_seen_lsn` is no longer written, by any path (including the DML backfill that writes it today).

The JSON key and the shape stay the same (`schema_history: {table: [{hash}]}`). A position written by this change
therefore makes an older build halt on drift when it is downgraded, instead of silently losing drift detection. The
halt happens under every drift policy, once per table, at its first insert, update or delete after the
downgrade, even with no DDL.

Predicted effect at 50 tables, with the table names of the size test in ConduitIO/conduit#3448: about 3.6 KB per
position instead of 7.6 KB. With 10 shapes per table it is still about 3.6 KB, instead of about 55 KB. These are
predictions, computed below; the gate measures them.

Risk tier: **Tier 1.** This is a serialized-format change on the data path.

## Context

### What the history is for

`SchemaHistory` exists so schema drift stays detectable across a restart (DBZ-3 Area 2 step 2,
`source/position/schemahistory.go`). Without it, the in-memory relation cache starts empty after a restart. A DDL
applied while the connector was down would then be accepted without comparison.

### What the code reads and writes

On `main` (after #479), every read of the history for a drift decision reads only the latest entry of one table,
through `LastSchemaVersion`. The handler computes `HashColumnSet` once per relation and uses it at these sites:

| site (`source/logrepl/handler.go`, `source/position/schemahistory.go`) | what it does with the hash |
| --- | --- |
| `seenShapes` (`handler.go` ~1159, reset ~1258) | keys this run's `RelationMessage`s by hash |
| `classifyDrift` (~1287) | `prev.ColumnSetHash == hash`, then `MatchesLegacyHash`, then looks up `seenShapes[id][prev.ColumnSetHash]` for an exact diff |
| `skipAfterDriftMarker` (~1180) | `prev.ColumnSetHash != hash` to warn about a second shape while a halt is pending |
| `RecordSchemaVersion` | skips the write when `last.ColumnSetHash == hash`, otherwise appends and prunes to 10 |
| `ReplaceLastSchemaHash` | rewrites a verified legacy hash in place, keeping `FirstSeenLSN` |
| `newDriftHaltError`, marker metadata, logs | print `prev.ColumnSetHash`, `hash` and `prev.FirstSeenLSN` |
| `samePosition` (~1560) | compares the whole `SchemaHistory` of an ack with the drift marker's, to arm the halt |

`FirstSeenLSN` is written in two places. `RecordSchemaVersion` stores the LSN of the change that decided the shape.
`backfillFirstSeenLSN` (`handler.go` ~1072) runs on every insert, update and delete. Through `NeedsFirstSeenLSN` it
writes the change's LSN into the last entry whenever that entry's `FirstSeenLSN` is empty or `0/0`. It is read only by
the drift-halt message and a warning log, so an operator can connect the drift to their own DDL.

### What it costs

Measured in ConduitIO/conduit#3448 (`TestSource_AckBacklogPostgresPositionGrowth`), with one shape per table. Its
table names are `public.some_reasonably_named_table_NNN` (38 characters), which gives 150 bytes per table entry:

| tables | bytes per position |
| --- | --- |
| 1 | 216 |
| 10 | 1,566 |
| 50 | 7,566 |
| 200 | 30,066 |

Of the 150 bytes, 66 are the quoted hash and 31 are `,"first_seen_lsn":"1A/2B3C4D5E"`. The 50-table smoke run of the
new benchi arm (ConduitIO/conduit#3449) saw a 6,908-byte position; its table names are shorter.

Conduit's bounded ack backlog (ConduitIO/conduit#3446) holds up to 40,000 positions. At 50 tables that is 289 MiB. At
50 tables with 10 shapes each, it is about 2.1 GiB. Each ack also has to scan the whole position.
conduit-connector-postgres#483 removes the decode cost, but the scan is still linear in the bytes.

### Decision already taken

DeVaris decided on 2026-11-30:

- #482 is the next Tier 1 item on the ack path.
- It is not done without the multi-table benchi arm showing throughput and memory before and after.
- The hashes stay keyed by table name. An index into the configured table list was rejected, because adding a table to
  `tables` would then force a rebuild.
- A less informative drift-halt message after a restart is acceptable.
- The short hash is 64 bits (16 hex characters), not 128.
- After a downgrade, every policy halts once per table, at its first insert, update or delete (even with no DDL), and
  each halt needs an approving restart.
  That cost is accepted: it is the fail-closed outcome. Alternatives 4 and 5 are not taken. The release notes carry it
  as a one-way upgrade note naming the affected range: a downgrade to any release from v0.15.0 to v0.23.1 halts this
  way. v0.14.x has no schema history and behaves as it does today.
- Entries for tables removed from `tables` are not pruned in this change. Pruning is a separate change with its own
  drift argument for a table that is removed and then added back.

## Constraints

- **Invariant 2.** Positions stay monotonic and crash-safe. Resume behaviour is unchanged.
- **Invariant 5.** The history stays in the position, so it is written atomically with the position. No second store
  is added.
- **Invariant 6.** Drift that happens across a restart must still be detected. A real shape change must never read as
  "no change".
- **Compatibility contract** (`source/position/position.go`, `CurrentPositionVersion`). The format is additive, and a
  newer position is read rather than rejected. Code keys on the presence of a field, not on the version number. No
  non-test code on `main` reads `Position.Version`, so stamping 6 changes no existing branch.
- **2026-10 postmortem rule.** A downgrade must not silently turn drift detection off. It fails closed or it is
  harmless.
- **#483.** The light ack parser accepts only the shapes `ToSDKPosition` writes, and falls back to the full parse
  otherwise. A new shape must not move every ack onto the slow path. Its schema-history scanner
  (`source/position/ack_position.go`, `scanner.version`) already accepts any subset of `"hash"` and
  `"first_seen_lsn"`, so the version 6 shape takes the light path with no parser change.

## Decision

### The format (position version 6)

`schema_history` keeps its key and its type (`map[string][]SchemaVersion`). A version 6 writer:

1. Keeps **at most one** `SchemaVersion` per table. `RecordSchemaVersion` replaces the entry instead of appending.
   `DefaultSchemaHistoryVersions` is removed.
2. Writes `hash` as the **first 16 hex characters** of `HashColumnSet`'s SHA-256 (`ShortHashColumnSet`). The hash
   input, the canonical order and the injective encoding from #408 are unchanged. Only the stored form is shorter.
3. Never writes `first_seen_lsn`. The struct field and its `json:"first_seen_lsn,omitempty"` tag stay, so older
   positions still parse; the writer guarantees the field is empty (next section).

A version 6 position for one table looks like this:

```json
"schema_history":{"public.orders":[{"hash":"3f9a0c1d2b4e5f60"}]}
```

`CurrentPositionVersion` becomes 6. The version history comment in `position.go` gets a line for it.

### Keeping `first_seen_lsn` out of the position

Dropping it from `RecordSchemaVersion` alone is not enough: the DML backfill would write it back on the first insert,
update or delete of every table, because an empty `FirstSeenLSN` is exactly what `NeedsFirstSeenLSN` treats as "needs
backfill". So:

- `backfillFirstSeenLSN`, `Position.SetFirstSeenLSN`, `Position.NeedsFirstSeenLSN` and their `SchemaHistories` forms
  are deleted. The three DML call sites go with them. This also removes a per-record check from the hot path.
- `RecordSchemaVersion(table, hash)` loses its `lsn` argument and stores `SchemaVersion{ColumnSetHash: hash}`.
- Every rewrite of an entry (long to short, legacy to short) replaces the entry whole, so a `FirstSeenLSN` carried in
  from a version 5 position does not survive it. `ReplaceLastSchemaHash` is replaced by that.
- **On resume**, before the first record is built, the handler normalizes a copy of the history it was given (it
  does not modify `c.StartPosition`'s map, which `NewCDCHandler` holds by reference): each table is trimmed to its
  last entry and that entry's `FirstSeenLSN` is moved into the in-memory map described below and cleared. It must
  keep the last entry. Keeping any other entry would let a table reverted to an older shape while the connector was
  down match that entry and pass as `driftNone`, a silent accept (invariant 6). Version 5 catches that case today,
  because `classifyDrift` compares against the last entry. The revert-while-down upgrade test pins it. This is a
  wrong-value bug, not a missing refusal: removing the trim altogether leaves the full history, which is still read
  correctly, so there is no `// guard:` here for guardmut to mutate. Dropping the older entries is safe because nothing
  reads an entry other than the last. It also shrinks tables that see no DML in
  this run, which would otherwise carry their version 5 history (up to 10 long entries) indefinitely. A table's hash
  stays in long form until that table's shape is seen again, because the short form needs the column set.

The first-seen LSN lives only in memory: a `map[string]string` on the handler, keyed by table. It is filled from the
normalized resume position and set when a shape is recorded in this run. The drift-halt message reads it from there.

Two rules for the map:

- **Read the old LSN before recording the new shape.** `emitDriftMarker` calls `RecordSchemaVersion` before
  `newDriftHaltError` reads the previous shape's first-seen LSN. The halt error must take the previous shape's LSN
  from the map before the record call updates it. Otherwise the message gives the new shape's LSN as the old one's.
  The upgrade-with-DDL test asserts the exact old LSN, so it fails on the wrong order.
- **`0/0` is absent.** Positions written before #335 can hold `first_seen_lsn: "0/0"`, which the removed backfill
  used to repair. Normalization treats `0/0` as no LSN and does not put it in the map, so no message says
  "first seen at LSN 0/0" (the text #335 removed). The normalization test covers a `0/0` entry.

After a restart from a version 6 position the map has no entry, and the message omits that clause (decided above).
Today `drift_policy.go` always prints the clause, so the message code changes to drop it when the LSN is empty, and
a test pins that.

### One hash form inside the handler

The handler computes `short := ShortHashColumnSet(cols)` once per `RelationMessage` and uses it at every site in the
table above: the `seenShapes` key, `RecordSchemaVersion` and its skip check, the equality in `classifyDrift`,
`skipAfterDriftMarker`, the drift-halt message, the marker metadata and the logs. The long hash is computed only inside
`SchemaVersion.Matches`, when the stored hash is long.

Mixing forms is the main way this change could go wrong. With a short stored hash and a long `seenShapes` key, the
`seenShapes` lookup in `classifyDrift` always misses. Every in-process drift would then classify as
`driftAcrossRestart`: the column diff disappears from the halt and the marker, and `evolve` halts on additive changes,
because `haltsOnDrift` always halts on `driftAcrossRestart`. A test pins this (see Tests).

### Reading every version

`SchemaVersion.Matches(cols []ColumnIdentity) bool` replaces the hash equality in `classifyDrift` and
`skipAfterDriftMarker`. It keys on the stored hash's length, so a position from any version is read correctly:

| stored `hash` | meaning | comparison |
| --- | --- | --- |
| 16 hex characters | version 6 | equals `ShortHashColumnSet(cols)` |
| 64 hex characters | version 1 to 5, #408 encoding | equals `HashColumnSet(cols)` |
| 64 hex characters, no match | possibly pre-#408 encoding | `MatchesLegacyHash(cols, hash)`, as today |
| anything else | unknown | no match, so `classifyDrift` returns `driftAcrossRestart`, which halts under every policy |

`Matches` fails closed by construction, not by a refusal branch. It routes on length and then compares with exact
string equality only: `==` against `ShortHashColumnSet` or `HashColumnSet`, or `MatchesLegacyHash`, unchanged, which
refuses a column name holding the old separator bytes (0x1f, 0x1e) and then compares by equality. Every route that does not match returns false, and there is no prefix, case-insensitive or partial
comparison. A stored value that is not the exact hash in one of the three forms can never match. That includes the
16-character prefix of a column set's long hash stored in a 64-character slot, and a 64-character hash stored where
a 16-character one is expected. Because there is no refusal branch to remove, `Matches` carries no `// guard:`
marker; the property test below is what keeps a later change from adding a prefix comparison.

When a long hash matches, the handler replaces the entry with `{hash: short}`. The `seenShapes` lookup for an exact
diff goes through one helper that also accepts a long `prev`: it returns the seen shape whose `Matches` is true. With a
long `prev` and no match, the shape changed before this process saw it, so `driftAcrossRestart` is the right answer,
as it is today.

### The drift marker and `samePosition`

The marker's position is parsed back from its own serialized bytes (`ParseSDKPosition(rec.Position)` in
`emitDriftMarker`), so it is a copy and later changes to the live history cannot alter it. After the marker, D4 decides
nothing, so no entry is rewritten between the marker and its ack. The ack of the marker therefore carries the same
history as `driftMarkerPos`, and `samePosition` still arms. The normalization on resume runs before any record is
built, so it cannot change a position already in flight. A test covers the marker case with a long hash rewritten just
before the drift.

### Truncation

64 bits detects accidental change. The chance that one DDL produces the same 64-bit prefix is about 2^-64. Producing a
collision on purpose would take about 2^32 tries for a birthday collision between two shapes chosen together, and
about 2^64 to hit a given shape. It also needs the privilege to run DDL on the source table. A role that can do that
can already change the data the connector reads, so the truncation does not widen what that role can do. The
alternative, 128 bits, would cost 16 more bytes per table. DeVaris chose 64 bits (see "Decision already taken").

### The drift-halt message

The message names the table and both hashes. For a shape recorded before the last restart, it no longer gives the LSN
at which that shape was first seen. Within a run, and for the first run after upgrading from version 5, it still gives
it from the in-memory map. The error code, `postgres.schema_drift.halt`, does not change.

### Effect on #483

The light ack parser skips the `schema_history` value without decoding it, so a shorter value is just fewer bytes to
skip. Its scanner already accepts an entry with `hash` and no `first_seen_lsn`, and it reads `version` as a plain
number, so a version 6 position takes the light path today. No parser change is needed. The differential fuzz target
gets version 6 seeds as regression seeds, so a later parser change cannot drop the shape unnoticed. #483 shipped in
v0.23.0 and v0.23.1. Those builds write version 5 and have the light parser, whose scanner accepts the version 6 shape,
so a downgrade to them stays on the light path and halts on drift as described above.

## Predicted sizes

These are computed, not measured, from the #3448 fixture (38-character table names, LSN `1A/2B3C4D5E`). The 1-table
position is 216 bytes, of which the entry is 150, so the rest is 66 bytes. A version 6 entry for the same name is 71
bytes: 150 minus 48 for the shorter hash, minus 31 for `first_seen_lsn`. A version 6 position does not depend on the
number of shapes.

| tables | v5, 1 shape each | v5, 10 shapes each | v6 | 40,000 positions, v5 (1 shape) | 40,000 positions, v6 |
| --- | --- | --- | --- | --- | --- |
| 1 | 216 B | about 1.2 KB | 137 B | 8 MiB | 5 MiB |
| 10 | 1,566 B | about 11 KB | 776 B | 60 MiB | 30 MiB |
| 50 | 7,566 B | about 55 KB | 3,616 B | 289 MiB | 138 MiB |
| 200 | 30,066 B | about 223 KB | 14,266 B | 1,147 MiB | 544 MiB |

Each extra version 5 shape is 107 bytes. For shorter table names the version 6 entry shrinks with the name: with
15-character names such as `public.table_07` it is about 48 bytes, so about 2.5 KB at 50 tables.

The 64 MiB rule from ConduitIO/conduit#3446 allows about 1,677 bytes per position at 40,000 positions. A full backlog
stays under it up to about 22 tables with the fixture's names, or about 33 with 15-character names. Today that limit is
about 10 tables. Above it, the position-count bound alone does not keep memory under 64 MiB. The byte cap with
flush-on-wait (ConduitIO/conduit#3446 follow-up, item D) is what bounds memory for wide pipelines. This change reduces
what that cap has to hold back.

## Alternatives

1. **A new compact key, `schema_hashes: {table: "hash16"}`.** About 60 bytes per table with the fixture's names, so
   about 3.1 KB at 50 tables. It lost because an older build reading it finds no `schema_history`, takes the
   `!hadHistory` branch of `classifyDrift` (`driftInitial`), and records the first shape it sees as the baseline. A
   downgrade would then silently miss any drift that happened while the connector was down. That is fail-open, and
   the postmortem rule forbids it. Writing both keys during a deprecation window would cost more bytes than it saves.
2. **An index-keyed array aligned with the configured table list.** About 19 bytes per table. DeVaris rejected it
   because adding a table to `tables` would force a rebuild of the history.
3. **Move the history out of the position.** The options are a sidecar table in the source database, a logical
   message in the WAL, or a second state store in Conduit.
   - A sidecar table needs write access on the source, which many deployments do not grant.
   - A WAL message written before `confirmed_flush_lsn` is not replayed on restart, so the history would be lost.
   - Conduit gives a plugin no durable state other than its position.
   - Every one of these breaks invariant 5, because the history would no longer commit atomically with the position.
4. **Keep the format and only drop the older versions.** This keeps the 64-character hash and `first_seen_lsn` and
   stays fully compatible with older builds, which would not halt. It only removes the growth from extra shapes. With
   one shape per table it saves nothing: at 50 tables it is the same 7,566 bytes as today. It lost on size. Not taken
   (DeVaris, 2026-11-30).
5. **Keep the long hash, drop `first_seen_lsn` and the older versions.** About 119 bytes per table with the fixture's
   names, so about 6.0 KB at 50 tables. A version 5 build reads it without halting; its backfill writes the LSN back,
   which is harmless. It lost because the hash is most of the entry. Not taken (DeVaris, 2026-11-30). It would have
   been compatible, and about 20 percent smaller than today instead of about 52 percent.
6. **Base64 instead of hex for the short hash.** That saves 5 bytes per table. It lost because hex matches every other
   hash in the format, and because an older build would still halt either way.

## Failure modes

| case | what happens | why it is safe |
| --- | --- | --- |
| Upgrade: a version 5 position, same shapes | Normalized on resume to one long entry per table, LSN moved to memory. At each table's first decision, the long hash compares equal through `HashColumnSet` and is replaced short. No drift is reported. | The comparison is the same one version 5 runs. The upgrade test covers it. |
| Upgrade: version 5 position, DDL while down | Long hash does not match, `MatchesLegacyHash` does not match, no seen shape matches, so `driftAcrossRestart`, which halts under every policy. The message still has the first-seen LSN from memory. | Same behaviour as version 5. The upgrade test covers it. |
| Upgrade: a pre-#408 legacy hash | `MatchesLegacyHash` verifies it, then the entry is replaced short. | Unchanged legacy path. |
| Upgrade: a table with no DML in this run | Trimmed to its last long entry on resume, without its LSN. It stays long until the table's shape is seen again. | Only the last entry is ever read; `Matches` reads the long form. |
| In-process drift with short hashes | `seenShapes` is keyed by the short hash, so the lookup finds the previous shape and the diff is exact. `evolve` accepts additive changes. | One hash form in the handler. A test pins `evolve` on an additive change. |
| Downgrade: version 6 position read by a version 5 build, any policy | The 16-character hash never equals a 64-character hash, fails `MatchesLegacyHash`, and is not in `seenShapes`. Each table reads as `driftAcrossRestart` at its first insert, update or delete after the downgrade, even with no DDL, and `haltsOnDrift` halts on that kind under every policy, `evolve` included. The connector stops with `postgres.schema_drift.halt`. D4 stops at the first marker, so it is one halt and one approving restart per table that gets a DML: up to N restarts for N tables. | Fails closed. The operator approves with a restart per table (the escape hatch in `20260829-dbz3-b1-schema-drift-escape-hatch.md`), or upgrades again. The runbook (`docs/operations/postgres-schema-drift-halt.md`, added by the implementation PR) and the release notes say this before the release. Each approval writes a full hash, so the cycles end. |
| Downgrade: version 5 backfill | After an approval, the version 5 build's backfill writes `first_seen_lsn` again. | Harmless: an upgrade later normalizes it away. |
| A 16-character hash collides for a real shape change | The drift is missed for that table. | Probability about 2^-64 per DDL. A deliberate collision needs DDL rights on the source (see Truncation). |
| Crash mid-rewrite or mid-normalization | Both happen in memory and reach disk only with the next position. A crash before that position persists leaves the old position, which reads the same way. | No new write path. Invariants 2 and 5 hold. |
| Marker ack after a rewrite | The marker position is a parsed copy and nothing is decided after it, so its ack carries the same history. `samePosition` arms. | Test covers it. |
| A table dropped from `tables` | Its entry stays in the history, as it does today. | Unchanged. Pruning dropped tables is a separate change. |
| #483's light parser meets a version 6 position | Accepted on the light path; the scanner already allows `hash` without `first_seen_lsn`. | The version 6 fuzz seeds keep it that way. |

## Upgrade and rollback

- **Upgrade.** No operator action. A version 6 build reads versions 0 to 6, normalizes the history on resume, and
  replaces each table's entry with the short form the first time it sees that table's shape again.
- **Rollback to a version 5 build.** Under every drift policy, each table halts once at its first insert, update or
  delete, even with no DDL, with a coded error. The message says the table changed while the connector was not
  running; after a downgrade that message is expected, and the runbook says so. The operator restarts to approve,
  once per table, or upgrades back. With many active tables this is many restarts. This is deliberate: the alternative
  is a build that silently stops detecting drift
  across that restart. The release notes and the runbook (`docs/operations/postgres-schema-drift-halt.md`, added by
  the implementation PR) state it, with the per-table count. DeVaris accepted this cost; alternatives 4 and 5 are not
  taken.
- **Deprecation.** Reading 64-character hashes and the normalization on resume stay for at least two minor versions
  after the first release that writes version 6, per the repo's policy. They are then removed together with the
  pre-#408 legacy path, whose removal is already scheduled the same way.

## Observability

- ConduitIO/conduit's `conduit_source_position_bytes_max` gauge (#3448) shows the drop per pipeline.
- A debug log when a table's hash is replaced from long to short, once per table per run, and one on resume with the
  number of entries trimmed.
- The drift-halt message and code are unchanged, except that the first-seen LSN of a shape recorded before the last
  restart is no longer given.

## Tests

Written first, each shown to fail without the change:

- **Format.** A version 6 `ToSDKPosition` of an N-table history has exactly one entry per table, a 16-character hash
  and no `first_seen_lsn`. Its size is pinned at 1, 10, 50 and 200 tables, with the #3448 fixture's names.
- **No backfill.** A handler resumed from a version 6 position, then fed a `RelationMessage` and inserts, updates and
  deletes on each table, writes positions with no `first_seen_lsn`. The same with a version 5 position as input.
- **Normalization.** A version 5 position with 10 shapes per table, resumed, yields one entry per table on the first
  position, that entry is the last one, and no entry keeps a `first_seen_lsn`, including for a table that gets no
  change in the run. The caller's `StartPosition` is unchanged afterwards.
- **One hash form.** Under `evolve`, an additive column change seen in-process is accepted, and under `halt` the
  marker metadata carries the column diff. Both fail if `seenShapes` is keyed by the long hash.
- **`SchemaVersion.Matches` property** (`rapid`). For arbitrary column sets and each stored form (16-character,
  64-character, legacy, garbage), it returns true exactly when the stored hash is that column set's hash in that form.
  It never returns true for garbage. The garbage generator includes `""`, every truncated prefix of the column set's
  real short and long hashes, the long hash with its first 16 characters replaced, upper-case hex, and another
  column set's hashes, so a prefix or case-folding comparison fails it.
- **Marker.** A drift decided right after a long-to-short replacement emits a marker whose ack arms the halt.
- **Upgrade test.** Positions written by the last version 5 release are resumed by the version 6 build:
  - with no DDL: no drift, and the next position is version 6;
  - with DDL while down: drift detected and the connector halts (under every policy), and the message gives the
    previous shape's exact first-seen LSN, not the new shape's;
  - with a `0/0` first-seen LSN in the input: the message omits the LSN clause;
  - with the shape reverted while down to an older entry of the history (stored `[A, B]`, live shape `A`): drift
    detected, under `halt` and `evolve`. It pins that normalization keeps the last entry;
  - with a pre-#408 legacy hash: no false drift.
- **Halt message after a version 6 resume.** The first-seen LSN is empty and the message omits the LSN clause.
- **Downgrade test.** A version 6 position resumed by the last version 5 release stops with
  `postgres.schema_drift.halt` at each table's first insert, with no DDL, under `halt` and under `evolve`. It is not
  silently accepted.
  With two tables, it takes two approving restarts to resume. It runs a version 6 position (`test/downgrade/`) on a
  checkout of the `v0.23.1` tag: `make test-downgrade`, and the `downgrade` job in `test.yml`.
- **#483 (regression, not fail-first).** The differential fuzz target `FuzzParseAckPosition` gets version 6 seeds, and
  a unit test asserts a version 6 position parses on the light path. Both pass on `main` today; they exist so a later
  parser change cannot drop the shape.
- **ConduitIO/conduit `TestSource_AckBacklogPostgresPositionGrowth`.** It builds entries by hand in the version 5
  shape and asserts only growth today. It changes to build version 6 entries and to pin the version 6 sizes. It still
  asserts growth with the table count, because the history is still per table.
- **guardmut.** The new code adds no `// guard:` marker. A marker is for a refusal whose removal lets a record
  through, and guardmut can only turn an `if` condition into `false && (...)` or skip a call
  (`tools/guardmut`, `docs/guard-markers.md`). None of the new code is a refusal of that kind:
  - `Matches` routes on length and compares by exact equality, so every route that does not match returns false. A
    mutant can only make it stricter, which halts. The property test pins it.
  - The resume trim is a wrong-value risk, not a missing refusal: removing it leaves the full history, which
    `classifyDrift` still reads correctly (it uses the last entry). The risk is keeping the wrong entry, which the
    revert-while-down upgrade test catches.
  - Clearing `FirstSeenLSN` is a size property. The Normalization test checks it.

  The follow-up the design review asked for is marked: `MatchesLegacyHash`'s refusal of names that hold an old separator
  byte (`position-legacy-hash-refuses-separator-names`). It sits in `source/position`, so the implementation PR adds that
  directory to `make guardmut`'s `-dirs` and the name to `.github/guardmut-guards.txt`.
  The existing guard `logrepl-ack-parses-history-for-pending-marker` (#483) keeps its marker and named test, and
  stays killed by guardmut.

## Acceptance gate

- The benchi multi-table arms (ConduitIO/conduit#3449: `conduit-50t`, `conduit-kafka-50t` and their twins) are run at
  this change's connector against the previous release, at least 3 rounds, at the same rate. They report throughput and
  Conduit container memory, and the A/A spread is within the harness's admissibility rule.
- Position size is measured after every table has had a change, or from a fresh start. After an upgrade, a table with
  no DML keeps its long entry (119 B against 71 B with the fixture's names) until it is seen again.
- The measured position size at 50 tables replaces the predicted figure in this doc and in ConduitIO/conduit's
  `docs/operations/source-ack-backlog.md`.

## Open questions

None. The three questions this doc raised (hash length, the downgrade halt, pruning dropped tables) are decided under
"Decision already taken".

## Related

- #482: the issue.
- #483: the light ack parser, which this format must stay compatible with.
- ConduitIO/conduit#3446 / #3448: the bounded source ack backlog, and its amendment on Postgres position size.
- ConduitIO/conduit#3449: the multi-table benchi arms.
- `20260724-dbz3-postgres-cdc-parity.md`: the position compatibility contract.
- `20260829-dbz3-b1-schema-drift-escape-hatch.md`: what an operator does after a drift halt.
- #408: the injective hash encoding, and the legacy-hash path.
