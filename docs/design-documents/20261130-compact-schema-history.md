# Keep one short hash per table in the position's schema history

## Summary

Every CDC position carries `SchemaHistory`: up to 10 shapes per table, and each shape is a 64-character SHA-256 hex
hash plus the LSN where it was first seen. Positions are written on every record, so position size grows with the
number of tables and with the number of DDL changes (#482).

Restart drift detection reads only the latest hash of each table. This change keeps exactly that, in a shorter form.

- Each table keeps one entry, not ten.
- The hash is cut to its first 16 hex characters (64 bits).
- `first_seen_lsn` is no longer written.

The JSON key and the shape stay the same (`schema_history: {table: [{hash}]}`). A position written by this change
therefore makes an older build halt on drift when it is downgraded, instead of silently losing drift detection.

Predicted effect at 50 tables: about 2.6 KB per position instead of 7.6 KB. With 10 shapes per table it is about
2.6 KB instead of about 55 KB. These are predictions, computed below; the gate measures them.

Risk tier: **Tier 1.** This is a serialized-format change on the data path.

## Context

### What the history is for

`SchemaHistory` exists so schema drift stays detectable across a restart (DBZ-3 Area 2 step 2,
`source/position/schemahistory.go`). Without it, the in-memory relation cache starts empty after a restart. A DDL
applied while the connector was down would then be accepted without comparison.

### What the code reads

On `main` (after #479), the history is read in two places, and both read only the latest version of one table:

- `classifyDrift` (`source/logrepl/handler.go`, around line 1287) calls `LastSchemaVersion(key)`. It compares
  `prev.ColumnSetHash` against `HashColumnSet` of the incoming `RelationMessage`, and falls back to
  `MatchesLegacyHash` for hashes written before #408.
- `skipAfterDriftMarker` (`handler.go`, around line 1180) calls `LastSchemaVersion(key)` and compares hashes the same
  way.

`RecordSchemaVersion` appends a version and prunes to `DefaultSchemaHistoryVersions` (10). `ReplaceLastSchemaHash`
and `SetFirstSeenLSN` rewrite the last entry. Nothing reads entries other than the last. `FirstSeenLSN` appears only
in the drift-halt message, to help an operator connect the drift to their own DDL.

### What it costs

Measured in ConduitIO/conduit#3448 (`TestSource_AckBacklogPostgresPositionGrowth`), with one shape per table:

| tables | bytes per position |
| --- | --- |
| 1 | 216 |
| 10 | 1,566 |
| 50 | 7,566 |
| 200 | 30,066 |

That is about 150 bytes per table, and most of it is the 64-character hash. The 50-table smoke run of the new benchi
arm (ConduitIO/conduit#3449) saw a 6,908-byte position.

Conduit's bounded ack backlog (ConduitIO/conduit#3446) holds up to 40,000 positions. At 50 tables that is 289 MiB. At
50 tables with 10 shapes each, it is about 2.2 GB. Each ack also has to scan the whole position.
conduit-connector-postgres#483 removes the decode cost, but the scan is still linear in the bytes.

### Decision already taken

DeVaris decided on 2026-11-30:

- #482 is the next Tier 1 item on the ack path.
- It is not done without the multi-table benchi arm showing throughput and memory before and after.
- The hashes stay keyed by table name. An index into the configured table list was rejected, because adding a table to
  `tables` would then force a rebuild.
- A less informative drift-halt message after a restart is acceptable.

## Constraints

- **Invariant 2.** Positions stay monotonic and crash-safe. Resume behaviour is unchanged.
- **Invariant 5.** The history stays in the position, so it is written atomically with the position. No second store
  is added.
- **Invariant 6.** Drift that happens across a restart must still be detected. A real shape change must never read as
  "no change".
- **Compatibility contract** (`source/position/position.go`, `CurrentPositionVersion`). The format is additive, and a
  newer position is read rather than rejected. Code keys on the presence of a field, not on the version number.
- **2026-10 postmortem rule.** A downgrade must not silently turn drift detection off. It fails closed or it is
  harmless.
- **#483.** The light ack parser accepts only the exact shape `ToSDKPosition` writes, and falls back to the full parse
  otherwise. A new shape must not move every ack onto the slow path.

## Decision

### The format (position version 6)

`schema_history` keeps its key and its type (`map[string][]SchemaVersion`). A version 6 writer:

1. Keeps **at most one** `SchemaVersion` per table. `RecordSchemaVersion` replaces the last entry instead of appending.
   `DefaultSchemaHistoryVersions` is removed.
2. Writes `hash` as the **first 16 hex characters** of `HashColumnSet`'s SHA-256 (`ShortHashColumnSet`). The hash
   input, the canonical order and the injective encoding from #408 are unchanged. Only the stored form is shorter.
3. Does not write `first_seen_lsn`. The field stays readable.

A version 6 position for one table looks like this:

```json
"schema_history":{"public.orders":[{"hash":"3f9a0c1d2b4e5f60"}]}
```

`CurrentPositionVersion` becomes 6. The version history comment in `position.go` gets a line for it.

### Reading every version

One method, `SchemaVersion.Matches(cols []ColumnIdentity) bool`, replaces the two hash comparisons in `handler.go`.
It keys on the stored hash's length, so a position from any version is read correctly:

| stored `hash` | meaning | comparison |
| --- | --- | --- |
| 16 hex characters | version 6 | equals `ShortHashColumnSet(cols)` |
| 64 hex characters | version 1 to 5, #408 encoding | equals `HashColumnSet(cols)` |
| 64 hex characters, no match | possibly pre-#408 encoding | `MatchesLegacyHash(cols, hash)`, as today |
| anything else | unknown | no match, so the table reads as drifted and the configured policy applies |

When a 64-character hash matches, the handler rewrites it to the short form in place (as `ReplaceLastSchemaHash` does
for legacy hashes today). The next position written is therefore version 6. A position that has entries for several
versions keeps only its last entry when it is rewritten.

### Truncation

64 bits detects accidental change. The chance that one DDL produces the same 64-bit prefix is about 2^-64. Producing a
collision on purpose would take about 2^32 tries for a birthday collision between two shapes chosen together, and
about 2^64 to hit a given shape. It also needs the privilege to run DDL on the source table. A role that can do that
can already change the data the connector reads, so the truncation does not widen what that role can do. The
alternative, 128 bits, is an open question below. It would cost 16 more bytes per table.

### The drift-halt message

The message names the table and the incoming shape. For a shape recorded in an earlier run, it no longer gives the
LSN at which that shape was first seen. Within a run, the handler keeps the first-seen LSN in memory (not in the
position) and still reports it. The halt's error code, `postgres.schema_drift.halt`, does not change.

### Effect on #483

The light ack parser skips the `schema_history` value without decoding it, so a shorter value is just fewer bytes to
skip. The shape-check allowlist in `ParseAckPosition` must accept `hash` without `first_seen_lsn`, and the
differential fuzz target gets version 6 seeds. This is part of the implementation PR.

## Predicted sizes

These are computed, not measured. The base is the measured 1-table position (216 bytes) minus one version 5 entry
(about 150 bytes), so about 66 bytes. A version 6 entry for a 15-character table name such as `public.table_07` is
about 50 bytes.

| tables | v5, 1 shape each | v6 | v5, 10 shapes each | 40,000 positions, v5 (1 shape) | 40,000 positions, v6 |
| --- | --- | --- | --- | --- | --- |
| 1 | 216 B | 116 B | about 1.4 KB | 8 MiB | 4 MiB |
| 10 | 1,566 B | 566 B | about 14 KB | 60 MiB | 22 MiB |
| 50 | 7,566 B | 2,566 B | about 55 KB | 289 MiB | 98 MiB |
| 200 | 30,066 B | 10,066 B | about 220 KB | 1,147 MiB | 384 MiB |

A full 40,000-position backlog stays under the 64 MiB rule from ConduitIO/conduit#3446 up to about 32 tables. Today
that limit is about 10. Above it, the position-count bound alone does not keep memory under 64 MiB. The byte cap with
flush-on-wait (ConduitIO/conduit#3446 follow-up, item D) is what bounds memory for wide pipelines. This change reduces
what that cap has to hold back.

## Alternatives

1. **A new compact key, `schema_hashes: {table: "hash16"}`.** This is the smallest: about 38 bytes per table, so about
   2.0 KB at 50 tables. It lost because an older build reading it finds no `schema_history`, takes the `!hadHistory`
   branch of `classifyDrift`, and records the first shape it sees as the baseline. A downgrade would then silently
   miss any drift that happened while the connector was down. That is fail-open, and the postmortem rule forbids it.
   Writing both keys during a deprecation window would cost more bytes than it saves.
2. **An index-keyed array aligned with the configured table list.** About 16 bytes per table. DeVaris rejected it
   because adding a table to `tables` would force a rebuild of the history.
3. **Move the history out of the position.** The options are a sidecar table in the source database, a logical
   message in the WAL, or a second state store in Conduit.
   - A sidecar table needs write access on the source, which many deployments do not grant.
   - A WAL message written before `confirmed_flush_lsn` is not replayed on restart, so the history would be lost.
   - Conduit gives a plugin no durable state other than its position.
   - Every one of these breaks invariant 5, because the history would no longer commit atomically with the position.
4. **Keep the format and only drop the older versions.** That keeps the 64-character hash and `first_seen_lsn`, about
   130 bytes per table. It removes the 10-shape blow-up and stays fully compatible with older builds, which would not
   even halt. It lost on size: at 50 tables it is still about 6.6 KB. It is the fallback if the truncation is
   rejected.
5. **Base64 instead of hex for the short hash.** That saves 5 bytes per table. It lost because hex matches every other
   hash in the format, and because an older build would still halt either way.

## Failure modes

| case | what happens | why it is safe |
| --- | --- | --- |
| Upgrade: a version 5 position, same shapes | The 64-character hashes compare equal through `HashColumnSet` and are rewritten short. No drift is reported. | The comparison is the same one version 5 runs. The upgrade test covers it. |
| Upgrade: version 5 position, DDL while down | A 64-character hash does not match, `MatchesLegacyHash` does not match, and the configured drift policy applies. | Same behaviour as version 5. The upgrade test covers it. |
| Upgrade: a pre-#408 legacy hash | `MatchesLegacyHash` verifies it, then it is rewritten short. | Unchanged legacy path. |
| Downgrade: version 6 position read by a version 5 build | The 16-character hash never equals a 64-character hash. Every table reads as drifted at its first `RelationMessage`, and the configured policy applies. With `halt` (the default), the connector stops with `postgres.schema_drift.halt`. | Fails closed. The operator uses the documented drift escape hatch (`20260829-dbz3-b1-schema-drift-escape-hatch.md`) or upgrades again. The runbook entry says this before the release. |
| Downgrade with policy `evolve` | The version 5 build treats each table as evolved once and records a full hash. | No data changes; drift events are emitted once per table. The release notes say so. |
| A 16-character hash collides for a real shape change | The drift is missed for that table. | Probability about 2^-64 per DDL. A deliberate collision needs DDL rights on the source (see Truncation). |
| Crash mid-rewrite | The rewrite happens in memory on the next position. A crash before that position persists leaves the old position, which reads the same way. | No new write path. Invariants 2 and 5 hold. |
| A table dropped from `tables` | Its entry stays in the history, as it does today. | Unchanged. Pruning dropped tables is a separate change. |
| #483's light parser meets a version 6 position | It is accepted by the updated allowlist. Without the update, it falls back to the full parse, which is correct but slower. | The differential fuzz covers both paths. |

## Upgrade and rollback

- **Upgrade.** No operator action. A version 6 build reads versions 0 to 6, and rewrites each table's entry on the
  first position after it sees that table's shape again.
- **Rollback to a version 5 build.** The first `RelationMessage` of each table reads as drift. With `halt`, the
  pipeline stops with a coded error. The operator then uses the escape hatch once per table, or upgrades back. This is
  deliberate: the alternative is a build that silently stops detecting drift across that restart. The release notes and
  the runbook state it.
- **Deprecation.** Reading 64-character hashes stays for at least two minor versions after the first release that
  writes version 6, per the repo's policy. It is then removed together with the pre-#408 legacy path, whose removal is
  already scheduled the same way.

## Observability

- ConduitIO/conduit's `conduit_source_position_bytes_max` gauge (#3448) shows the drop per pipeline.
- A debug log when a table's hash is rewritten from long to short, once per table per run.
- The drift-halt message and code are unchanged, except that the first-seen LSN of a shape recorded in an earlier run
  is no longer given.

## Tests

Written first, each shown to fail without the change:

- **Format.** A version 6 `ToSDKPosition` of an N-table history has exactly one entry per table, a 16-character hash
  and no `first_seen_lsn`. Its size is pinned at 1, 10, 50 and 200 tables.
- **`SchemaVersion.Matches` property** (`rapid`). For arbitrary column sets and each stored form (16-character,
  64-character, legacy, garbage), it returns true exactly when the stored hash is that column set's hash in that form.
  It never returns true for garbage.
- **Upgrade test.** Positions written by the last version 5 release are resumed by the version 6 build:
  - with no DDL: no drift, and the next position is version 6;
  - with DDL while down: drift detected, and the policy applies;
  - with a pre-#408 legacy hash: no false drift.
- **Downgrade test.** A version 6 position resumed by the last version 5 release with policy `halt` stops with
  `postgres.schema_drift.halt` on the first `RelationMessage`. It is not silently accepted.
- **#483.** The differential fuzz target `FuzzParseAckPosition` gets version 6 seeds, and the allowlist accepts the
  version 6 shape.
- **ConduitIO/conduit `TestSource_AckBacklogPostgresPositionGrowth`.** Its byte expectations are updated to the
  version 6 sizes. It still asserts growth with the table count, because the history is still per table.
- **guardmut.** The comparison in `SchemaVersion.Matches` that routes 16-character hashes carries a `// guard:` marker,
  and the property test kills its removal.

## Acceptance gate

- The benchi multi-table arms (ConduitIO/conduit#3449: `conduit-50t`, `conduit-kafka-50t` and their twins) are run at
  this change's connector against the previous release, at least 3 rounds, at the same rate. They report throughput and
  Conduit container memory, and the A/A spread is within the harness's admissibility rule.
- The measured position size at 50 tables replaces the predicted figure in this doc and in ConduitIO/conduit's
  `docs/operations/source-ack-backlog.md`.

## Open questions for DeVaris

1. **Hash length.** 64 bits (proposed) or 128 bits? 128 bits costs 16 bytes per table: about 3.4 KB at 50 tables
   instead of 2.6 KB.
2. **Downgrade behaviour.** Is a drift halt on every table after a downgrade acceptable, given a documented escape
   hatch? The other choice is alternative 4: fully compatible, with no downgrade halt, but about 6.6 KB at 50 tables.
3. **Pruning dropped tables.** Should entries for tables no longer in `tables` be pruned in the same change, or in a
   separate one? Pruning needs its own drift argument for a table that is removed and then added back.

## Related

- #482: the issue.
- #483: the light ack parser, which this format must stay compatible with.
- ConduitIO/conduit#3446 / #3448: the bounded source ack backlog, and its amendment on Postgres position size.
- ConduitIO/conduit#3449: the multi-table benchi arms.
- `20260724-dbz3-postgres-cdc-parity.md`: the position compatibility contract.
- `20260829-dbz3-b1-schema-drift-escape-hatch.md`: what an operator does after a drift halt.
- #408: the injective hash encoding, and the legacy-hash path.
