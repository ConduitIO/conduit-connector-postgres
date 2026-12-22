# Source: never take over or drop a replication slot it cannot prove it owns

## Summary

Every Postgres source defaults to the slot `conduitslot` and the publication `conduitpub`
(`source/config.go`). Two sources on one database that keep the defaults share one slot.
Before this change:

- a fresh start (no saved position) took over any existing slot of the configured name,
  so a second source consumed the first one's changes while the first was stopped;
- deleting a source (`LifecycleOnDeleted` with `logrepl.autoCleanup: true`, the default)
  ran `pg_terminate_backend` on whoever held the slot, dropped the slot and dropped the
  publication, whoever they belonged to. Deleting the second source killed the first
  one's stream and removed its slot and every change it had not delivered (#557).

This change makes ownership explicit and fails closed (Tier 1, invariant 3):

1. **Owner marks in the slot.** Every slot identity beacon (`20261021-slot-identity.md`)
   now also carries, after its MAC, the slot name and an owner tag:
   `;s=<slot>;o=<tag>`, `tag = hex(SHA-256("conduit.postgres.slot_owner/v1" ‖ connector ID ‖ slot))[:32]`.
   The connector ID is the Conduit connector ID the SDK puts on every call's context. One
   more beacon, the **owner mark**, is written when a stream stops, so a stopped slot
   always decodes one. The **owner of a slot is the owner tag of the last beacon it still
   decodes**.
2. **Fresh start.** With no saved position and no Debezium import, an existing slot is
   used only if its owner is this connector. Otherwise the start is refused with
   `postgres.source.slot_owned_elsewhere` (path `logrepl.slotName`), whether the slot is
   streamed from or idle. The fix names the slot and says to set a unique
   `logrepl.slotName` and `logrepl.publicationName`. The explicit opt-in is
   `logrepl.allowSlotTakeover` (default `false`), logged as `SLOT TAKEOVER ACCEPTED` with
   `postgres.source.slot_takeover_accepted`. A slot that did not exist at the check and
   exists at `CREATE_REPLICATION_SLOT` is refused the same way (it was not this start's).
3. **Delete.** `logrepl.Cleanup` drops the slot only if its owner is the deleted connector,
   and never terminates a backend: a slot still streamed from after a 10-second wait is
   kept. The publication is dropped only if its comment carries the deleted connector's
   tag (written by the connector when it created it, in the same transaction) **and** no
   logical slot remains in the database. Anything kept is logged with
   `postgres.cleanup.slot_kept` or `postgres.cleanup.publication_kept`, the reason, and the
   statement that drops it by hand. The delete itself succeeds.
4. **Saved positions.** A source with a saved position does not go through the fresh-start
   check: its position is the evidence, and the slot identity check (#442) proves the slot
   is the position's when it decodes the position's beacon. The identity check also accepts
   a slot that has not moved past the position (covered), which another source's slot can
   be after `logrepl.slotName` was changed to its name (review F3 on #558). So a resume on
   a slot the identity check did not prove by beacon reads the slot's owner marks
   (`checkResumeOwner`, `internal.ResumeOwner`) and refuses a slot whose owner is another
   connector's, unless `logrepl.allowSlotTakeover`. A slot with no owner mark (last used
   before v0.28.5) is accepted, so an upgraded pipeline on `conduitslot` keeps running with
   no opt-in. The read stops as soon as the first owner mark after `confirmed_flush_lsn` is
   this connector's, which for its own slot is the mark written when it last stopped;
   otherwise it reads to the end of the WAL in rounds, like the identity check, and the last
   mark decides. A read that fails or times out refuses the start
   (`postgres.source.slot_identity_check_failed`).
5. **Defaults are unchanged.** See "Alternatives", D.

Roadmap: Phase 0 data-integrity floor (invariant 3). Lands as v0.28.5.

## Context

- `source/config.go`: `logrepl.slotName` default `conduitslot`, `logrepl.publicationName`
  default `conduitpub`, `logrepl.autoCleanup` default `true`.
- v0.28.4 `source.go` `LifecycleOnDeleted` → `logrepl.Cleanup` (`cleaner.go`):
  `pg_terminate_backend(active_pid)` on the slot, wait for it to go inactive, drop the
  slot, drop the publication.
- v0.28.4 `source/logrepl/internal/subscription.go` `newSubscription`: a fresh start issues
  `CREATE_REPLICATION_SLOT`, and on a duplicate error logs "already exists" and uses the
  slot. `resolveSlotIdentity` gives it a new identity.
- What a delete has: Conduit calls `LifecycleOnDeleted` with the config the connector last
  started with, and the SDK puts the connector ID on the context
  (`sdk.ConnectorIDFromContext`, set from the plugin config in every adapter call,
  conduit-connector-sdk v0.18.5 `source.go:524`). **The position is not available at
  delete.** Whatever proves ownership at delete must be in the database.
- Conduit-side refusal of a duplicate slot at create time is tracked in ConduitIO/conduit#3822.
  It sees one Conduit instance only, so it complements this change and does not replace it.

## Research

Measured against the test stack's `bitnamilegacy/postgresql-repmgr:17.5.0`
(`PostgreSQL 17.5 on aarch64-unknown-linux-gnu`), unless noted.

**R1. A slot has nothing to hang an owner on.** `COMMENT ON REPLICATION SLOT` does not
exist and `pg_replication_slots` has no per-incarnation identity (13 to 18,
`20261021-slot-identity.md` F1, F4).

**R2. A publication comment needs the publication's owner.**
`COMMENT ON PUBLICATION pg557_pub IS '...'` as its owner: `COMMENT`; read back with
`obj_description(oid, 'pg_publication')`. As another role (`meroxauser`):
`ERROR: must be owner of publication pg557_pub`. So the connector can tag a publication
only when it created it, which is also when it may drop it.

**R3. A beacon is decoded only by a slot that existed when it was written**, and only a
run that holds the slot writes one into it (`Beacons.checkHeld`, slot identity design,
"Why the guard is enough"). A slot recreated by anyone else decodes none of the old
owner's beacons. So an owner mark found in the slot proves ownership of **this
incarnation** of the slot, which a record kept anywhere else (a publication comment, a
table) cannot.

**R4. Acked records move `confirmed_flush_lsn` past the last beacon.** Beacons are
requested only while every emitted record is acked, and acks advance the flush position
without one. Measured: a stop right after acking 199 records leaves a slot whose decodable
range holds no beacon; `TestSlotOwner_DeleteAfterBusyStop_DropsOwnSlot` keeps the slot
(fails) when the stop-time owner mark is removed, three runs out of three. With the mark
(written while the stream still holds the slot, before the final status update) the slot
decodes it and the delete drops the slot.

**R5. The v3 beacon parser skips unknown fields.** `verifyBeacon` (v0.28.4 and this tree)
splits on `;` and ignores keys it does not know, and the MAC covers only `slot`, `n`, `l`,
`r`. A beacon with `;s=<slot>;o=<tag>` appended verifies under the v3 rules
(`TestBeaconOwnerFields_StillVerify`). A rollback to v0.28.4 therefore still proves its
slot by the beacons this version wrote.

**R6. A slot of another database.** Slot names are cluster-wide. Peeking a slot created in
another database fails with `ERROR: replication slot "conduitslot" was not created in this
database` (seen while developing this change, when a test left `conduitslot` in its own
database). The connector reads `pg_replication_slots.database` and treats such a slot as
another source's, without peeking.

**R7. Peeking requires the slot to be inactive** and the publication to exist (pgoutput
loads publications at the first change it decodes). With `pg_recvlogical` streaming from a
slot, `pg_logical_slot_peek_binary_changes` on it fails with
`ERROR: 55006: replication slot "p557_probe" is active for PID 62995`
(`ReplicationSlotAcquire, slot.c:604`); `internal.FindSlotOwner` maps 55006 to
`ErrSlotActive`. Both failures are treated as "cannot prove": refused at a fresh start,
kept at delete.

## Constraints

- No false "owned" verdict: a delete must never drop another source's slot or a slot that
  was replaced under the same name (invariant 3). A wrong "not owned" verdict is an outage
  at worst (refused start) or a kept slot (WAL retained, logged with the drop statement).
- Existing pipelines keep working after the upgrade with no opt-in.
- No new privileges, no new database objects, nothing that exposes a connector or pipeline
  name in the database (the tag is a hash).
- Downgrade to v0.28.4 keeps working (R5).

## Alternatives

**A. Store the slot's creation identity in the position** (the slot name and
`catalog_xmin`/`restart_lsn` at creation). Rejected: the delete has no position, so it
cannot prove anything at the point where the slot is dropped. It also adds nothing at a
resume: the slot identity (#442) already proves a slot is the position's.

**B. A registry in a publication comment** (`slot → connector`), written at create.
Rejected as the slot evidence: it needs the publication's owner (R2), so a source on a
publication created by an administrator could never prove its slot; and it is not bound
to the slot's incarnation (R3): if the slot is dropped and recreated by another client,
the stale entry still names the old connector, whose delete would drop the new slot. It
also needs a read-modify-write of one comment by every source on a shared publication.
Kept for the publication itself, where both problems are absent: the connector may drop
only a publication it created, which is exactly when it owns it.

**C. A table of owners** (`conduit_slot_owners`). Rejected: needs `CREATE` on a schema
(revoked from `PUBLIC` on 15+), adds a database object the user did not ask for, and is
not bound to the slot's incarnation either.

**D. Derive the default slot name from the connector ID for new connectors.** Rejected for
this change. The defaults are applied when the config is parsed, so an old connector with
no `logrepl.slotName` and a new one are indistinguishable at `Open` without the position,
and at delete there is no position at all: an upgraded connector's delete would derive the
new name, find nothing, and keep `conduitslot` forever. Making it upgrade-safe needs the
engine to persist the chosen name (conduit#3822 territory). It also proves nothing (R3):
it lowers the chance of a collision, while the owner marks decide.

**E. Keep terminating the holder at delete when it is "probably ours"** (by
`application_name`). Rejected: the replication connection's `application_name` is the
user's to set and is shared by every source on the default, so it cannot tell two sources
apart. Waiting for a stopping walsender to let go and keeping the slot otherwise is
correct for every holder.

## Decision

### 1. Owner tag

`internal.OwnerTag(connectorID, slot)`. Empty for an empty connector ID (a host that does
not pass one): nothing is tagged, nothing can be proven, a fresh start on an existing slot
is refused and a delete keeps the slot.

### 2. Owner marks

- `Beacons.SetOwner` gives every beacon of the run the fields `;s=<slot>;o=<tag>` after the
  MAC (R5). The stamp written at every start is the first mark.
- `Subscription.doneReplication` writes one more beacon, the owner mark
  (`Beacons.EmitOwnerMark`), only for a stream that passed every start check
  (`replicating`), before the final standby status update, bounded by 5 seconds. It
  certifies only what an earlier beacon of the run did (the last received `r`, or the
  stamp's), so it vouches for nothing new under the slot identity rules. Its failure is
  logged; the cost is a kept slot at delete.

  Why it cannot widen what the identity check accepts (open item 3 of review round 1):
  the check accepts a slot at `confirmed_flush_lsn` C only if the slot decodes a beacon
  with this identity's MAC and `r >= C` (`verifyBeacon`). The mark carries
  `r_m = max(cap, preStreamLimit)`, capped at its own insert position. Each of the two is
  the `r` of an earlier beacon B0 of the same run, identity and slot: `preStreamLimit` is
  the stamp's, which every start writes before streaming (or the start fails, or
  `VerifyHeld` writes it once the stream holds the slot), and `cap` is the `r` of a beacon
  the stream already delivered back. B0 was written while the run held the slot (Emit's
  guard), so the slot decodes every transaction that commits after its own
  `confirmed_flush_lsn`; B0 commits after its insert position `l0 >= r0`. For any C the
  mark vouches for, `C <= r_m = r0 <= l0 < commit(B0)`, so the slot still decodes B0, which
  vouches for C already. The set of accepted C is therefore the same with or without the
  mark. If the stamp was deferred to `VerifyHeld` and failed there, the mark goes only into
  the slot this run's walsender holds (`checkHeld` by PID and `backend_start`); a slot
  that replaced it has `confirmed_flush_lsn > preStreamLimit = r_m`, so the mark does
  not vouch for it.
- `internal.FindSlotOwner` peeks the slot from its `confirmed_flush_lsn` to the end of the
  WAL and returns the tag of the **last** beacon that names this slot. Last, so that a
  takeover moves ownership: after `allowSlotTakeover`, the previous owner's delete finds
  the new owner's mark after its own and keeps the slot.

### 3. Fresh-start check (`checkSlotOwnership`, `NewCDCIterator`)

Runs after the publication is ensured and before the slot identity, for a start with no
saved position and no import:

| Slot | Verdict |
| --- | --- |
| missing | create it, with `CreateNewSubscription`: a duplicate at create is refused (`slot_owned_elsewhere`) |
| in another database, or not logical | refused, no opt-in can help |
| streamed from after 10 s | refused, no opt-in can help (streaming would fail anyway) |
| owner is this connector | used (an earlier start that saved no position) |
| any other owner, no owner, server without beacons, no connector ID | refused unless `logrepl.allowSlotTakeover` |
| peek failed | plain error, retried |

### 4. Delete (`logrepl.Cleanup`)

Slot: missing → nothing. Another database → kept. Streamed from → wait up to 10 s for it to
let go (`waitSlotReleased`, unchanged), then kept if still held; no backend is terminated.
Server without beacons or no connector ID → kept. Owner is the deleted connector →
`pg_drop_replication_slot`. Anything else → kept.

Publication: missing → nothing. Comment without this connector's tag → kept. Any logical
slot of the database remains (including this source's, if it was kept) → kept: publications
are not tied to slots, and a slot that streams from a dropped publication stops and, once
it is recreated, decodes nothing of what changed in between. Otherwise dropped.

### 5. Guards

| Guard | Test that fails without it |
| --- | --- |
| `logrepl-fresh-start-slot-not-owned-refused` | `TestSlotOwner_TwoSourcesDefaultSlot_SecondRefused`, `TestSlotOwner_ForeignInactiveSlot_RefusedThenTakenOver` |
| `logrepl-create-new-slot-exclusive` | `TestSlotOwner_SlotCreatedAfterCheck_Refused` |
| `logrepl-cleanup-slot-not-owned-kept` (one condition, `mine == "" \|\| owner != mine`, since review F2) | `TestSlotOwner_DeleteSecondSource_KeepsFirstSlot`, `Test_Cleanup_ForeignSlot_Kept`, `Test_Cleanup_NoConnectorID_UnmarkedSlot_Kept` |
| `logrepl-resume-foreign-slot-refused` (review F3) | `TestSlotOwner_ResumeOnOtherSourcesSlot_Refused` |
| `logrepl-publication-coverage-refused` (#511, review F1) | `TestPublicationCoverage_MissingTable_Refused`, `TestPublicationCoverage_RecreatedOnOtherTable_Refused` |
| `logrepl-publication-skips-operation-refused` (#511) | `TestPublicationCoverage_SkipsDelete_Refused` |
| `logrepl-start-position-lost-refused` | `TestStartPositionLost_SlotDroppedBeforeFirstAck_Refused`, `TestStartPositionLost_SnapshotMode_Refused` |
| `logrepl-cleanup-publication-not-owned-kept` | `Test_Cleanup_ForeignPublication_Kept` |
| `logrepl-cleanup-publication-in-use-kept` | `Test_Cleanup_PublicationWithOtherSlot_Kept` |
| `logrepl-cleanup-waits-for-inactive-slot` (kept, new test) | `Test_Cleanup_WaitsForOwnHolderToRelease` |
| `logrepl-owner-mark-at-stop` | `TestSlotOwner_DeleteAfterBusyStop_DropsOwnSlot` |

`Test_Cleanup_TerminatesActiveSlotHolder` is replaced by
`Test_Cleanup_WaitsForOwnHolderToRelease` (the wait) and
`Test_Cleanup_ActiveHolder_NotTerminated` (the holder survives the delete).

## Failure modes

| What happens | Result | Signal |
| --- | --- | --- |
| Two sources, default names, second starts while the first streams or is stopped | second refused | `postgres.source.slot_owned_elsewhere` on the second |
| Second source deleted (either state of the first) | first's slot and publication kept | `postgres.cleanup.slot_kept`, `publication_kept` on the delete |
| Crash after `CREATE_REPLICATION_SLOT`, before the stamp | slot without a mark; the retry is refused | `slot_owned_elsewhere`; drop the slot or set the opt-in once |
| Crash (no clean stop) after acking past the last beacon, then delete | slot kept (cannot prove) | `slot_kept` with the drop statement |
| Owner mark fails at stop (role lost privileges, connection lost) | slot kept at delete | warning at stop, `slot_kept` at delete |
| Slot dropped and recreated by another client under the same name | that slot holds no mark of the old owner: kept at delete, refused at a fresh start | as above |
| Another client starts streaming between the delete's check and its drop | `pg_drop_replication_slot` fails on an active slot; the delete returns an error and drops nothing | error from `LifecycleOnDeleted` |
| Another client drops and recreates the slot between the delete's check and its drop | the new slot is dropped | none (residual; a window of one round trip, requires a third party using this slot name) |
| A role with database access forges a beacon message naming connector B as owner of A's slot | B's delete drops A's slot | none. Residual, accepted by DeVaris in conversation on the condition that every slot disappearance or replacement stops the source with a coded error, on restart and while running (review F5; R6 on #558 closed the last uncoded case); his written acceptance on #558 is pending: the tag is a hash of the connector ID, not a secret, and the role needs only EXECUTE on `pg_logical_emit_message` (PUBLIC by default), not `REPLICATION`. Mitigation in the README: revoke both variants from PUBLIC; `slot_beacon_public` warns at start while PUBLIC has it |
| Two Conduit instances with the same connector ID on one database and slot (deterministic provisioned IDs, `<pipeline>:<connector>`) | indistinguishable owners: the second instance's fresh start takes over the first's stopped slot | the other instance's restart is refused (#442). Residual, accepted by DeVaris in conversation (review F4); his written acceptance on #558 is pending; the README tells operators to give each instance its own slot name |
| Restart with no saved position (before the first ack) after the slot was dropped | refused before anything is created; every retry refused; recreate the connector | `postgres.source.start_position_lost` |
| Same, `snapshotMode: initial` | refused (a new snapshot would not deliver the deletes in the gap) | `start_position_lost` |
| Restart with no saved position: the slot passes the owner check, then is dropped before the subscription opens it | refused; nothing is created (`OpenSubscription`, review N1 on #558) | `start_position_lost`; guard `logrepl-fresh-start-accepted-slot-never-created` |
| Restart with no saved position: the slot passes the owner check, then is dropped and created again under the same name (or consumed by another client) before the stream holds it | refused: the start holds the slot to the `confirmed_flush_lsn` it read with the holder, before the owner check; the stamp and `VerifyHeld` refuse a slot past it (review R1 on #558) | `slot_replaced` ("This start has no saved position"); guard `logrepl-fresh-start-accepted-slot-limit` |
| The slot a start created is dropped and created again between `CREATE_REPLICATION_SLOT` and the read that follows it | refused: the start holds the slot to the consistent point the create returned, not to the slot read after it (review R1 on #558) | `slot_replaced`; guard `logrepl-created-slot-limit-consistent-point` |
| Fresh-start owner peek fails (timeout, connection lost, backend terminated) | refused | `slot_identity_check_failed` (review R3 on #558) |
| First start failed before it created the slot (any refusal or error in the first `Open`), then restarted | refused although nothing was lost (indistinguishable from the case above). Conduit main and v0.12.2 to v0.23.0 record the start once `LifecycleOnCreated` succeeds, so only a failed `LifecycleOnCreated` is announced again; a failed `Open` is not (review N2 on #558). DeVaris accepted option C for v0.28.5 (fail closed, the texts say to recreate the connector); the structural fix A' (create the slot in `LifecycleOnCreated`) is tracked in #560 and needs its own design doc | `start_position_lost`; recreate the connector. The fixes of `publication_mismatch`, `publication_filtered` and `slot_owned_elsewhere` say so |
| Host that does not call `LifecycleOnCreated` (embedder, Conduit without lifecycle events) | every new source whose slot does not exist yet is refused | `start_position_lost`; the host must call it before the first `Open` |
| Conduit sends "created" again on a restart (engines affected by ConduitIO/conduit#3816) | the restart is taken for a first start: a missing slot is created as before | none here; fixed in Conduit (#3816/#3818) |
| Slot dropped while the source streams | the read stops | `postgres.source.slot_lost`; the restart is refused (`slot_wal_gap` or `start_position_lost`) |
| Slot dropped and created again under the same name (or consumed by another client) while the source streams | the read stops: the slot found is not a logical slot of this database, or its `confirmed_flush_lsn` is past the run's bound, the higher of the slot's value when the stream took hold of it and the highest flush the run sent (a slot created later starts past all earlier WAL; an inactive slot does not move) (review R6 on #558) | `postgres.source.slot_replaced`; guards `logrepl-stream-slot-replaced`, `logrepl-held-confirmed-recorded`, `logrepl-flush-bound-recorded`. The restart is refused (`slot_replaced`, or `slot_owned_elsewhere` before the first ack) |
| Walsender ended (`pg_terminate_backend`) with the slot kept | the read stops with the server's error (57P01), no code; the slot is at or below the bound | none; the restart resumes from the slot |
| Publication altered while the source streams (a table removed, a row filter or column list added) | not detected until the next start, which refuses it; the stream misses those changes until then (review R4 on #558) | none while running; tracked in #559 |
| Slot dropped during the snapshot (it is inactive then) | the snapshot finishes; the hand-off to CDC stops | `slot_lost` (review N3 on #558); the restart is refused |
| `logrepl.slotName` of a source with a position changed to another source's slot that has not moved past the position | refused | `slot_owned_elsewhere` (review F3); `allowSlotTakeover` overrides |
| Kept or shared publication does not publish a configured table or an operation | refused at start | `postgres.source.publication_mismatch` (#511, review F1) |
| Publication with a row filter or a column list on a configured table, a partition or a partition root of one (Postgres 15+) | refused at start; `logrepl.allowPublicationFilters` accepts it with a warning on every start | `postgres.source.publication_filtered`, `publication_filters_accepted` (review N6 on #558) |
| Postgres 13 or a standby | fresh start on an existing slot refused; delete keeps the slot | `slot_owned_elsewhere`, `slot_kept` |
| Peek slow (large backlog behind `confirmed_flush_lsn`) | fresh start and the resume owner check: bounded by `logrepl.slotIdentity.checkTimeout`; delete: 2 minutes, then kept. The resume owner check reads a slot with no owner mark of this connector to the end (every v0.28.4 slot on its first start on v0.28.5): about 1 GB of WAL in 15 s measured, so tens of GB can outlast the default 10m (review N4 on #558); no shorter read proves no other owner's mark is further on | `slot_identity_check_failed`, whose text names the upgrade case and says to raise the timeout for that start; `slot_kept` reason names the error |
| Publication shared with another source's slot, or any other slot in the database | publication kept | `publication_kept` |

A kept slot retains WAL. That is the price of failing closed, and every kept slot is
logged with the reason and the statement that drops it.

## Upgrade and rollback

- **Upgrade, running pipelines:** a position names the slot; resume is unchanged, no
  opt-in, with three exceptions (review N5 on #558): a pipeline whose publication does not
  cover its tables or filters them is refused (`publication_mismatch`, `publication_filtered`);
  the first resume reads the WAL the slot retains for owner marks, which can need a longer
  `logrepl.slotIdentity.checkTimeout` for a large backlog; and a v0.28.4 source that has not
  acknowledged a record yet has no position, holds a slot with no owner mark, and is refused
  with `slot_owned_elsewhere` until it starts once with `logrepl.allowSlotTakeover: true`. From the first start on v0.28.5 every beacon carries the owner tag.
  `test/upgrade/run-owned-slot.sh` runs a source on v0.28.4, then in this tree: deletes
  another connector with the same slot name (kept; v0.28.4 dropped it), resumes the v0.28.4
  position with no opt-in and delivers the next change, refuses a new connector with the
  same slot name, and deletes the upgraded source (slot dropped).
- **Upgrade, a pipeline deleted before it ever ran on v0.28.5:** its slot has no mark and
  is kept, with the drop statement. Publications created before v0.28.5 have no tag and are
  kept. That is not harmless (review F1 on #558): a later source with the same publication
  name used it as it was, whatever tables it published (#511), and received no change of a
  table it did not publish. This PR closes that: a start refuses an existing publication that
  does not publish every configured table, or INSERT, UPDATE and DELETE, with
  `postgres.source.publication_mismatch` (`checkPublicationCoverage`, guards
  `logrepl-publication-coverage-refused` and `logrepl-publication-skips-operation-refused`).
  The rule is "at least": a superset, `FOR ALL TABLES` or `FOR TABLES IN SCHEMA` publication
  is accepted, since the source names extra tables' records `<schema>.<table>` and loses
  nothing. Partitioned tables count as covered when they, an ancestor, or all their leaf
  partitions are published. Row filters and column lists are refused (review N6 on #558,
  `postgres.source.publication_filtered`) unless `logrepl.allowPublicationFilters`: Postgres
  drops the rows and columns they exclude before the source sees them, with no error.
- **Upgrade, a fresh start on a slot left behind** (a deleted and recreated connector,
  `logrepl.autoCleanup: false`, a slot created by hand): refused, and the README's
  re-snapshot procedures now say to drop the old slot or use the opt-in once.
- **Rollback to v0.28.4:** beacons with owner fields verify under v3 (R5), so resumes work;
  v0.28.4's delete drops slots as before. Publication comments are ignored.

## Observability

- Refusal: `postgres.source.slot_owned_elsewhere` with the slot, the reason (holder pid and
  `application_name`, another owner's 8-digit tag prefix, no mark, server without beacons,
  no connector ID) and the fix.
- Opt-in: `postgres.source.slot_takeover_accepted` warning on each start that takes a slot
  over.
- Delete: `postgres.cleanup.slot_kept` / `postgres.cleanup.publication_kept` warnings with
  the reason and the drop statement; an info line when the connector drops its own slot.
- Stop: a warning when the owner mark cannot be written.

## Related

- #557 (this), ConduitIO/conduit#3822 (refuse a duplicate slot at create, one instance),
  ConduitIO/conduit#3818 (where it was found).
- #559 (publication altered while streaming, review R4 on #558), #560 (a failed first start is refused forever;
  structural fix A', review N2 on #558).
- `20261021-slot-identity.md` (beacons, the guard that makes R3 hold).
