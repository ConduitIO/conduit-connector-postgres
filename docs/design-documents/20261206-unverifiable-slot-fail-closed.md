# Source: refuse an unverifiable slot past the position on Postgres 13 and standbys

## Summary

Addendum to `20261021-slot-identity.md` (#442, #447), which this document amends for one
case: a server that cannot carry slot identity beacons (Postgres 13, or any standby).
There, until now, a replication slot whose `confirmed_flush_lsn` is past the saved position
was accepted with a `postgres.source.slot_identity_unsupported` warning (Decision 5 of the
slot identity design, "the v0.17.4 behaviour"). A slot another client advanced or replaced
is accepted the same way, and the changes in between are skipped silently (invariant 3,
#508). Decision (DeVaris, 2026-12-06): fail closed.

- On such a server a slot past the saved position is refused with the new code
  `postgres.source.slot_identity_unverifiable` (path `logrepl.slotName`).
- `logrepl.allowUnverifiedSlot` (default `false`) is the explicit opt-in: the start is
  accepted with an `UNVERIFIED SLOT ACCEPTED` warning that carries the same code, logged on
  every start where the slot is past the position.
- The refusal alone would refuse almost every healthy restart, because the connector's own
  idle advance moves a healthy slot past the position (F1). So on such a server the
  connector **no longer advances an idle slot past the last acked record**
  (`Subscription.HoldIdleAdvance`). A clean stop then leaves the slot at or below the saved
  position, which proves it (the covered case of the slot identity design). The cost is WAL
  retention while the publication's tables are idle (F3).
- Unchanged: the `slot_identity_unprovable` refusal for a position that carries an
  identity, the pre-v0.17.5 takeover on a primary (`slot_identity_unverified`; see "The
  pre-v4 takeover" below), and every Postgres 14+ primary.

Tier 1. Roadmap: Phase 0 data-integrity floor (invariant 3).

## Context

On a primary on Postgres 14+, a slot past the saved position is proven by an identity
beacon the connector wrote into the WAL, and the idle advance never goes past what the last
beacon certifies. Neither works where beacons cannot exist:

- Postgres 13's pgoutput cannot send logical decoding messages (`unrecognized pgoutput
  option: messages`, F5 of the slot identity design).
- A standby cannot write them. A slot on a standby is a slot of the standby, never the
  primary's (#447 re-review S1).

On those servers `checkSlotIdentity` had two outcomes for a slot past the position: a
position that carries an identity was refused (`slot_identity_unprovable`, #447 N5), and
one without was accepted (`identityUnsupported`). Positions written on such a server never
carry an identity (`resolveSlotIdentity` clears it), so for a pipeline that runs on
Postgres 13 the second outcome was every restart with the slot past the position.

The idle advance (`reportedPositions`, DBZ-3 B2): when every emitted record is acked, the
standby status update reports the server's WAL end, so an idle publication does not pin
WAL. Without beacons there was no cap on it.

## Research

Measured on the official images `postgres:13` (13.23) and `postgres:16` (16.16, primary
and hot standby), with `test/unverifiable/docker-compose.yml`.

**F1. The idle advance puts a healthy slot past the saved position.** On 13.23 against
`main` at 403e524: one acked record, unrelated inserts while idle, `Teardown`: bound
0/160C538, `confirmed_flush_lsn` 0/160D938. So "refuse a slot past the position" alone
refuses almost every healthy restart on Postgres 13, which is why the slot identity design
kept the old behaviour there.

**F2. The loss is real today.** Same server and commit: run 1 acks `acked`; `lost` is
inserted; `SELECT pg_replication_slot_advance(slot, pg_current_wal_lsn())`; `after` is
inserted. The restart opens with
`{"level":"warn","code":"postgres.source.slot_identity_unsupported",...}` and delivers only
`after`. `lost` is never delivered.

**F3. Holding the idle slot retains the WAL written while idle.** 13.23, one acked record,
then 20 seconds of inserts into a table outside the publication, then 25 seconds idle (two
status updates): with the hold, 12,147,648 bytes of WAL were written and `restart_lsn` was
12,147,944 bytes behind the end of it (all retained); without it, 12,530,736 bytes were
written and `restart_lsn` was at the end (nothing retained).

**F4. With the hold, a clean stop leaves the slot covered.** 13.23: after three status
intervals of unrelated WAL, bound 0/163C970, `confirmed_flush_lsn` 0/163C8B0 (at the acked
change, below its commit), and the restart resumes as "covered by the saved position"
(`TestSlotIdentity_Unverifiable_IdleSlotHeldAndResumes`).

**F5. The connector cannot start on a standby today.** 16.16 hot standby:
`CREATE PUBLICATION "t" FOR TABLE "t"` fails with `ERROR: 25006: cannot execute CREATE
PUBLICATION in a read-only transaction` (`PreventCommandIfReadOnly, utility.c:414`), even
when the publication exists (replicated from the primary): the read-only check comes first,
so `ensurePublication` never sees the duplicate error it tolerates. `NewCDCIterator` calls
it before the slot identity check, so on a standby the start fails before the slot is
looked at. The standby case is still classified (a future change that skips the publication
on a standby must not reopen the hole), and the test drives `resolveSlotIdentity` against a
real standby-local slot: at the position, covered; advanced past it by
`pg_replication_slot_advance` on the standby, refused; with the opt-in, accepted.

## Decision

1. `checkSlotIdentity`'s `identityUnsupported` outcome (no beacons, position without an
   identity, slot past the bound) is refused in `resolveSlotIdentity` with
   `postgres.source.slot_identity_unverifiable` unless `logrepl.allowUnverifiedSlot`
   (guard `logrepl-unverifiable-slot-refused`). The refusal touches nothing: no slot is
   created, opened or stamped, so a retry is refused the same way.
2. `armSlotIdentity` sets `Subscription.HoldIdleAdvance` on every run on such a server
   (guard `logrepl-arm-holds-idle-advance`): fresh starts, imports and opt-in runs too,
   because each of them leaves a slot the next start has to prove. The subscription then
   caps the idle advance at the slot's `confirmed_flush_lsn` as read when it opened the
   slot (guard `logrepl-idle-cap-held`): the flush it reports is the acked baseline or what
   the server already has, never the server's WAL end. Not a cap of 0: before "Don't
   retreat slot's confirmed_flush LSN" (14.19, 15.14, 16.10, 17.6) a report below the
   slot's value moved it back, for a new slot to before its consistent point (13.23 was
   measured not to: a status update at `restart_lsn` 2/59E638D0 left `confirmed_flush_lsn`
   at 2/59E63908). Acked records still move the slot as before. Each
   such start logs `postgres.source.slot_identity_unsupported` (now: "the idle slot is held")
   once.
3. `logrepl.allowUnverifiedSlot` accepts only this refusal. It does not accept
   `slot_identity_unprovable`, `slot_replaced` or a missing slot, and `logrepl.allowWALGap`
   does not accept this refusal: each refusal names one setting, and the narrow one is the
   one an operator should reach for here. It does not release the hold either (see
   Alternatives C).
4. A snapshot position names no LSN (`position.CoveredThrough` is 0), so on such a server it
   can never prove the slot: a restart during or right after the snapshot is refused, and
   the opt-in accepts it.

The fix text: if nothing but this pipeline uses the slot (the first start after the
upgrade, or a stop during or right after the snapshot), start once with
`logrepl.allowUnverifiedSlot: true` and remove it after the first change was delivered;
otherwise re-snapshot; Postgres 14+ on a primary proves the slot without the setting.
Removing the setting after one delivered change is safe because that change commits after
the slot's `confirmed_flush_lsn` (Postgres sends only transactions committing at or after
it), its position becomes the saved one, and the hold keeps the slot at or below it
(`TestSlotIdentity_Unverifiable_AllowUnverifiedSlot_AcceptsWithWarning` does exactly that).

## Alternatives

**A. Refuse without holding the idle advance.** Rejected: F1. Every pipeline that idled
for one status interval (10 seconds) before a stop would be refused, so the opt-in would
have to stay on permanently, and a permanent opt-in is the old behaviour under another
name.

**B. Keep accepting with a warning (the status quo).** Rejected: F2 is a silent loss, and
"documented limitation" is not a resolution for one (postmortem 20261021 rules).

**C. Make `allowUnverifiedSlot` also release the hold (a full return to the old
behaviour).** Rejected for now. It would give operators who cannot afford F3 a way back,
but the documented one-start fix would stop working: a run with the setting advances the
idle slot past its position again, so removing the setting refuses the next restart, and
the setting could never be removed safely. An operator who wants the old WAL behaviour can
keep the setting on; with the hold, that only accepts the slots that really are past the
position. A separate, loudly named setting for the idle advance can be added if F3 turns
out to matter in practice; that is availability work, not a loss gap.

**D. A connector-owned table that records the reported flush.** Rejected by the slot
identity design (Alternatives) for the privileges (write access to the source, `CREATE`)
and the object a `FOR ALL TABLES` publication would stream. Unchanged here.

**E. Bound a snapshot position by the slot's low watermark.** `snapshot_low_watermark_lsn`
is the slot's `restart_lsn` at creation, which is below its `confirmed_flush_lsn` (the
consistent point), so an untouched slot would fail the bound. Storing the consistent point
in the position is a position format change (a version bump, a downgrade test); not worth
it for an outage that has a one-start fix. Rejected for this change.

## Failure modes

| Failure | Behaviour | Invariant |
| --- | --- | --- |
| Another client advances or consumes the slot past an undelivered change between runs | Refused, `slot_identity_unverifiable`; a retry is refused too | 3 |
| The slot is dropped and created again under the same name | Refused the same way (its `confirmed_flush_lsn` is past the position); a missing slot is still `slot_wal_gap` | 3 |
| The slot is moved between the check and the stream start | `VerifyHeld` (unchanged): past the limit the check accepted, refused | 3 |
| First start after upgrading from a version that idle-advanced the slot | Refused once (outage, no loss); fix: the opt-in for one start | 3 |
| Restart from a snapshot position | Refused (outage, no loss); fix: the opt-in until the first CDC change is delivered | 3 |
| Publication's tables idle while the database writes elsewhere | WAL retained from the last delivered change (F3); with `max_slot_wal_keep_size` the slot is invalidated and the start refused with `slot_invalidated`, never skipped; without it the disk can fill | 3 (holds), availability |
| Crash mid-run (`kill -9`) | The slot's `confirmed_flush_lsn` is at most the last acked change or where the slot was when the run opened it (the hold only lowers what is reported), so a restart from the last saved position is covered whenever the run's start was | 1, 3 |
| Opt-in left on permanently | Each start whose slot is past the position logs `UNVERIFIED SLOT ACCEPTED`; a slot another client moved loses the changes in between, as before this change | 3 (accepted by the operator) |
| Position that carries an identity on such a server | Unchanged: `slot_identity_unprovable`, which the opt-in does not accept | 3 |

## Upgrade and rollback

Upgrade: no position format change. A Postgres 13 pipeline whose slot the previous version
idle-advanced past its position is refused on its first start, with the fix in the error.
A pipeline that stopped right after delivering a change (slot at its position) resumes.
Release note: "On Postgres 13 the source no longer advances an idle replication slot past
the last delivered change, and refuses a slot past the saved position with
`postgres.source.slot_identity_unverifiable`. Expect it once after the upgrade; start once
with `logrepl.allowUnverifiedSlot: true` and remove it after a change was delivered.
Bound WAL retention on idle publications with `max_slot_wal_keep_size`."

Rollback: the previous version reads the same positions, accepts the slot as before and
resumes the idle advance. Remove `logrepl.allowUnverifiedSlot` before rolling back: the
previous version does not know the setting. Upgrading again after a rollback is the
upgrade case above.

## Observability

- `postgres.source.slot_identity_unverifiable`: the refusal (error, `logrepl.slotName`), or
  the `UNVERIFIED SLOT ACCEPTED` warning with `confirmed_flush_lsn`, `saved_position` and,
  for a CDC position, `unverified_wal_bytes`.
- `postgres.source.slot_identity_unsupported`: one warning per start on such a server,
  with `server_version` and `standby`, saying the idle slot is held.
- WAL retention: `pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)` for the slot, as for
  any slot; nothing new.

## The pre-v4 takeover (`slot_identity_unverified`), analysed and not changed

A position written before v0.17.5 has no identity. On a Postgres 14+ primary, a slot past
it with no beacon is taken over with a `slot_identity_unverified` warning (Decision 6 of
the slot identity design). It has the same hole: a slot another client advanced or
replaced before the upgrade, or between restarts while the position is still legacy (no
change delivered since the upgrade, so each restart adopts again), is accepted, and the
changes in between are skipped. It is narrower than the Postgres 13 case: only positions
from v0.17.4 or earlier, and only until the first change after the upgrade is delivered.
Failing it closed the same way (refuse, `logrepl.allowUnverifiedSlot` for one start) costs
one refused start per such pipeline (every pre-v0.17.5 version idle-advanced its slots,
F7 of the slot identity design). Left as
it is in this change, as instructed; it needs its own decision.

## Tests

- `TestSubscription_IdleCap` (unit): the hold reports the acked baseline or the slot's own
  `confirmed_flush_lsn`, never the WAL end, and never less than already reported.
- `TestArmSlotIdentity_HoldsIdleAdvanceWithoutBeacons` (unit): every run on Postgres 13 or
  a standby holds, a primary on 17 does not.
- `TestResolveSlotIdentity_BeaconlessServer_RefusesSlotPastPosition` (`make test`, guard
  mutation gate): the refusal with the ServerInfo of 13, a 16 and a 17 standby;
  `allowUnverifiedSlot` accepts, `allowWALGap` does not.
- On `postgres:13` (`test/unverifiable/run.sh`, also case 9 of `test/externalstate`):
  `TestSlotIdentity_Unverifiable_IdleSlotHeldAndResumes`,
  `_AdvancedByAnotherClient_Refused`, `_AllowUnverifiedSlot_AcceptsWithWarning`,
  `_SnapshotPosition_Refused`, and `TestSlotIdentity_UnsupportedServer_IdentityPositionUnprovable`
  (the #447 N5 half of the old `TestSlotIdentity_UnsupportedServer_WarnsAndResumes`, which
  asserted the accept this change removes).
- On a `postgres:16` hot standby: `TestSlotIdentity_Unverifiable_Standby`.

Each test was run without its fix and failed: without the refusal,
`_AdvancedByAnotherClient_Refused` reports `SILENT SKIP: ... delivered [after], never
[lost]`; without the hold, `_IdleSlotHeldAndResumes` reports the idle slot advancing past
the saved position.

## Related

- `docs/design-documents/20261021-slot-identity.md` (amended for this case)
- `docs/design-documents/20261007-dbz3-b2-heartbeats.md` (the idle advance, Finding H1)
- #508 (this gap), #442, #447
