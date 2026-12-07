# Source: refuse an unproven slot past a pre-v0.17.5 position

## Summary

Addendum to `20261021-slot-identity.md` (Decision 6) and the follow-up of "The pre-v4
takeover" in `20261206-unverifiable-slot-fail-closed.md`, which analysed this case and left
it for its own decision. A position written before v0.17.5 (format version 3 or earlier)
carries no slot identity. On a Postgres 14+ primary, a replication slot past such a position
with no proof was taken over with a `postgres.source.slot_identity_unverified` warning. A
slot another client advanced or replaced looks the same, and the changes in between are
skipped (invariant 3, #512).

Decision (DeVaris, 2026-12-07, "go v0.23 list"): fail closed.

- The start is refused with `postgres.source.slot_identity_unverified` (path
  `logrepl.slotName`). The code is the one the warning carried, now an error; it was
  documented as "logged, not returned".
- `logrepl.allowUnverifiedSlot` (default `false`, added in #510 for Postgres 13 and
  standbys) is the explicit opt-in: the start takes the slot over with an
  `UNVERIFIED SLOT ACCEPTED` warning carrying the same code, and stamps it, as before.
- `logrepl.allowWALGap` does not accept it. That flag accepts a slot the check proved is not
  the position's; this one is unproven either way, the same split as #510.
- Unchanged: a legacy position whose slot is at or below it (proven by the position, the
  covered case), Postgres 13 and standbys (refused since #510 with
  `slot_identity_unverifiable`), and every position with an identity.

Tier 1. Roadmap: Phase 0 data-integrity floor (invariant 3). Addresses #512.

## Context

`checkSlotIdentity` returns `identityAdopted` for a legacy position on a server that can
carry beacons when the slot's `confirmed_flush_lsn` is past the position's bound. A legacy
position cannot be proven by a beacon: it names no identity to look for. Before this change
`resolveSlotIdentity` let that outcome through and `logSlotIdentity` warned.

Who meets it: every pipeline upgraded from v0.17.4 or earlier whose slot was idle-advanced
(every such version advanced an idle slot to the WAL end, F7 of the slot identity design),
on its first start after the upgrade, and on every start after that until a change is
delivered (each start adopts again: the new random identity is lost with a run that saved
nothing). Each such pipeline needs one start with the setting.

## Decision

`resolveSlotIdentity` refuses `identityAdopted` unless `AllowUnverifiedSlot`, with
`newSlotUnverifiedError`: the slot, the saved position, the slot's `confirmed_flush_lsn`, the
unproven WAL bytes (for a CDC position), the causes, and the fix (one start with
`logrepl.allowUnverifiedSlot: true`, removed after the first delivered change, or a
re-snapshot). The guard is marked `logrepl-legacy-slot-refused`.

## Alternatives

| Alternative | Why it lost |
| --- | --- |
| Keep the warning (the old behaviour) | Warn-and-continue at a point where the slot cannot be verified; the October rules forbid it. |
| A dedicated flag (`logrepl.allowLegacySlot`) | Two flags for the same question ("accept a slot nothing can prove is the position's") on different servers. One flag, one meaning, one removal rule. |
| Prove it by peeking the slot for the position's last transaction | A slot past the position no longer decodes it; there is nothing to compare. |
| Re-snapshot automatically | Re-delivers every row of every table without the operator asking. |

## Failure modes

- **First start after upgrading from v0.17.4 or earlier fails** with
  `slot_identity_unverified`. Intended; the error says what to set. Nothing is read from the
  slot, so nothing is lost by the refusal; the refusal does not move the slot
  (`TestSlotIdentity_UpgradeFromV0173_RefusedThenAcceptedOnceThenEnforces` checks
  `confirmed_flush_lsn` before and after).
- **The operator leaves the setting on.** It then also accepts an unverifiable slot on
  Postgres 13 or a standby. Each accepted start logs the warning with the code. The setting
  documents its removal rule.
- **A start with the setting that stops before delivering anything** leaves the legacy
  position: the next start needs the setting again (or is covered on servers before 14.19,
  15.14, 16.10 and 17.6). `TestSlotIdentity_UpgradeFromV0173_NoRecordsThenUnverifiedAgain`.
- **A legacy snapshot position** names no LSN; it is refused the same way (no byte count in
  the message).
- Crash mid-start: the refusal happens before the stream opens; nothing changes on the
  server.

## Upgrade and rollback

Upgrade from v0.17.4 or earlier: one refused start per pipeline whose slot was advanced, then
one start with `logrepl.allowUnverifiedSlot: true`, removed after the first delivered change.
The README's "Upgrading from v0.17.4 or earlier" says so. From v0.17.5 or later nothing
changes. Rolling back to v0.25.1 restores the warning (that version has the setting, from
#510, but does not need it for a legacy position).

## Observability

The refusal is the pipeline error, with code and path. The accepted start logs a warning
with `code`, `slot_identity_fp`, `confirmed_flush_lsn`, `saved_position` and
`unproven_wal_bytes`.

## Tests

On the test stack's Postgres 17.5:

- `TestSlotIdentity_UpgradeFromV0173_RefusedThenAcceptedOnceThenEnforces` (replaces
  `_AdoptsThenEnforces`, which asserted the accept): refused without touching the slot,
  accepted once with the setting, the stamped position needs no setting, a recreated slot is
  then `slot_replaced`.
- `TestSlotIdentity_UpgradeFromV0173_AdvancedByAnotherClient_Refused`: another client
  consumed the slot past an undelivered row; refused, also with `logrepl.allowWALGap`.
- `TestSlotIdentity_UpgradeFromV0173_NoRecordsThenUnverifiedAgain` (replaces
  `_NoRecordsThenAdoptedAgain`).
- `TestSlotIdentity_WALHistoryUnverified_WarnsOnlyForLegacy` sets the flag for its legacy
  start.

With the guard removed, the first two fail: "a slot past a pre-v0.17.5 position was taken
over without logrepl.allowUnverifiedSlot" and "SILENT SKIP: adopted a slot another client
consumed; delivered [after], never [lost]". On `postgres:13` (13.23) the unverifiable suite
still passes; the legacy tests skip there (no beacons).

## Related

- #512 (this gap), #508/#510 (the same decision for Postgres 13 and standbys), #442, #447
- `docs/design-documents/20261021-slot-identity.md` (Decision 6, amended here)
- `docs/design-documents/20261206-unverifiable-slot-fail-closed.md`
