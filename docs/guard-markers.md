# Guard markers

A guard is an `if` statement (or a call statement) that keeps an invariant from being violated: a
refusal to start, a check before an ack. A test suite that stays green when the guard is deleted
does not protect it, so guards are marked and checked mechanically.

Put `// guard: <name> tests=<regexp>` on the line directly above the statement, or trailing it. Names are
lowercase and unique and every one is listed in `.github/guardmut-guards.txt`, so deleting a marker fails the
gate. `tests=` is required: it limits `go test -run` and names the test(s) that must fail when the guard is
removed. A kill counts only when a named test selected by `tests=` fails; a package-level failure (panic,
`TestMain`, timeout) is an error, not a kill. Optional tokens:

- `pkgs=./a,./b` adds test packages (the guard's own package is always tested).
- `env=KEY=VALUE` sets an environment variable for the run (for example `CONDUIT_PG_SLOT_INVALIDATION=1`,
  which the invalidated-slot test needs, or it skips and the guard survives).

`make guardmut` runs `tools/guardmut`: for each marked guard it replaces an `if` condition with
`false && (cond)` (or does not run the call), runs the tests, and requires them to fail. Nothing is
written to disk (`go test -overlay`). A guard whose tests pass, or whose `tests=` matches no test,
survived. A survivor fails the check. `.github/guardmut-baseline.txt` is empty and the workflow fails any PR
that adds a line to it. `make guardmut` runs in its own compose project (`pgguardmut`, ports 56170 and
56171) and runs the guards that need `CONDUIT_PG_SLOT_INVALIDATION=1` alone and last (`-with-env`),
because that mode sets `max_slot_wal_keep_size` cluster-wide.

Mark refusals: the statement whose removal means "proceed anyway". A condition that has to hold on
the success path (`if !ok { return nil }`) is not a guard, and neither is a `switch` case.

`tools/guardmut` is a copy of the tool in `ConduitIO/conduit` (`tools/guardmut`, conduit#3262). The two repos are
separate modules, and the tool is stdlib only, so the copy costs nothing to build; keep the two in
sync until it is published from one place.

## Why not go-mutesting, gremlins or ooze

Those tools apply every operator to every line and report a score, which on this package is hours
of Postgres-backed test runs and a number nobody acts on. The question here is narrow: does a test
notice when this specific refusal is deleted? The marker names the statement, the one mutation that
matters is deleting it, and the verdict is binary per guard, so a survivor names the test to write.
The tool is stdlib only (`go/ast`, `go test -overlay`), lives in the separate `tools/go.mod`
module and adds nothing to the connector's `go.mod`.

## Slot identity guards (#447)

Marked with #447: the idle-advance beacon cap (`reportedPositions`), `verifyBeacon`'s `r >= confirmed`, the beacon's
xid-first step (`assignXid`, a call of its own so the gate can remove it), the walsender check (PID and `backend_start`, one
guard) in `Beacons.checkHeld`, `VerifyHeld`'s limit, the covered-resume transaction check, and the two transient-failure
refusals (`checkSlotIdentity`'s `FindBeacon` error and `verifyCoveredTransaction`'s `TxCommittingAt` error, which
`logrepl.allowWALGap` must never accept). Not marked yet: the
WAL history checks (`checkWALHistory` is one `switch`, which the gate does not mutate) and the slot identity outcome
`switch` in `cdc.go`; their tests are listed in the design document.

## Debezium mode guards (#499)

The Debezium mode adds fourteen: the logical decoding message refusal (`logrepl-dbz-logical-message-refused`, and
`logrepl-message-hook-error` for the stream stopping on the hook's error), the start-time and stream-time identity-index
refusals (`dbz-checktable-index-not-key`, `dbz-checktable-at-open`, `dbz-checkidentity-index-not-key`), the delete
without an old key (`dbz-delete-key-unavailable`), the catalog skew refusals (`dbz-catalog-type-skew`,
`dbz-key-column-skew`, `dbz-tuple-shape-skew`, `dbz-old-key-tuple-shape-skew`), and the configuration refusals
(`dbz-standalone-refused`, `dbz-snapshot-mode-refused`, `dbz-schema-extract-refused`,
`logrepl-dbz-combined-no-snapshot`). `make guardmut` scans `source`, `source.go`, `destination.go` and
`destination_exact.go`. Not marked: the `unsupported_type` and `value_out_of_range` refusals, which are error returns
inside the decoders, not an `if` the gate can remove.

## Servers without beacons (#508)

Three guards: the refusal of a slot past the saved position on Postgres 13 or a standby
(`logrepl-unverifiable-slot-refused`, killed by `TestResolveSlotIdentity_BeaconlessServer_RefusesSlotPastPosition`, which
runs on the default server with the ServerInfo of such a server), the idle advance held on such a server
(`logrepl-arm-holds-idle-advance` in `armSlotIdentity`) and the idle cap of 0 it sets in the subscription
(`logrepl-idle-cap-held`). The Postgres 13 and standby tests that also fail without them run in `test/unverifiable`,
which the gate's stack (Postgres 17) cannot host.

## Destination values (#435)

Two guards in `destination.go` and `destination_exact.go`, which `make guardmut` scans since #435: an integer column
takes a scalar float only when it is whole and in range (`destination-float-to-integer-exact`, in
`floatArg.Int64Value`), and the codecs `registerExactCodecs` puts on the connection check floats in integer arrays and
times below a microsecond for timestamp, timestamptz and time columns (`destination-exact-codec-check`). Each is
killed by a unit test, and by an integration test that writes in all five exec modes.

## Drift markers at the destination (#418)

Seven guards in `destination.go` keep a record from being acknowledged unwritten as a schema-drift marker unless the source's position proves it
is one, and keep a proven marker that a processor added data to from being skipped (`drift-marker-modified-refused`, killed by
`TestDestination_ModifiedDriftMarkerIsRefused`): the refusal of a marker-shaped record without proof (`drift-marker-unproven-refused`, in `driftMarkerDisposition`) and the
five checks of `hasMarkerPosition` (`drift-marker-position-case-variant`, `-type`, `-lsn`, `-change-key`, `-table`). All are killed by a case of
`TestDestination_UnverifiedDriftMarkerIsRefused`. Three cases were added with the markers, because the existing ones were refused by an
earlier check and left those guards surviving.

## Destination decimals (#540)

Three guards in `destination_exact.go` (the first described here; `destination-decimal-exec-refused` is the exec-mode counterpart, killed by `TestDestination_DecimalByColumnType` in the `exec` mode, and `destination-decimal-domain-base-checked` keeps a domain over a type that takes no decimal out of the type map, killed by `TestDestination_LearnDecimalDomains`): a decimal (`*big.Rat`) is written to a column only if the column's type stores it
unchanged (`destination-decimal-exact-by-type`, in `ratPlan.Encode`: a whole number for an integer or oid column, a value the
float holds for real and double precision, an exact decimal text for text, varchar and char). It is killed by
`TestDestination_DecimalByColumnType` (a real server, every accepted and refused column type) and by the unit test
`TestRatArg_Holds`. The refusal of the column types that take no decimal at all needs no marker: those types have no encode plan
for a decimal, so the write fails to encode and becomes `postgres.destination.numeric_column_type`.

## TRUNCATE (#344)

Two guards: the refusal of a TRUNCATE in `CDCHandler.Handle` (`logrepl-truncate-refused`, killed by
`TestHandler_Truncate_RefusedByDefault` and `TestSource_Truncate_RefusedByDefault`) and of a publication that does not
publish TRUNCATE (`logrepl-publication-skips-truncate-refused`, killed by
`TestSource_Truncate_PublicationWithoutTruncateRefused`). Both name `pkgs=./`, where the source tests live.

## Positions from before v0.17.5 (#512)

One guard: the refusal of a slot past a position that carries no slot identity on a server that could prove one
(`logrepl-legacy-slot-refused` in `resolveSlotIdentity`), killed by
`TestSlotIdentity_UpgradeFromV0173_RefusedThenAcceptedOnceThenEnforces` and
`TestSlotIdentity_UpgradeFromV0173_AdvancedByAnotherClient_Refused`.

## Slot ownership (#557)

Six new guards (`docs/design-documents/20261222-slot-ownership.md`): the fresh-start refusal of a slot this connector
cannot prove it created (`logrepl-fresh-start-slot-not-owned-refused`), the refusal of a slot created between that
check and `CREATE_REPLICATION_SLOT` (`logrepl-create-new-slot-exclusive`, in `internal.newSubscription`), the delete
keeping a slot whose last owner mark is not the connector's (`logrepl-cleanup-slot-not-owned-kept`), the delete keeping
a publication without the connector's tag (`logrepl-cleanup-publication-not-owned-kept`) or while a logical slot
remains in the database (`logrepl-cleanup-publication-in-use-kept`), and the owner mark written when a stream stops
(`logrepl-owner-mark-at-stop`, a call statement; without it a slot acked past its last beacon is kept at delete).
`logrepl-cleanup-waits-for-inactive-slot` stays, now killed by `Test_Cleanup_WaitsForOwnHolderToRelease`: the cleanup
no longer terminates the holder, so without the wait a slot whose own walsender is still exiting is kept. The tests
that need a database without other slots (`Test_Cleanup_ForeignPublication_Kept`,
`Test_Cleanup_PublicationWithOtherSlot_Kept`) create one of their own (`test.CreateDatabase`). Review round 3 on #558 adds three:
`logrepl-fresh-start-accepted-slot-limit` holds a slot a fresh start accepted to the `confirmed_flush_lsn` read before
the owner check, killed by `TestSlotOwner_SlotReplacedAfterOwnerCheck_Refused`;
`logrepl-created-slot-limit-consistent-point` holds a slot the start created to the consistent point
`CREATE_REPLICATION_SLOT` returned, killed by `TestSlotIdentity_SlotReplacedRightAfterCreate_Refused`; and
`logrepl-publication-filters-checked-in-import` runs the publication filter check in import mode, killed by
`TestPublicationFilters_ImportMode_Refused`.
