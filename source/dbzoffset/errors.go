// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dbzoffset

import (
	"errors"
	"fmt"
)

// Code is a stable, machine-actionable error code (D11). Codes are a public
// contract: a tool that wraps this package can pass them through to its JSON
// output and map them to exit codes; no Conduit command does so today. A code
// is never renamed or reused for a different cause.
type Code string

// The connector's import codes (D11). This package raises the offset and
// setting codes; the preflight and the stream wiring raise the slot, server
// and publication codes. They are all declared here so the CLI and the
// connector share one list.
const (
	// CodeOffsetInvalid: unparseable JSON, a wrong format, a missing field the
	// setting requires, an LSN or xid that does not fit.
	CodeOffsetInvalid Code = "postgres.import.offset_invalid"
	// CodeOffsetUnsupported: the offset has no lsn_commit (older than late
	// Debezium 1.x).
	CodeOffsetUnsupported Code = "postgres.import.offset_unsupported"
	// CodeSnapshotInProgress: an initial or blocking snapshot was running, or
	// it had completed but no streaming offset was committed yet (D7).
	CodeSnapshotInProgress Code = "postgres.import.snapshot_in_progress"
	// CodeIncrementalSnapshotInProgress: an incremental snapshot was running.
	CodeIncrementalSnapshotInProgress Code = "postgres.import.incremental_snapshot_in_progress"
	// CodeSnapshotModeConflict: the import is set with a snapshot mode other
	// than never.
	CodeSnapshotModeConflict Code = "postgres.import.snapshot_mode_conflict"
	// CodeCDCModeConflict: the import is set with a CDC mode other than
	// logrepl (S10).
	CodeCDCModeConflict Code = "postgres.import.cdc_mode_conflict"
	// CodeSlotReuseUnsupported: logrepl.slotName equals Debezium's slot, or
	// the operator reuses it. The single code for every
	// reuse request in v0.21 (Q4).
	CodeSlotReuseUnsupported Code = "postgres.import.slot_reuse_unsupported"
	// CodeSlotMissing: Conduit's slot does not exist. Import mode never
	// creates one.
	CodeSlotMissing Code = "postgres.import.slot_missing"
	// CodeSlotPlugin: Conduit's slot is not pgoutput.
	CodeSlotPlugin Code = "postgres.import.slot_plugin"
	// CodeSlotActive: the slot is in use by another consumer.
	CodeSlotActive Code = "postgres.import.slot_active"
	// CodeSlotInvalidated: the slot lost its WAL.
	CodeSlotInvalidated Code = "postgres.import.slot_invalidated"
	// CodeSlotAhead: the slot's confirmed_flush_lsn is above lsn_commit, so
	// Postgres no longer re-sends changes the offset does not cover. No
	// override, in any version (Q2).
	CodeSlotAhead Code = "postgres.import.slot_ahead"
	// CodeSlotDatabase: the slot is on another database.
	CodeSlotDatabase Code = "postgres.import.slot_database"
	// CodeOffsetFromFuture: lsn_commit is above the server's current WAL, or
	// the server is a standby.
	CodeOffsetFromFuture Code = "postgres.import.offset_from_future"
	// CodeDatabaseMismatch: database, system identifier or the S13 slot proof
	// does not match this server.
	CodeDatabaseMismatch Code = "postgres.import.database_mismatch"
	// CodePluginUnsupported: Debezium's decoding plugin is absent, wal2json,
	// wal2json_streaming or unknown (S4).
	CodePluginUnsupported Code = "postgres.import.plugin_unsupported"
	// CodeDebeziumVersionUntested: the offset was written by a Debezium line
	// whose offsets were not captured and verified for this connector, and
	// the setting does not carry allowUntestedDebeziumVersion.
	CodeDebeziumVersionUntested Code = "postgres.import.debezium_version_untested"
	// CodeServerUnpatched: the server is below the first minor release with
	// the partial-decoding fix (B1).
	CodeServerUnpatched Code = "postgres.import.server_unpatched"
	// CodeServerUnsupported: Postgres 13 or earlier (a policy choice, B1).
	CodeServerUnsupported Code = "postgres.import.server_unsupported"
	// CodePublicationMismatch: the publication is missing or does not cover
	// the pipeline's tables.
	CodePublicationMismatch Code = "postgres.import.publication_mismatch"
	// CodeTablesNotCaptured: the pipeline has tables Debezium did not capture.
	CodeTablesNotCaptured Code = "postgres.import.tables_not_captured"
	// CodeDeliveryUnconfirmed: the import is set without
	// logrepl.import.debeziumOffset.confirmNoSkippedRecords (#501). Debezium
	// commits an offset past a record it failed to deliver to Kafka when it
	// runs with errors.tolerance=all, with
	// event.processing.failure.handling.mode other than fail, or with
	// producer acks other than all; importing that offset skips the record.
	// The connector cannot read the Kafka Connect config, so the operator
	// states it.
	CodeDeliveryUnconfirmed Code = "postgres.import.delivery_unconfirmed"
)

// SettingPath is the config path every import error points at.
const SettingPath = "logrepl.import.debeziumOffset"

// ConfirmPath is the config path of the acknowledgement that Debezium
// delivered every record up to its committed offset (#501).
const ConfirmPath = "logrepl.import.debeziumOffset.confirmNoSkippedRecords"

// FixBackToDebezium is the shared recovery step for an import whose slot is
// missing, moved or unprovable. The connector's preflight checks Debezium's
// slot once, at import time; it cannot know the slot is still valid when the
// operator restarts Debezium, so the advice is conditional: restarting Debezium
// is safe only when its slot still exists, has not retreated and still holds
// its WAL. It names only steps an operator can take by hand today.
const FixBackToDebezium = "Before restarting Debezium, check `pg_replication_slots` on the source database: " +
	"Debezium's slot must exist, its `wal_status` must not be `lost`, its `restart_lsn` must be at or before its " +
	"`confirmed_flush_lsn`, and its `confirmed_flush_lsn` must be at or before `lsn_commit` in Debezium's latest " +
	"committed offset. On Postgres 17 and later, its `invalidation_reason` must also be empty (that column exists " +
	"only there; on older versions `wal_status` covers it). Only if all of that holds, restart Debezium (its " +
	"slot still holds everything from that offset), create a new slot with the `pgoutput` plugin by hand, and set " +
	"the import up again from a fresh export of Debezium's offset. If any of it does not hold (for example " +
	"`slot.drop.on.stop` dropped the slot, so a restarted Debezium recreates it and skips changes, or the slot " +
	"retreated, so a restart skips changes silently), do not restart Debezium: re-snapshot (a new pipeline " +
	"with `snapshotMode: initial`)."

// FixSlotReuse is the fix for CodeSlotReuseUnsupported. It names only steps an
// operator can take by hand today.
const FixSlotReuse = "Set `logrepl.slotName` to a different slot than Debezium's. Create it yourself on the " +
	"source database with the `pgoutput` plugin, because import mode never creates a slot, and do not let it " +
	"get ahead of Debezium's committed offset. Reusing Debezium's slot is not supported in this version."

// Fix texts (D11, D7, S5). They are part of the error contract: an operator,
// or an agent, should be able to act on the message alone.
const (
	fixReexport = "Re-export the offset from Debezium and set `" + SettingPath + "` again; " +
		"no Conduit command writes it into a pipeline config yet."
	fixOffsetUnsupported = "This offset has no `lsn_commit`. Run the connector on a Debezium version that " +
		"writes it (Debezium 2.x or 3.x; this connector's fixtures cover 2.7 and 3.2), let it commit an " +
		"offset after at least one transaction, then retry."
	fixSnapshotRunning  = "Let the Debezium snapshot finish and Debezium commit a streaming offset, then retry."
	fixSnapshotNoStream = "Debezium needs a committed transaction followed by a later record. Write two " +
		"separate transactions to a captured table, or set `heartbeat.action.query` to an insert or update on " +
		"a captured table. Wait for an offset flush (`offset.flush.interval.ms`), then retry."
	fixIncrementalSnapshot = "Let the incremental snapshot finish, or stop it with Debezium's `stop-snapshot` " +
		"signal, then retry."
	fixSlotAheadOffline = "Debezium's committed offset never reached Conduit's slot, and the connector has not verified that Debezium's slot is still valid. " +
		FixBackToDebezium + " Export the offset again only after Debezium's committed offset has passed the new slot's start."
	fixPluginUnsupported = "This offset is not importable. Re-snapshot (a new pipeline with " +
		"`snapshotMode: initial`), or dual-run Debezium and Conduit and cut over without an offset."
	// FixDeliveryUnconfirmed names all three Debezium settings (#501).
	FixDeliveryUnconfirmed = "Check the Debezium connector's Kafka Connect config for the whole time it ran up to the " +
		"exported offset: `errors.tolerance` must be `none`, `event.processing.failure.handling.mode` must be `fail`, " +
		"and the producer acks must be `all` (or `-1`, the same setting) in the connector's `producer.override.acks`, " +
		"or the worker's `producer.acks` when the connector does not override it, with the topics' " +
		"`min.insync.replicas` above 1 and unclean leader election off. If all of that held, set `" + ConfirmPath +
		": true`. If any of it did not, Debezium's offset can be past records that never reached Kafka: do not " +
		"import it, re-snapshot (`snapshotMode: initial`) instead. A false confirmation loses records. If the " +
		"import already completed (the pipeline has a position), it ran with no such check: check the same " +
		"settings for the time Debezium ran before that import. If all of them held, remove `" + SettingPath +
		"`; nothing more can be skipped once the pipeline has a position. If any did not, the pipeline may be " +
		"missing records, and `snapshotMode: initial` on this pipeline does nothing, because a pipeline with a " +
		"position never snapshots. Stop the pipeline, delete the source connector and create it again without `" +
		SettingPath + "`, so it has no position, with `snapshotMode: initial`. In a pipeline config file, editing " +
		"the connector's settings is an update that keeps the position: remove the connector from the file, or " +
		"give it a new `id`. Every row is delivered again, so " +
		"the destination must tolerate duplicates. With `logrepl.autoCleanup: true` (the default) the delete " +
		"drops the replication slot and publication and the new connector creates them; with `false` they stay " +
		"and the new connector reuses them."
)

// Error is an import refusal. Its message starts with the code, as every
// coded error in this connector does (`postgres.import.slot_ahead: ...`), so
// the code survives any layer that only keeps the string. Callers that keep
// the value use errors.As or CodeOf.
type Error struct {
	// Code is the stable code.
	Code Code
	// Path is the config path the error is about, usually SettingPath, or a
	// field inside it such as "logrepl.import.debeziumOffset.offset.txId".
	Path string
	// Message says what is wrong, with the offending value.
	Message string
	// Fix says what to do about it.
	Fix string
}

func (e *Error) Error() string {
	s := fmt.Sprintf("%s: %s (%s)", e.Code, e.Message, e.Path)
	if e.Fix != "" {
		s += ". Fix: " + e.Fix
	}
	return s
}

// CodeOf returns the code of the first *Error in err's chain, or "" if there
// is none.
func CodeOf(err error) Code {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

func newError(code Code, path, fix, format string, args ...any) *Error {
	return &Error{Code: code, Path: path, Message: fmt.Sprintf(format, args...), Fix: fix}
}
