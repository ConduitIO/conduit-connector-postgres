// Copyright © 2022 Meroxa, Inc.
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

package logrepl

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/conduitio/conduit-commons/opencdc"
	cschema "github.com/conduitio/conduit-commons/schema"
	pginternal "github.com/conduitio/conduit-connector-postgres/internal"
	"github.com/conduitio/conduit-connector-postgres/internal/chaospoint"
	"github.com/conduitio/conduit-connector-postgres/source/debezium"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/source/schema"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	sdk "github.com/conduitio/conduit-connector-sdk"
	sdkschema "github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/jackc/pglogrepl"
)

// CDCHandler is responsible for handling logical replication messages,
// converting them to a record and sending them to a channel.
type CDCHandler struct {
	tableKeys map[string]string
	// compositeKeys holds the key columns, in key order, of the tables whose
	// primary key has more than one column; such a table is not in tableKeys.
	// Set before the subscription starts (SetCompositeKeys); nil for a source
	// without one, which then takes exactly the single-column paths.
	compositeKeys map[string][]string
	// pkConstraints is the primary key constraint OID of each composite table
	// the run started with.
	pkConstraints map[string]uint32
	// loadPrimaryKey reads the current primary key of a relation (columns in
	// key order and constraint OID) from the catalog; set by
	// newCDCIteratorHandler. nil in a unit test that has no database, which
	// then relies on the replica identity flags alone.
	loadPrimaryKey func(ctx context.Context, relationID uint32) (pginternal.PrimaryKey, error)
	// deferrablePK is the tables whose primary key constraint is DEFERRABLE.
	deferrablePK map[string]bool
	// loadTypeKind reads pg_type for a type that is not a built-in one (an enum
	// or a domain); nil without a database, which then carries built-in types
	// only. typeKinds caches it.
	loadTypeKind func(ctx context.Context, oid uint32) (typeKind, error)
	typeKinds    map[uint32]typeKind
	// loadTypeName writes a column type as format_type does ("timestamp with
	// time zone", "numeric(10,2)"); nil without a database.
	loadTypeName func(ctx context.Context, oid uint32, typmod int32) (keyTypeNames, error)
	// typeNames caches loadTypeName by (type OID, modifier); a Relation message
	// empties it, since a column's type may have been altered.
	typeNames map[[2]int64]keyTypeNames
	// keyErrs holds, by relation, the verdict of checkRelationKey that stops the
	// source at the relation's next change.
	keyErrs map[uint32]error
	// tableNamespaces maps each configured table to the relation (OID and
	// schema) it resolved to at iterator start, tableOIDs the OID back to the
	// configured name (SetTableNamespaces). tableName uses them to tell a
	// configured table from a same-name table in another schema that a
	// reused publication also streams (#424). nil keeps the bare relation
	// name for every relation. unconfiguredWarned remembers the relations
	// already warned about. configuredSeen holds, per configured name, the
	// namespace each relation OID named after it was last seen in during this
	// run (checkTable). Subscription goroutine only.
	tableNamespaces    map[string]ConfiguredTable
	tableOIDs          map[uint32]string
	unconfiguredWarned map[string]bool
	configuredSeen     map[string]map[uint32]string
	relationSet        *internal.RelationSet
	// json is what to do with json text that is not valid UTF-8, the same
	// policy relationSet decodes with (SetJSONPolicy). nil is the default,
	// base64.
	json *types.JSONPolicy

	// truncateWarns rate-limits the TRUNCATE warning, one entry per table.
	// Only touched on the subscription goroutine (Handle). now is replaceable
	// in tests.
	truncateWarns map[string]truncateWarn
	now           func() time.Time
	// allowTruncateSkip is logrepl.allowTruncateSkip: skip a TRUNCATE with a
	// warning instead of failing the stream with CodeTruncateRefused (#344).
	allowTruncateSkip bool

	// batchSize is the largest number of records this handler will send at once.
	batchSize     int
	flushInterval time.Duration

	// recordBatch holds the batch that is currently being built.
	recordBatch     []opencdc.Record
	recordBatchLock sync.Mutex

	// out is a sending channel with batches of records.
	out chan<- []opencdc.Record
	// stopCh is closed by Stop. It releases a flush that is blocked sending on
	// out and ends the flush timer goroutine.
	stopCh         chan struct{}
	stopOnce       sync.Once
	lastTXLSN      pglogrepl.LSN
	withAvroSchema bool
	keySchemas     map[string]cschema.Schema
	payloadSchemas map[string]cschema.Schema

	// loadNotNull reads a relation's column nullability from the catalog
	// (schema.LoadNotNull on the connector's pool); a Relation message does
	// not carry it (#326). avroTexts caches the schema text built with it per
	// relation ID until the next Relation message for that relation, which
	// pgoutput sends after any ALTER TABLE, SET/DROP NOT NULL included. Both
	// are only used on the subscription goroutine (Handle), so they need no
	// locking.
	loadNotNull func(ctx context.Context, relationID uint32) (schema.NotNull, error)
	avroTexts   map[uint32]relationAvro

	// avroRegistered records, per relation ID, the registration that
	// payloadSchemas and keySchemas currently hold, so registerAvro is not
	// repeated for every change of an unchanged relation (#473). See
	// avroRegistrationValid for the correctness argument; invariant 6 is why
	// the entry is keyed on an exact generation counter rather than on a hash
	// of the schema text. Subscription goroutine only.
	avroRegistered map[uint32]avroRegistration
	// avroGen numbers the schema texts this handler has built. Every call to
	// buildRelationAvro takes the next number, so two relationAvro values are
	// the same texts if and only if their gen is equal (nextAvroGen).
	avroGen uint64

	// widened holds, per relation ID, the columns the catalog declares NOT
	// NULL that this process has seen NULL in (widenForNull). Their Avro
	// field stays ["null", T] for the rest of the process, across Relation
	// messages, so a lagging source does not flip the subject between two
	// versions. createSchema registers a schema (sdkschema.Create; a field so
	// a test can make the registry reject one). Subscription goroutine only.
	widened      map[uint32]map[string]bool
	createSchema func(ctx context.Context, typ cschema.Type, subject string, bytes []byte) (cschema.Schema, error)

	// basePosition holds the position the connector was started with. Its
	// carry-forward fields (currently SnapshotLowWatermarkLSN; DBZ-3 Area 2 will
	// add SchemaHistory) are threaded, unchanged, into every CDC-mode position by
	// buildPosition. Without this, buildPosition would mint a field-sparse
	// Position{Type: CDC, LastLSN} for every record and silently drop those
	// fields the instant the snapshot->CDC handoff completes — see the DBZ-3
	// design doc's "Position carry-forward is an implementation requirement"
	// section (acceptance criterion 11). It is written at construction and may be
	// re-seeded exactly once more at the snapshot->CDC handoff via
	// setBasePositionLowWatermark (see there for why the handoff re-seed is
	// required and why it is race-free). All reads happen on the single
	// subscription goroutine via Handle, which does not start until
	// StartSubscriber; both writes happen before that, so it needs no locking.
	basePosition position.Position

	// schemaDriftPolicy is the configured drift policy (halt unless configured
	// otherwise). Written at construction; read on the subscription goroutine
	// (decideDriftOnDelivery, emitDriftMarker) and nowhere else, so it needs
	// no locking.
	schemaDriftPolicy SchemaDriftPolicy

	// Drift-decision state (DBZ-3 B1; #335). Both maps are read and written
	// only on the subscription goroutine (Handle), so they need no locking.
	//
	// A RelationMessage is NOT a drift decision. pgoutput sends one before the
	// first change of a relation in each decoding session, and on a restart
	// that resumes inside a transaction it re-sends the whole transaction, so
	// it replays Relation messages with the shape the table had at that point
	// (the historic catalog), including shapes older than the one the
	// checkpoint already records. The subscription then skips the changes the
	// checkpoint covers (internal.ResumePoint), but their Relation messages
	// still arrive. Deciding drift on the Relation message would read a
	// replayed pre-ALTER shape as a change made while the connector was down
	// and halt, even under evolve (#335). The decision is therefore made on
	// the first change of the relation that is actually delivered to this
	// handler, against the shape that change is decoded with: a shape that
	// only precedes already-delivered (skipped) changes is never evaluated.
	//
	//   - undecidedRelations holds the IDs of relations whose cached shape has
	//     arrived but has not yet been decided by a delivered change.
	//   - seenShapes holds every shape this process has seen per relation ID,
	//     by column-set hash, including replayed ones. It is the diff base:
	//     when the last durable shape's hash is here, its columns are known
	//     exactly (the hash covers the same identity the diff compares), so
	//     the drift gets a full column diff. Pruned to the accepted shape on
	//     every accepted decision, so it holds at most the shapes sighted
	//     since the last decision.
	//
	// seenShapes is keyed by position.ShortHashColumnSet, the one hash form the
	// handler uses at every site (the seenShapes key, RecordSchemaVersion and
	// its skip check, classifyDrift, skipAfterDriftMarker, the halt message,
	// the marker metadata and the logs). A long hash is computed only inside
	// SchemaVersion.Matches, when the stored hash is long. Mixing the forms
	// would make the classifyDrift lookup always miss, so every in-process
	// drift would read as driftAcrossRestart: no column diff, and evolve would
	// halt on additive changes.
	undecidedRelations map[uint32]struct{}
	seenShapes         map[uint32]map[string]*pglogrepl.RelationMessage

	// firstSeenLSN holds, per table, the LSN where the table's current shape
	// was first seen. It is memory only: a version 6 position does not carry
	// it. It is filled from the resume position (NormalizeSchemaHistory) and
	// when a shape is recorded in this run, and read only for the drift-halt
	// message and its log. After a restart from a version 6 position it has no
	// entry and the message omits that clause. Subscription goroutine only.
	firstSeenLSN map[string]string

	// Drift-halt state (DBZ-3 B1, D3). The invariant: the halt error is
	// surfaced only after the marker record has been acked, because the engine
	// persists a record's position before acking it — an acked marker is proof
	// the new schema shape is checkpointed, which is exactly what makes a
	// restart an approval rather than a rollback.
	//
	// The SDK's batch middleware can run raw ReadN and raw Ack on different
	// goroutines, so the state lives here, on the handler, and each field has
	// exactly one writer:
	//
	//   - driftMarkerLSN is written on the subscription goroutine
	//     (emitDriftMarker, BEFORE the marker is queued) and read on the engine
	//     goroutine (CDCIterator.Ack -> maybeArmDriftHalt, the D4 skip checks,
	//     and the F6 marker-preference selects). 0 means no marker is pending.
	//     The marker is emitted by the delivered change that decided the
	//     drift, at that change's LSN and key: pgoutput delivers
	//     RelationMessage with XLogData.WALStart == 0 (verified 2026-08-29), so
	//     the relation message has no usable position (D1 deviation,
	//     documented in the B1 design doc's AC evidence).
	//   - driftMarkerKey is the marker's change key (transaction commit LSN,
	//     ordinal): the key of the change that triggered it. It is a plain
	//     field written by emitDriftMarker BEFORE the atomic store to
	//     driftMarkerLSN and read by maybeArmDriftHalt only after that atomic
	//     is observed non-zero, so the store/load pair orders the write before
	//     the read (same scheme as driftHaltErr). The halt arms on this key,
	//     never on the LSN: see maybeArmDriftHalt. It is the deciding change's
	//     key, not the key in the marker's position, which is the predecessor
	//     (#338).
	//   - driftMarkerPos is the marker's parsed position, written next to
	//     driftMarkerKey under the same ordering. The marker's position key is
	//     the deciding change's predecessor, which the previous record's
	//     position can share, so an ack is recognized as the marker's by the
	//     position's content, not its key (see maybeArmDriftHalt).
	//   - driftHaltArmed is written on the engine goroutine (Ack ->
	//     maybeArmDriftHalt) and read on the engine goroutine (NextN). It gates
	//     surfacing the error.
	//   - driftHaltErr is written by emitDriftMarker before driftMarkerLSN is
	//     published, and read only after driftHaltArmed is observed set; the
	//     sequentially-consistent atomic store/load orders the plain write
	//     before the read.
	//   - driftHaltCh is closed once, by the arming ack, to wake a NextN that
	//     is already blocked waiting for the marker's batch (F6) — without it,
	//     a halted pipeline whose read-ahead goroutine is inside one long
	//     NextN call would never see the error.
	//
	// No locks (D8): the atomics above order every read after its write.
	driftMarkerLSN atomic.Uint64
	driftMarkerKey internal.ChangeKey
	driftMarkerPos position.Position
	driftHaltArmed atomic.Bool
	driftHaltErr   error
	driftHaltCh    chan struct{}

	// driftWarn* back the "marker still unacked" warning. afterFunc is
	// time.AfterFunc outside tests. The timer is created on the subscription
	// goroutine and stopped from the engine goroutine (arming ack, Teardown),
	// so it sits behind a mutex; driftWarnStopped also silences a callback that
	// is already running when the timer is stopped.
	afterFunc        func(d time.Duration, f func()) timerStopper
	driftWarnMu      sync.Mutex
	driftWarnTimer   timerStopper
	driftWarnStopped atomic.Bool

	// changeKey returns the key of the change being handled (see
	// internal.Subscription.CurrentChange). Set once before the subscription
	// starts and called only from Handle, on the subscription goroutine. Nil
	// in tests that drive the handler without a subscription; positions then
	// carry no key and resume with the legacy rule.
	changeKey func() internal.ChangeKey
	// txInfo returns the xid and commit timestamp of the transaction being
	// handled (internal.Subscription.CurrentTx), under the same rules as
	// changeKey. Nil without a subscription.
	txInfo func() (uint32, time.Time)

	// resumeKeyChangeDelete is the change key of the start position when that
	// position is the delete of a key change (position.Position.KeyChangeDelete,
	// #553), and the zero key otherwise. The first change the stream then
	// delivers must be that key change, and only its create is still owed
	// (takeKeyChangeResume). Set before the subscription starts; read and
	// cleared only on the subscription goroutine.
	resumeKeyChangeDelete internal.ChangeKey
	// createOnlyAfter is resumeKeyChangeDelete while handleUpdate handles the
	// change takeKeyChangeResume matched to it (its delete was acked before
	// the restart), and the zero key otherwise.
	createOnlyAfter internal.ChangeKey

	// afterMarkerQueued is a test seam, nil in production. emitDriftMarker
	// calls it immediately after the marker has been handed to the batch
	// channel, on the subscription goroutine. A test uses it to deliver the
	// marker's ack at the exact instant the engine could in production, since
	// the flush timer and the batch-size flush both hand the marker over
	// without any further involvement of the subscription goroutine.
	afterMarkerQueued func()

	// dbz builds the records in the Debezium mode; nil in the default mode,
	// where every record is built from pgx values as before. Set before the
	// subscription starts and used only on the subscription goroutine.
	dbz *debezium.Builder
}

// SetCompositeKeys sets the composite primary keys of the captured tables, by
// table name as tableName gives it. It must be called before the
// subscription starts.
func (h *CDCHandler) SetCompositeKeys(keys map[string][]string, pkConstraints map[string]uint32) {
	h.compositeKeys = keys
	h.pkConstraints = pkConstraints
}

// avroKeyColumns returns the columns of the Avro key schema of table. A table
// with no key resolved keeps the one empty name it always had.
func (h *CDCHandler) avroKeyColumns(table string) []string {
	if cols, ok := h.compositeKeys[table]; ok {
		return cols
	}
	return []string{h.tableKeys[table]}
}

// ErrorCodeKeyChangeUnsupported prefixes the error returned when an UPDATE
// changes a key column of a composite table and the configured remedy is the
// default, to stop (CDCHandler.keyChange). See the design document
// 20261216-composite-primary-keys.md, section 8.
const ErrorCodeKeyChangeUnsupported = "postgres.source.key_change_unsupported"

// checkRelationKey stops the source when the primary key of a composite table
// is no longer the one the pipeline keys on. It runs for every RelationMessage
// of such a table, before the first change of the new shape is built, and
// Postgres re-sends the message after a PK-only change.
//
// The catalog read is the check (loadKeyColumns, the current catalog): the
// replica identity flags of pgoutput are the primary key under DEFAULT but the
// index's columns under USING INDEX, so a PK change under a covering index
// leaves them as they were (verified on Postgres 17.5). The flags are a
// cross-check, and the only point-in-time one: under DEFAULT they come from
// the WAL, where the catalog read is "as of now". A PK changed and changed
// back before the pipeline reads the first row of the intermediate shape
// passes the catalog read, so the constraint OID is compared too. It runs for
// every captured table, single-column included; only the flag cross-check is
// composite-only.
func (h *CDCHandler) checkRelationKey(ctx context.Context, rel *pglogrepl.RelationMessage) error {
	table := h.tableName(rel)
	cols, composite := h.compositeKeys[table]
	if !composite {
		if k := h.tableKeys[table]; k != "" {
			cols = []string{k}
		}
	}
	if len(cols) == 0 {
		return nil
	}
	var flagged []string
	var mismatch bool
	if composite {
		for _, c := range rel.Columns {
			if c.Flags&1 != 0 {
				flagged = append(flagged, c.Name)
			}
		}
		switch rel.ReplicaIdentity {
		case 'd':
			mismatch = len(flagged) != len(cols) || !containsAll(flagged, cols)
		case 'i':
			mismatch = !containsAll(flagged, cols)
		}
	}
	current := flagged
	if h.loadPrimaryKey != nil {
		pk, err := h.loadPrimaryKey(ctx, rel.RelationID)
		current = pk.Columns
		if err != nil {
			// Invariant 3: a key that cannot be verified is not assumed.
			return fmt.Errorf("%s: cannot verify the primary key of table %q: %w", ErrorCodePrimaryKeyChanged, table, err)
		}
		// Invariant 3: records keyed by columns that are not the table's
		// key cannot be applied downstream.
		// guard: relation-pk-matches-catalog tests=^TestCDCHandler_CompositeKeyCatalogReread$
		if !slices.Equal(current, cols) {
			mismatch = true
		}
		// Invariant 3: the same columns are not the same key when the
		// constraint was dropped and added again; a change and a revert
		// leaves a new constraint OID that no replica identity flag shows.
		// guard: relation-pk-oid-matches tests=^TestCDCHandler_CompositeKeyCatalogReread$
		if want, stamped := h.pkConstraints[table]; stamped && pk.ConstraintOID != want {
			mismatch = true
		}
	}
	// Invariant 3: the identity key flags, point-in-time under DEFAULT.
	// guard: relation-key-flags-match tests=^TestCDCHandler_CompositeKeyChangedMidRunHalts$
	if mismatch {
		return fmt.Errorf("%s: the primary key of table %q is now %q (replica identity key %q), or is not the constraint the pipeline started with, "+
			"and the pipeline's key for it is %q. "+
			"The primary key was changed while the pipeline ran. "+
			"Fix: restore the primary key, or re-snapshot the table (a new pipeline, or reset the position); "+
			"the destination upserts, so re-delivery is idempotent",
			ErrorCodePrimaryKeyChanged, table, current, flagged, cols)
	}
	return nil
}

// backfillFromOldRow copies into newValues the columns of the full old row that
// the new tuple left out, and returns rawJSON with the ones that were base64.
func backfillFromOldRow(oldValues, newValues map[string]any, rawJSON, rawJSONBefore []string) []string {
	for col, oldVal := range oldValues {
		if _, ok := newValues[col]; !ok {
			// Invariant 6: a copy, so After does not share the value with
			// Before (#425).
			newValues[col] = types.CloneValue(oldVal)
			// Invariant 6: a base64 value taken from the old row stays
			// named as one in After.
			// guard: logrepl-json-backfill-named tests=^TestHandler_JSONRawBytes_Base64$
			if slices.Contains(rawJSONBefore, col) {
				rawJSON = append(rawJSON, col)
			}
		}
	}
	return rawJSON
}

// oldKeyOf returns the old key, in the form carried in the record metadata
// (types.MetadataOldKey: key column to the text of its old value, as pgoutput
// sent it) and the check that binds it to the new key (types.MetadataKeyCheck: the
// text of the new key),
// of an UPDATE that changes a primary key column; both are empty when the key is
// unchanged. It compares the key columns' values (the comparison the Debezium
// mode uses), not the presence of an old tuple: USING INDEX sends a K tuple and
// FULL an O tuple for updates that leave the key alone. It runs for
// single-column and composite tables alike.
//
// The record then carries the old key, so the destination deletes the row under
// it and upserts the new one in one transaction (#386). Where the old key cannot
// be carried the source stops with ErrorCodeKeyChangeUnsupported instead of
// emitting an update that leaves the row under its old key:
//
//   - the old tuple has no text value for a key column (NULL, unchanged, binary).
//     Postgres sends the old key whenever it changes under DEFAULT (K), USING
//     INDEX (K, the index covers the key, checked at Open) and FULL (O), and
//     rejects UPDATE under NOTHING on a published table, so this is a guard, not
//     a case that arises;
//   - the primary key is DEFERRABLE: its rows are only unique when the statement
//     ends, so UPDATE t SET id = id + 1 sends 1 to 2 and 2 to 3, and deleting
//     the old key 2 would delete the row just written under 2;
//   - a key column's type is not one keyTypeCarried accepts (a float, an
//     array), or its text is not valid UTF-8 (a JSON string cannot carry it
//     exactly);
//   - the new row lacks a column (an unchanged TOASTed value that DEFAULT and
//     USING INDEX do not send and FULL backfills): deleting the old row and
//     inserting the new one would lose that value.
func (h *CDCHandler) oldKeyOf(ctx context.Context, rel *pglogrepl.RelationMessage, msg *pglogrepl.UpdateMessage, newValues map[string]any, lsn pglogrepl.LSN) (oldKey map[string]string, check string, err error) {
	table := h.tableName(rel)
	cols := h.compositeKeys[table]
	if len(cols) == 0 {
		if k := h.tableKeys[table]; k != "" {
			cols = []string{k}
		}
	}
	if len(cols) == 0 || msg.OldTuple == nil || msg.NewTuple == nil {
		return nil, "", nil
	}
	idx := make([]int, 0, len(cols))
	for _, c := range cols {
		i := slices.IndexFunc(rel.Columns, func(rc *pglogrepl.RelationMessageColumn) bool { return rc.Name == c })
		if i < 0 {
			return nil, "", nil // the relation check reports a key that is not in the table
		}
		idx = append(idx, i)
	}
	if !debezium.TupleKeyChanged(idx, msg.OldTuple, msg.NewTuple) {
		return nil, "", nil
	}
	// Invariant 3: a key shifted through keys that are still taken (a deferrable
	// primary key) cannot be applied one record at a time.
	// guard: key-change-deferrable-pk tests=^TestCDCHandler_KeyChangeOldKey$
	if h.deferrablePK[table] {
		return nil, "", stopOnKeyChange(table, cols, lsn, h.lastTXLSN,
			"the primary key is DEFERRABLE, so its rows are only unique when the statement ends and the key changes of one statement cannot be applied one record at a time")
	}
	old := make(map[string]string, len(cols))
	for n, c := range cols {
		i := idx[n]
		reason := ""
		switch {
		case i >= len(msg.OldTuple.Columns) || msg.OldTuple.Columns[i].DataType != pglogrepl.TupleDataTypeText:
			reason = fmt.Sprintf("the old tuple carries no text value for the key column %q", c)
		case !h.keyTypeCarried(ctx, rel.Columns[i].DataType):
			reason = h.uncarriedKeyTypeReason(ctx, c, rel.Columns[i])
		case !utf8.Valid(msg.OldTuple.Columns[i].Data):
			reason = fmt.Sprintf("the old value of the key column %q is not valid UTF-8", c)
		}
		// Invariant 3: a key change is never delivered as a plain update, which
		// leaves the row under its old key at the destination (#386).
		// guard: key-change-old-key-undeterminable tests=^TestCDCHandler_KeyChangeOldKey$
		if reason != "" {
			return nil, "", stopOnKeyChange(table, cols, lsn, h.lastTXLSN, reason)
		}
		old[c] = string(msg.OldTuple.Columns[i].Data)
	}
	// Invariant 6: the delete of the old row and the insert of the new one must
	// not lose an unchanged value the new tuple did not send.
	// guard: key-change-toast-omitted tests=^TestCDCHandler_KeyChangeOldKey$
	if missing := columnMissingFrom(rel, newValues); missing != "" {
		return nil, "", stopOnKeyChange(table, cols, lsn, h.lastTXLSN,
			fmt.Sprintf("the new row has no value for the column %q (an unchanged TOASTed value, which only REPLICA IDENTITY FULL backfills)", missing))
	}
	typeNames, err := h.keyTypeNamesOf(ctx, rel, idx)
	if err != nil {
		return nil, "", stopOnKeyChange(table, cols, lsn, h.lastTXLSN, fmt.Sprintf("the type of a key column cannot be read: %v", err))
	}
	check, err = keyCheckOf(cols, func(n int) string {
		// The new tuple's text for the column; an unchanged TOASTed key column is
		// read from the old tuple (it did not change).
		col := msg.NewTuple.Columns[idx[n]]
		if col.DataType != pglogrepl.TupleDataTypeText {
			col = msg.OldTuple.Columns[idx[n]]
		}
		return string(col.Data)
	}, func(n int) keyTypeNames { return typeNames[n] })
	if err != nil {
		return nil, "", fmt.Errorf("failed to encode the key check: %w", err)
	}
	return old, check, nil
}

// uncarriedKeyTypeReason says why the old value of key column c cannot be carried:
// its type is not one of oldKeyTypes (nor an enum, nor a domain over one). It names
// the type as format_type writes it when the catalog can say, and the OID when
// not. The error code stays the same; only this text names the rule.
func (h *CDCHandler) uncarriedKeyTypeReason(ctx context.Context, c string, rc *pglogrepl.RelationMessageColumn) string {
	typ := fmt.Sprintf("with OID %d", rc.DataType)
	if n, err := h.keyTypeName(ctx, rc.DataType, rc.TypeModifier); err == nil && n.Name != "" {
		typ = n.Name
	}
	return fmt.Sprintf("the key column %q has the type %s, which is not one of the types whose old value can be carried "+
		"(boolean, bytea, name, integers, oid, numeric, text, character(n) and character varying, uuid, date, time, timestamp, interval, "+
		"enums, and domains over these); a float, an array or any other type stops a key-changing update", c, typ)
}

// columnMissingFrom returns the first column of rel that values has no entry for,
// or "".
func columnMissingFrom(rel *pglogrepl.RelationMessage, values map[string]any) string {
	for _, rc := range rel.Columns {
		if _, present := values[rc.Name]; !present {
			return rc.Name
		}
	}
	return ""
}

// keyTypeNames is the source type of each key column (rel.Columns[idx[n]]).
func (h *CDCHandler) keyTypeNamesOf(ctx context.Context, rel *pglogrepl.RelationMessage, idx []int) ([]keyTypeNames, error) {
	names := make([]keyTypeNames, len(idx))
	for n, i := range idx {
		var err error
		if names[n], err = h.keyTypeName(ctx, rel.Columns[i].DataType, rel.Columns[i].TypeModifier); err != nil {
			return nil, fmt.Errorf("column %q: %w", rel.Columns[i].Name, err)
		}
	}
	return names, nil
}

// stopOnKeyChange stops the source with a code and says how to go on, because
// the change replays on every restart. It is the case where the old key cannot
// be determined or carried (oldKeyOf).
func stopOnKeyChange(table string, cols []string, lsn, txLSN pglogrepl.LSN, reason string) error {
	where := fmt.Sprintf("WAL LSN %s", lsn)
	skip := "advance the slot past that transaction"
	if txLSN != 0 {
		where = fmt.Sprintf("WAL LSN %s, in the transaction that commits at LSN %s", lsn, txLSN)
		skip = fmt.Sprintf("advance the slot past that transaction with pg_replication_slot_advance('<slot>', '%s') (see the README, \"Delete With a Missing Key\")", nextLSN(txLSN))
	}
	return fmt.Errorf("%s: an update on table %q (%s) changed a column of its primary key %q, and its old key cannot be carried: %s. "+
		"Delivered as a plain update it would leave the row under its old key at the destination (#386), so the source stops. "+
		"Fix: stop the pipeline, %s (this skips every change in the transaction, not only the update), "+
		"apply the change in the destination by hand (delete the old key, upsert the new row); or re-snapshot the table (a new pipeline, or reset the position)",
		ErrorCodeKeyChangeUnsupported, table, where, cols, reason, skip)
}

func containsAll(have, want []string) bool {
	for _, w := range want {
		if !slices.Contains(have, w) {
			return false
		}
	}
	return true
}

func NewCDCHandler(
	ctx context.Context,
	rs *internal.RelationSet,
	tableKeys map[string]string,
	out chan<- []opencdc.Record,
	withAvroSchema bool,
	batchSize int,
	flushInterval time.Duration,
	startPosition position.Position,
	schemaDriftPolicy SchemaDriftPolicy,
) *CDCHandler {
	// Normalize a copy of the history the connector resumed from: one entry per
	// table, no first_seen_lsn (the LSN moves to memory). startPosition's map is
	// shared with the caller (cdc.go keeps it in CDCConfig.StartPosition), so it
	// is never modified here.
	history, firstSeen, trimmed := position.NormalizeSchemaHistory(startPosition.SchemaHistory)
	startPosition.SchemaHistory = history
	if firstSeen == nil {
		firstSeen = make(map[string]string)
	}
	if trimmed > 0 {
		sdk.Logger(ctx).Debug().
			Int("entries_trimmed", trimmed).
			Int("tables", len(history)).
			Msg("trimmed the resumed schema history to one entry per table")
	}

	h := &CDCHandler{
		tableKeys:         tableKeys,
		relationSet:       rs,
		recordBatch:       make([]opencdc.Record, 0, batchSize),
		out:               out,
		stopCh:            make(chan struct{}),
		withAvroSchema:    withAvroSchema,
		keySchemas:        make(map[string]cschema.Schema),
		payloadSchemas:    make(map[string]cschema.Schema),
		avroTexts:         make(map[uint32]relationAvro),
		avroRegistered:    make(map[uint32]avroRegistration),
		widened:           make(map[uint32]map[string]bool),
		createSchema:      sdkschema.Create,
		batchSize:         batchSize,
		flushInterval:     flushInterval,
		basePosition:      startPosition,
		schemaDriftPolicy: schemaDriftPolicy,
		driftHaltCh:       make(chan struct{}),
		afterFunc: func(d time.Duration, f func()) timerStopper {
			return time.AfterFunc(d, f)
		},

		undecidedRelations: make(map[uint32]struct{}),
		seenShapes:         make(map[uint32]map[string]*pglogrepl.RelationMessage),
		firstSeenLSN:       firstSeen,
	}

	go h.scheduleFlushing(ctx)

	return h
}

func (h *CDCHandler) scheduleFlushing(ctx context.Context) {
	ticker := time.NewTicker(h.flushInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-h.stopCh:
			return
		case <-ticker.C:
			h.flush(ctx)
		}
	}
}

// Stop releases every flush that is blocked sending on the output channel and
// stops the flush timer. Records not yet handed to the consumer are not sent,
// and nothing is acked, so they are redelivered from the slot after a restart
// (at-least-once). Safe to call more than once and from any goroutine.
func (h *CDCHandler) Stop() {
	h.stopOnce.Do(func() { close(h.stopCh) })
}

func (h *CDCHandler) flush(ctx context.Context) {
	h.recordBatchLock.Lock()
	defer h.recordBatchLock.Unlock()

	if len(h.recordBatch) == 0 {
		return
	}

	select {
	case <-ctx.Done():
		sdk.Logger(ctx).Warn().
			Err(ctx.Err()).
			Int("records", len(h.recordBatch)).
			Msg("CDCHandler flushing records cancelled")
	case <-h.stopCh:
		// Teardown began and nobody reads out any more. The batch stays in
		// recordBatch, never sent and never acked, so its records are
		// redelivered from the last acked position after a restart.
	case h.out <- h.recordBatch:
		sdk.Logger(ctx).Debug().
			Int("records", len(h.recordBatch)).
			Msg("CDCHandler sending batch of records")
		h.recordBatch = make([]opencdc.Record, 0, h.batchSize)
	}
}

// Handle is the handler function that receives all logical replication messages.
// Returns non-zero LSN when a record was emitted for the message.
func (h *CDCHandler) Handle(ctx context.Context, m pglogrepl.Message, lsn pglogrepl.LSN) (pglogrepl.LSN, error) {
	sdk.Logger(ctx).Trace().
		Str("lsn", lsn.String()).
		Str("messageType", m.Type().String()).
		Msg("handler received pglogrepl.Message")

	if err := h.takeKeyChangeResume(m, lsn); err != nil {
		return 0, err
	}
	switch m := m.(type) {
	case *pglogrepl.RelationMessage:
		// Cache the shape so the changes that follow can be decoded. The drift
		// decision waits for the first delivered change that uses it (#335;
		// see decideDriftOnDelivery). The marker that decision may emit rides
		// that change's LSN, which makes the subscription record the marker's
		// change key as the last emitted one, and keep it there for the changes
		// D4 then skips (see the invariant at the emitted assignment in
		// internal/subscription.go).
		// The verdict is kept for the first change of the relation, after
		// checkTable has decided which table the relation is (two relations can
		// answer to one configured name, and that has its own error).
		if err := h.checkRelationKey(ctx, m); err != nil {
			if h.keyErrs == nil {
				h.keyErrs = make(map[uint32]error)
			}
			h.keyErrs[m.RelationID] = err
		} else {
			delete(h.keyErrs, m.RelationID)
		}
		h.typeNames = nil // a column's type may have changed
		h.handleRelation(m)
		if h.dbz != nil {
			h.dbz.Relation(m)
		}
		return 0, nil
	case *pglogrepl.InsertMessage:
		if err := h.handleInsert(ctx, m, lsn); err != nil {
			return 0, fmt.Errorf("logrepl handler insert: %w", err)
		}
		return lsn, nil
	case *pglogrepl.UpdateMessage:
		if err := h.handleUpdate(ctx, m, lsn); err != nil {
			return 0, fmt.Errorf("logrepl handler update: %w", err)
		}
		return lsn, nil
	case *pglogrepl.DeleteMessage:
		if err := h.handleDelete(ctx, m, lsn); err != nil {
			return 0, fmt.Errorf("logrepl handler delete: %w", err)
		}
		return lsn, nil
	case *pglogrepl.TruncateMessage:
		// Invariant 3 (#344): no record can carry a TRUNCATE (OpenCDC has no
		// truncate operation, and the Debezium mode emits no truncate event),
		// so skipping it leaves the truncated rows in the destination. The
		// stream stops here unless logrepl.allowTruncateSkip: the error
		// returns before anything at or past this LSN is emitted or acked,
		// so a restart reaches the same TRUNCATE again.
		// guard: logrepl-truncate-refused tests=^TestHandler_Truncate_RefusedByDefault$|^TestSource_Truncate_RefusedByDefault$ pkgs=./
		if !h.allowTruncateSkip {
			return 0, h.truncateRefusedError(m, lsn)
		}
		h.warnTruncate(ctx, m, lsn)
		return 0, nil
	case *pglogrepl.BeginMessage:
		h.lastTXLSN = m.FinalLSN
		if h.dbz != nil {
			h.dbz.Begin(m)
		}
	case *pglogrepl.CommitMessage:
		if h.lastTXLSN != 0 && h.lastTXLSN != m.CommitLSN {
			return 0, fmt.Errorf("out of order commit %s, expected %s", m.CommitLSN, h.lastTXLSN)
		}
		if h.dbz != nil {
			h.dbz.Commit(m)
		}
	}

	return 0, nil
}

// SetJSONPolicy sets what the handler and its relation set do with json text
// that is not valid UTF-8 (json.invalidUTF8). Call it before the first
// message; without it the default, base64, applies.
func (h *CDCHandler) SetJSONPolicy(p *types.JSONPolicy) {
	h.json = p
	h.relationSet.SetJSONPolicy(p)
}

// SetTableNamespaces sets the relation each configured table resolved to,
// keyed by the configured name (ResolveTableNamespaces). Call it before the
// first message.
func (h *CDCHandler) SetTableNamespaces(m map[string]ConfiguredTable) {
	h.tableNamespaces = m
	h.tableOIDs = nil
	if m != nil {
		h.tableOIDs = make(map[uint32]string, len(m))
		for name, t := range m {
			h.tableOIDs[t.OID] = name
		}
	}
}

// tableName is the name of rel's table in its records: their
// opencdc.collection, the key column lookup (tableKeys) and the Avro subjects
// <name>_payload and <name>_key.
//
// For a configured table it is the configured name, which is also the name
// the snapshot gives the table's records. The connector resolves a configured
// name as one quoted identifier through the session's search_path, so it is
// the relation's name exactly, and the snapshot and CDC records of a table
// carry the same collection, key and subjects.
//
// A relation is a configured table when its OID (RelationID) is the one the
// name resolved to at iterator start and its name is still the configured
// one, so a table moved with ALTER TABLE ... SET SCHEMA while the pipeline
// runs keeps its configured name and key column, and its deletes keep the
// null-key check (invariant 3). A renamed table is not matched by OID: in a
// rename-and-swap (T to T_old, T_new to T) the retired T_old would otherwise
// take T's collection and key, and its deletes would remove live rows of T
// downstream. Failing the OID match, a relation is a configured table when
// its (namespace, name) is the resolved one: a table dropped and created
// again under the same name has a new OID. checkTable refuses two live
// relations that both match one configured name.
//
// Any other relation is named "<schema>.<table>": a table renamed while the
// pipeline runs, or a table the tables setting does not name, which only a
// publication wider than the setting streams (one that already existed under
// logrepl.publicationName and that the connector reused, or in Debezium
// import mode one that covers more of Debezium's tables). With the bare name, a
// same-name table in another schema would take the configured table's
// collection, key column and subjects, and its rows would be merged into that
// table downstream (#424). Invariant 6: a record never claims to come from a
// table it does not come from.
func (h *CDCHandler) tableName(rel *pglogrepl.RelationMessage) string {
	if h.tableNamespaces == nil {
		return rel.RelationName
	}
	if name, ok := h.tableOIDs[rel.RelationID]; ok && name == rel.RelationName {
		return name
	}
	if t, ok := h.tableNamespaces[rel.RelationName]; ok && t.Namespace == rel.Namespace {
		return rel.RelationName
	}
	return rel.Namespace + "." + rel.RelationName
}

// ErrorCodeConfiguredTableAmbiguous prefixes the error returned when two
// relations both match one configured table in the same run (checkTable).
const ErrorCodeConfiguredTableAmbiguous = "postgres.source.configured_table_ambiguous"

// checkTable runs before a change of rel is turned into a record.
//
// It refuses a change when another relation has already been named after
// the same configured table in this run from a different schema: the
// configured table was moved with ALTER TABLE ... SET SCHEMA (matched by OID)
// and a new table took its place under the configured name (matched by
// name), or the other way round. Both would carry the configured collection
// and key column, and one table's deletes and upserts would be applied to the
// other downstream (#424, invariant 6). A table dropped and created again in
// the same schema has a new OID but is not refused: the old one is gone. The
// refusal does not recur on restart: the name is resolved again, to the table
// that holds it then, and the other is named "<schema>.<table>".
//
// It also logs, once per relation and process, that the publication streams
// a table that is not a configured table, and the collection its records
// carry.
func (h *CDCHandler) checkTable(ctx context.Context, rel *pglogrepl.RelationMessage) error {
	if h.tableNamespaces == nil {
		return nil
	}
	name := h.tableName(rel)
	if _, configured := h.tableNamespaces[name]; configured {
		if h.configuredSeen == nil {
			h.configuredSeen = make(map[string]map[uint32]string)
		}
		seen := h.configuredSeen[name]
		if seen == nil {
			seen = make(map[uint32]string)
			h.configuredSeen[name] = seen
		}
		for oid, ns := range seen {
			// guard: logrepl-configured-table-ambiguous tests=^TestHandler_Collection_TwoRelationsOneConfiguredNameHalts$
			if oid != rel.RelationID && ns != rel.Namespace {
				return fmt.Errorf("%s: two tables match the configured table %q in this run: %s.%s (relation %d) "+
					"and %s.%s (relation %d); the table was moved to another schema while the pipeline ran and "+
					"another table took its name. Nothing was emitted for this change. Fix: restart the pipeline; "+
					"%q is then resolved again through search_path, and the other table's records carry its "+
					"schema-qualified name. The table that holds the name after the restart was never snapshotted, "+
					"so only its changes from now on are delivered, not its existing rows. To deliver those, "+
					"re-snapshot: stop the pipeline, delete the source connector and create it again so it has no "+
					"position (snapshotMode initial reads every configured table again, so the destination must "+
					"tolerate duplicates), or read only that table with a separate source connector "+
					"(tables: %q, snapshotMode: initial, its own logrepl.slotName and logrepl.publicationName)",
					ErrorCodeConfiguredTableAmbiguous, name, ns, name, oid, rel.Namespace, rel.RelationName, rel.RelationID, name, name)
			}
		}
		seen[rel.RelationID] = rel.Namespace
		return nil
	}
	if h.unconfiguredWarned[name] {
		return nil
	}
	if h.unconfiguredWarned == nil {
		h.unconfiguredWarned = make(map[string]bool)
	}
	h.unconfiguredWarned[name] = true
	sdk.Logger(ctx).Warn().
		Str("code", WarnCodeUnconfiguredTable).
		Str("table", name).
		Str("collection", name).
		Msg("the publication streams a table that is not a configured table (not in the tables setting, or renamed " +
			"while the pipeline runs); its records carry the schema-qualified collection, no snapshot and no key. " +
			"Fix: use a publication that covers only the configured tables (logrepl.publicationName), or add the " +
			"table to tables if it should be read")
	return nil
}

// WarnCodeUnconfiguredTable is the code of the warning logged when the
// publication streams a table that is not in the tables setting (see
// CDCHandler.tableName).
const WarnCodeUnconfiguredTable = "postgres.source.unconfigured_table"

// handleInsert formats a Record with INSERT event data from Postgres and sends
// it to the output channel.
func (h *CDCHandler) handleInsert(
	ctx context.Context,
	msg *pglogrepl.InsertMessage,
	lsn pglogrepl.LSN,
) error {
	if h.skipAfterDriftMarker(ctx, msg.RelationID, lsn) {
		return nil
	}
	if _, marker := h.decideDriftOnDelivery(ctx, msg.RelationID, lsn); marker {
		// D4: the change that decided a halting drift carries the marker
		// instead of its own record (the marker, then nothing).
		return nil
	}

	rel, err := h.relationSet.Get(msg.RelationID)
	if err != nil {
		return fmt.Errorf("failed getting relation %v: %w", msg.RelationID, err)
	}
	if err := h.checkTable(ctx, rel); err != nil {
		return err
	}
	if err := h.keyErrs[rel.RelationID]; err != nil {
		return err
	}

	if h.dbz != nil {
		rec, err := h.dbz.Insert(ctx, msg, lsn)
		return h.emitDebezium(ctx, rec, err, lsn)
	}

	newValues, rawJSON, err := h.relationSet.Values(msg.RelationID, msg.Tuple)
	if err != nil {
		return fmt.Errorf("failed to decode new values: %w", err)
	}

	if err := h.updateAvroSchema(ctx, rel); err != nil {
		return fmt.Errorf("failed to update avro schema: %w", err)
	}
	if err := h.widenForNull(ctx, rel, lsn, newValues); err != nil {
		return err
	}
	h.avroShape(rel, newValues)
	h.warnRawJSON(ctx, rel, newValues, rawJSON)

	rec := sdk.Util.Source.NewRecordCreate(
		h.buildPosition(lsn),
		h.buildRecordMetadata(rel, rawJSON, nil),
		h.buildRecordKey(newValues, h.tableName(rel)),
		h.buildRecordPayload(newValues),
	)
	h.attachSchemas(rec, h.tableName(rel))
	h.addToBatch(ctx, rec)

	return nil
}

// handleUpdate formats a record with UPDATE event data from Postgres and sends
// it to the output channel.
//
//nolint:gocyclo // decode, TOAST backfill, Avro widening and the key change split (#553) each add a branch
func (h *CDCHandler) handleUpdate(
	ctx context.Context,
	msg *pglogrepl.UpdateMessage,
	lsn pglogrepl.LSN,
) error {
	createOnlyAfter := h.createOnlyAfter
	h.createOnlyAfter = internal.ChangeKey{}
	createOnly := createOnlyAfter.Known()
	if h.skipAfterDriftMarker(ctx, msg.RelationID, lsn) {
		return nil
	}
	if _, marker := h.decideDriftOnDelivery(ctx, msg.RelationID, lsn); marker {
		return nil // D4: see handleInsert
	}

	rel, err := h.relationSet.Get(msg.RelationID)
	if err != nil {
		return err
	}
	if err := h.checkTable(ctx, rel); err != nil {
		return err
	}
	if err := h.keyErrs[rel.RelationID]; err != nil {
		return err
	}

	if h.dbz != nil {
		rec, err := h.dbz.Update(ctx, msg, lsn)
		return h.emitDebezium(ctx, rec, err, lsn)
	}

	newValues, rawJSON, err := h.relationSet.Values(msg.RelationID, msg.NewTuple)
	if err != nil {
		return fmt.Errorf("failed to decode new values: %w", err)
	}

	if err := h.updateAvroSchema(ctx, rel); err != nil {
		return fmt.Errorf("failed to update avro schema: %w", err)
	}

	oldValues, rawJSONBefore, err := h.relationSet.Values(msg.RelationID, msg.OldTuple)
	oldErr := err
	if err != nil && h.json.Halts() && msg.OldTupleType == pglogrepl.UpdateMessageTupleTypeOld {
		// Invariant 6: with json.invalidUTF8 halt, json text that is not
		// valid UTF-8 stops the source in a full old row too (REPLICA
		// IDENTITY FULL); Before is not dropped quietly for it. A key-only
		// old tuple ('K') is never emitted (no Before, and the key comes
		// from the new row), so it does not halt the source: halting on a
		// value that is not delivered would stop it on every restart.
		var je *types.JSONNotUTF8Error
		// guard: logrepl-json-halt-old-row tests=^TestHandler_JSONRawBytes_Halt$
		if errors.As(err, &je) {
			return fmt.Errorf("failed to decode old values: %w", err)
		}
	}
	if err != nil {
		// this is not a critical error, old values are optional, just log it
		// we use level "trace" intentionally to not clog up the logs in production
		// The error can carry the row's key, so only its type is logged.
		sdk.Logger(ctx).Trace().Str("error_type", fmt.Sprintf("%T", err)).Msg("could not parse old values from UpdateMessage")
	}

	// Invariant 6: RelationSet.Values omits columns that arrived as unchanged
	// TOASTed values (Postgres sends no data for them) instead of reporting
	// them as NULL. If the old tuple has the real value — which happens with
	// REPLICA IDENTITY FULL, where OldTuple carries the full previous row —
	// backfill it into newValues so the emitted payload reflects the
	// (unchanged) value rather than dropping the field. With the default
	// REPLICA IDENTITY, OldTuple only has key columns, so non-key TOASTed
	// columns stay omitted from newValues; that is the documented fallback,
	// never a silent NULL.
	//
	// Only a full old row ('O') can backfill. A key-only old tuple ('K', sent
	// when the identity columns change under DEFAULT or USING INDEX) carries
	// NULL for every non-identity column, so backfilling from it would turn
	// "unchanged" into a fabricated NULL — exactly what the omission avoids.
	if msg.OldTupleType == pglogrepl.UpdateMessageTupleTypeOld {
		rawJSON = backfillFromOldRow(oldValues, newValues, rawJSON, rawJSONBefore)
	}

	// Invariant 6: an unchanged TOASTed column must not be encoded as NULL.
	// guard: logrepl-avro-unchanged-toast-refused tests=^TestHandler_Avro_UnchangedToastRefused$
	if err := h.requireAllColumns(newValues, rel, lsn); err != nil {
		return err
	}
	if err := h.widenForNull(ctx, rel, lsn, newValues, fullOldRow(msg.OldTupleType, oldValues)); err != nil {
		return err
	}
	oldKey, _, err := h.oldKeyOf(ctx, rel, msg, newValues, lsn)
	if err != nil {
		return err
	}
	// Invariant 3 (#553): the change a resume from a key change's delete
	// owes the create of must be that key change; anything else means the
	// stream is not the one the position was taken from.
	// guard: key-change-resume-not-a-key-change tests=^TestCDCHandler_KeyChangeResume$
	if createOnly && oldKey == nil {
		return keyChangeResumeMismatch(createOnlyAfter, h.currentChangeKey(), lsn,
			"the change is an update that leaves the primary key alone")
	}
	h.avroShape(rel, newValues)
	h.avroShape(rel, oldValues)
	// Invariant 3 (#553): a key change reaches every destination as a delete
	// of the old key and a create of the new one. A single update keyed by the
	// new key leaves the old row in every destination that applies records by
	// key.
	// guard: key-change-split tests=^TestCDCHandler_KeyChangeSplit$|^TestSource_KeyChange_GenericDestination$ pkgs=./
	if oldKey != nil {
		return h.emitKeyChange(ctx, rel, msg, lsn, keyChangeValues{
			oldValues: oldValues, oldErr: oldErr, rawJSONBefore: rawJSONBefore,
			newValues: newValues, rawJSON: rawJSON,
		}, createOnly)
	}
	before := h.buildRecordBefore(msg.OldTupleType, oldValues)
	// guard: logrepl-json-no-before-unnamed tests=^TestHandler_JSONRawBytes_Base64$
	if before == nil {
		rawJSONBefore = nil // no Before, nothing in it to name
	}
	h.warnRawJSON(ctx, rel, newValues, append(slices.Clone(rawJSON), rawJSONBefore...))

	rec := sdk.Util.Source.NewRecordUpdate(
		h.buildPosition(lsn),
		h.buildRecordMetadata(rel, rawJSON, rawJSONBefore),
		h.buildRecordKey(newValues, h.tableName(rel)),
		before,
		h.buildRecordPayload(newValues),
	)
	h.attachSchemas(rec, h.tableName(rel))
	h.addToBatch(ctx, rec)

	return nil
}

// handleDelete formats a record with DELETE event data from Postgres and sends
// it to the output channel. The record always carries the key. It carries a
// Before payload only under REPLICA IDENTITY FULL, where Postgres sends the
// whole old row; see buildRecordBefore.
func (h *CDCHandler) handleDelete(
	ctx context.Context,
	msg *pglogrepl.DeleteMessage,
	lsn pglogrepl.LSN,
) error {
	if h.skipAfterDriftMarker(ctx, msg.RelationID, lsn) {
		return nil
	}
	if _, marker := h.decideDriftOnDelivery(ctx, msg.RelationID, lsn); marker {
		return nil // D4: see handleInsert
	}

	rel, err := h.relationSet.Get(msg.RelationID)
	if err != nil {
		return err
	}
	if err := h.checkTable(ctx, rel); err != nil {
		return err
	}
	if err := h.keyErrs[rel.RelationID]; err != nil {
		return err
	}

	if h.dbz != nil {
		// Invariant 3: the builder refuses a delete whose old tuple does not
		// carry the key (debezium.delete_key_unavailable), as requireDeleteKey
		// does in the default mode.
		rec, err := h.dbz.Delete(ctx, msg, lsn)
		return h.emitDebezium(ctx, rec, err, lsn)
	}

	oldValues, rawJSONBefore, err := h.relationSet.Values(msg.RelationID, msg.OldTuple)
	if err != nil {
		return fmt.Errorf("failed to decode old values: %w", err)
	}

	if err := h.updateAvroSchema(ctx, rel); err != nil {
		return fmt.Errorf("failed to update avro schema: %w", err)
	}
	if err := h.widenForNull(ctx, rel, lsn, fullOldRow(msg.OldTupleType, oldValues)); err != nil {
		return err
	}
	h.avroShape(rel, oldValues)
	// A delete has no After: postgres.json.raw_bytes covers the key, which
	// comes from the old row. Before is only emitted for a full old row.
	var rawJSON []string
	// guard: logrepl-json-delete-key-named tests=^TestHandler_JSONRawBytes_Key$
	if keyColumn := h.tableKeys[h.tableName(rel)]; slices.Contains(rawJSONBefore, keyColumn) {
		rawJSON = []string{keyColumn}
	}
	for _, c := range h.compositeKeys[h.tableName(rel)] {
		if slices.Contains(rawJSONBefore, c) {
			rawJSON = append(rawJSON, c)
		}
	}
	before := h.buildRecordBefore(msg.OldTupleType, oldValues)
	if before == nil {
		rawJSONBefore = nil
	}
	h.warnRawJSON(ctx, rel, oldValues, append(slices.Clone(rawJSON), rawJSONBefore...))

	key := h.buildRecordKey(oldValues, h.tableName(rel))
	// Invariant 3: a delete with a null key cannot be applied downstream (the
	// Postgres destination turns it into `WHERE id IS NULL`, matches nothing
	// and acks), so the row would silently survive. Open refuses tables whose
	// replica identity does not cover the key column; this catches the same
	// condition if the identity is changed while the pipeline runs.
	// guard: logrepl-delete-null-key-refused tests=^TestHandler_Delete_NullKeyHalts$
	if err := h.requireDeleteKey(key, h.tableName(rel), lsn); err != nil {
		return err
	}

	rec := sdk.Util.Source.NewRecordDelete(
		h.buildPosition(lsn),
		h.buildRecordMetadata(rel, rawJSON, rawJSONBefore),
		key,
		before,
	)
	h.attachSchemas(rec, h.tableName(rel))
	h.addToBatch(ctx, rec)

	return nil
}

// addDebeziumRecord stamps a Debezium-mode record with the position the
// default mode would give the same change, then queues it. Positions, acks
// and resume are therefore the default mode's: one record per WAL change,
// at that change's LSN and change key (invariants 1 and 2 hold unchanged).
// No Avro schema is attached; the row schema is in debezium.descriptor.
// emitDebezium adds the record a Debezium builder returned to the batch, or
// returns the builder's error (a refusal halts the source; nothing is added).
func (h *CDCHandler) emitDebezium(ctx context.Context, rec opencdc.Record, err error, lsn pglogrepl.LSN) error {
	if err != nil {
		return err
	}
	h.addDebeziumRecord(ctx, rec, lsn)
	return nil
}

func (h *CDCHandler) addDebeziumRecord(ctx context.Context, rec opencdc.Record, lsn pglogrepl.LSN) {
	rec.Position = h.buildPosition(lsn)
	rec.Metadata.SetReadAt(time.Now())
	h.addToBatch(ctx, rec)
}

// addToBatch the record to the output channel or detect the cancellation of the
// context and return the context error.
func (h *CDCHandler) addToBatch(ctx context.Context, rec opencdc.Record) {
	h.recordBatchLock.Lock()

	h.recordBatch = append(h.recordBatch, rec)
	currentBatchSize := len(h.recordBatch)

	sdk.Logger(ctx).Trace().
		Int("current_batch_size", currentBatchSize).
		Msg("CDCHandler added record to batch")

	h.recordBatchLock.Unlock()

	if currentBatchSize >= h.batchSize {
		h.flush(ctx)
	}
}

// buildRecordMetadata returns the metadata of a change of rel. rawJSON names
// the columns whose value in the Key or After is the base64 of json text that
// is not valid UTF-8, rawJSONBefore those in Before (types.JSONPolicy).
func (h *CDCHandler) buildRecordMetadata(rel *pglogrepl.RelationMessage, rawJSON, rawJSONBefore []string) map[string]string {
	m := map[string]string{
		opencdc.MetadataCollection: h.tableName(rel),
	}
	// Invariant 6: every base64 value is named, so a consumer decodes exactly
	// those and never mistakes one for JSON text.
	if v, ok := types.JSONRawBytesMetadata(rawJSON); ok {
		m[types.MetadataJSONRawBytes] = v
	}
	if v, ok := types.JSONRawBytesMetadata(rawJSONBefore); ok {
		m[types.MetadataJSONRawBytesBefore] = v
	}

	return m
}

// warnRawJSON logs, once per table and column, that columns held json text
// that is not valid UTF-8 and were emitted as base64. The row is named by its
// key column and a salted hash, never by a value.
func (h *CDCHandler) warnRawJSON(ctx context.Context, rel *pglogrepl.RelationMessage, values map[string]any, columns []string) {
	if len(columns) == 0 {
		return
	}
	row := ""
	if keyColumn := h.tableKeys[h.tableName(rel)]; keyColumn != "" {
		row = pginternal.RowRef(map[string]any{keyColumn: values[keyColumn]})
	} else if cols, ok := h.compositeKeys[h.tableName(rel)]; ok {
		row = compositeRowRef(cols, values)
	}
	h.json.WarnRawBytes(sdk.Logger(ctx), "cdc", h.tableName(rel), row, columns)
}

// buildRecordKey takes the values from the message and extracts the key that
// matches the configured keyColumnName.
func (h *CDCHandler) buildRecordKey(values map[string]any, table string) opencdc.Data {
	if cols, ok := h.compositeKeys[table]; ok {
		// A composite key is the same map a single-column key is, with one
		// entry per key column (invariant 6: each value is its own copy).
		key := make(opencdc.StructuredData, len(cols))
		for _, c := range cols {
			if v, ok := values[c]; ok {
				key[c] = types.CloneValue(v)
			}
		}
		return key
	}
	keyColumn := h.tableKeys[table]
	key := make(opencdc.StructuredData, 1)
	if v, ok := values[keyColumn]; ok {
		// Invariant 6: the key owns its value; the payload holds the same
		// column (#425).
		key[keyColumn] = types.CloneValue(v)
	}
	return key
}

// buildRecordBefore returns the Before payload of an UPDATE or DELETE.
//
// Postgres sends the old row in one of two shapes. 'O' (REPLICA IDENTITY FULL)
// is the whole previous row, and is emitted as Before unchanged. 'K' (DEFAULT
// or USING INDEX) carries only the identity columns; pgoutput still sends
// every column, with NULL for the rest. Emitting that as Before would report
// NULL for columns that were not NULL (invariant 6), and under Avro the SDK
// encodes Before against the table's payload schema, where those columns are
// not nullable, so the encode fails and the source halts on every restart
// (conduit-connector-postgres#379). A 'K' tuple holds nothing the key does not
// already carry, except the old key of a key-changing UPDATE, so Before is
// left empty. A missing old tuple (UPDATE that changed no identity column)
// also gives an empty Before.
//
// The 'K'/'O' distinction is decided here, where the default-mode record is
// built, and not in RelationSet.Values: other consumers of the decoded tuple
// need the per-column information it carries.
func (h *CDCHandler) buildRecordBefore(oldTupleType uint8, oldValues map[string]any) opencdc.Data {
	// UpdateMessageTupleTypeOld and DeleteMessageTupleTypeOld are both 'O'.
	if oldTupleType != pglogrepl.DeleteMessageTupleTypeOld {
		return nil
	}
	return h.buildRecordPayload(oldValues)
}

// requireDeleteKey returns an error coded ErrorCodeReplicaIdentityExcludesKey
// when the key of a delete is missing or null. A primary-key column is never
// NULL in a stored row, so a null key on a delete means the old tuple did not
// include the key column: the table's REPLICA IDENTITY is USING INDEX on an
// index without it (conduit-connector-postgres#380).
//
// It only checks relations the source resolved a key column for at Open. A
// relation without one (for example a partition leaf, which pgoutput reports
// under its own name) already gets an empty key on every operation; that is a
// separate limitation and this check does not change it.
func (h *CDCHandler) requireDeleteKey(key opencdc.Data, table string, lsn pglogrepl.LSN) error {
	keyColumn, known := h.tableKeys[table]
	if cols, composite := h.compositeKeys[table]; composite {
		// Every key column must be in the old tuple: a delete with only some
		// of them identifies no row.
		var missing []string
		sd, _ := key.(opencdc.StructuredData)
		for _, c := range cols {
			// Invariant 3: a delete missing a key column cannot be applied downstream.
			// guard: delete-key-all-columns tests=^TestHandler_CompositeDeleteMissingKeyColumnHalts$
			if v, present := sd[c]; !present || v == nil {
				missing = append(missing, c)
			}
		}
		if len(missing) == 0 {
			return nil
		}
		keyColumn = strings.Join(missing, ", ")
	} else {
		if !known || keyColumn == "" {
			return nil
		}
		if sd, ok := key.(opencdc.StructuredData); ok {
			if v, present := sd[keyColumn]; present && v != nil {
				return nil
			}
		}
	}
	// The slot can only be moved past a whole transaction: advancing to an LSN
	// inside it replays it from the start, and the commit LSN itself is not past
	// the transaction (it is the start of the commit record). So the operator
	// needs the change LSN (to find the change) and the first LSN after the
	// commit record start (to skip the transaction). The latter is printed as a
	// literal because pg_lsn + integer only exists from Postgres 14. See "Delete
	// With a Missing Key" in the README.
	where := fmt.Sprintf("WAL LSN %s", lsn)
	skip := "advance the slot past that transaction"
	if h.lastTXLSN != 0 {
		where = fmt.Sprintf("WAL LSN %s, in the transaction that commits at LSN %s", lsn, h.lastTXLSN)
		skip = fmt.Sprintf("advance the slot past that transaction with pg_replication_slot_advance('<slot>', '%s') "+
			"(Postgres 11 or later; see the README for Postgres 10)", nextLSN(h.lastTXLSN))
	}
	return fmt.Errorf(
		"%s: delete on table %q (%s) arrived without a value for key column %q, so it cannot be applied downstream; "+
			"the table's REPLICA IDENTITY does not include the key column. "+
			"Fix: ALTER TABLE %s REPLICA IDENTITY FULL (or DEFAULT, or USING INDEX on a unique index that includes %q). "+
			"This change is already in the WAL without its key: after fixing the identity, stop the pipeline, "+
			"%s (this skips every change in the transaction, not only the delete), and reconcile the deleted row in the destination by hand",
		ErrorCodeReplicaIdentityExcludesKey, table, where, keyColumn, pginternal.WrapSQLIdent(table), keyColumn, skip)
}

// nextLSN returns the LSN one byte after l, in the X/Y hex form Postgres
// reads. Skipping a transaction needs an LSN just past its commit record
// start; the operator writes it as a literal, since pg_lsn arithmetic is not
// available before Postgres 14. A low part of FFFFFFFF carries into the high
// part.
func nextLSN(l pglogrepl.LSN) string {
	return formatLSN(l + 1)
}

const lsnHexDigits = "0123456789ABCDEF"

// formatLSN renders an LSN exactly as pglogrepl.LSN.String does — "%X/%X" of
// its two 32-bit halves, uppercase hex, no leading zeros — without the
// fmt.Sprintf reflection and formatting overhead. It is on the per-record
// position path: every CDC record serializes its LastLSN and TxCommitLSN, and
// pglogrepl.LSN.String's two fmt.Sprintf calls per record show up in profiles
// of the CDC decode/assembly hot path.
func formatLSN(lsn pglogrepl.LSN) string {
	// 8 hex digits + '/' + 8 hex digits: at most 17 bytes.
	var buf [17]byte
	i := len(buf)
	i = writeLSNHex(buf[:i], uint64(lsn)&0xFFFFFFFF) // low half first
	i--
	buf[i] = '/'
	i = writeLSNHex(buf[:i], uint64(lsn)>>32)
	return string(buf[i:])
}

// writeLSNHex writes the uppercase hex form of v (a uint32 value, no leading
// zeros) into the tail of b and returns the new (smaller) length of the used
// prefix.
func writeLSNHex(b []byte, v uint64) int {
	i := len(b)
	if v == 0 {
		i--
		b[i] = '0'
		return i
	}
	for v > 0 {
		i--
		b[i] = lsnHexDigits[v&0xF]
		v >>= 4
	}
	return i
}

// buildRecordPayload takes the values from the message and extracts the payload
// for the record.
func (h *CDCHandler) buildRecordPayload(values map[string]any) opencdc.Data {
	if len(values) == 0 {
		return nil
	}
	return opencdc.StructuredData(values)
}

// buildPosition builds the position for a CDC record at the given LSN, carrying
// forward the DBZ-3 fields from basePosition unchanged (currently just
// SnapshotLowWatermarkLSN; Area 2 will also carry SchemaHistory here, and update
// it in place only when its diff logic records a new relation version). Only
// Type and LastLSN are set per record. Snapshots is intentionally NOT carried
// forward: it is snapshot-phase cursor state with no meaning in CDC mode, and
// copying it would bloat and change the shape of every CDC position.
//
// Invariant 2 (monotonic, crash-safe positions): the carry-forward must be
// unconditional per record. If any single CDC position dropped
// SnapshotLowWatermarkLSN, a restart landing on that position would regress to
// legacy (Version 0 / Finding-1) behavior even on a connector that has run well
// past its first snapshot — the intermittent regression the design doc calls out.
func (h *CDCHandler) buildPosition(lsn pglogrepl.LSN) opencdc.Position {
	return h.buildPositionAt(lsn, h.currentChangeKey())
}

// buildMarkerPosition is buildPositionAt for a schema-drift marker: the same
// resume point, plus SchemaDriftMarker naming the drifted table, which the
// destination checks before it skips the marker (invariant 3: only records
// this source produced as markers are acked without a write).
func (h *CDCHandler) buildMarkerPosition(lsn pglogrepl.LSN, key internal.ChangeKey, table string) opencdc.Position {
	p := h.positionAt(lsn, key)
	p.SchemaDriftMarker = table
	return p.ToSDKPosition()
}

// buildPositionAt is buildPosition with an explicit change key. A key that is
// not Known leaves the position without one (the legacy resume rule).
func (h *CDCHandler) buildPositionAt(lsn pglogrepl.LSN, key internal.ChangeKey) opencdc.Position {
	return h.positionAt(lsn, key).ToSDKPosition()
}

// positionAt builds a fresh CDC position. Only the DBZ-3 fields are carried
// forward from basePosition; SchemaDriftMarker never is.
func (h *CDCHandler) positionAt(lsn pglogrepl.LSN, key internal.ChangeKey) position.Position {
	var commit string
	var seq uint64
	var xid uint32
	var commitTime int64
	if key.Known() {
		commit, seq = formatLSN(key.CommitLSN), key.Seq
		if h.txInfo != nil && namesCurrentTx(key, h.currentChangeKey()) {
			// #447 re-review S2: the transaction the key names, so a resume
			// can check that its commit LSN still names it.
			x, ct := h.txInfo()
			xid, commitTime = x, ct.UnixMicro()
		}
	}
	return position.Position{
		Type:                    position.TypeCDC,
		LastLSN:                 formatLSN(lsn),
		TxCommitLSN:             commit,
		TxSeq:                   seq,
		SnapshotLowWatermarkLSN: h.basePosition.SnapshotLowWatermarkLSN,
		SchemaHistory:           h.basePosition.SchemaHistory,
		// Invariant 3 (#442): every position names the slot identity, so a
		// restart from any of them can recognise its slot.
		SlotIdentity:     h.basePosition.SlotIdentity,
		SystemIdentifier: h.basePosition.SystemIdentifier,
		Timeline:         h.basePosition.Timeline,
		TxXid:            xid,
		TxCommitTime:     commitTime,
		// Invariant 3: the one-time check of the snapshot gap of v0.14.0
		// to v0.19.0 ran, or did not apply (checkLowKeyGap).
		LowKeyGapChecked: h.basePosition.LowKeyGapChecked,
		// Invariant 3: the composite keys the run was started with ride on
		// every CDC position, so a primary key changed while the pipeline is
		// stopped is refused at the next Open (ReconcileKeys).
		KeyColumns:    h.basePosition.KeyColumns,
		PKConstraints: h.basePosition.PKConstraints,
	}
}

// namesCurrentTx reports whether key names the transaction of the change
// being handled (cur): it is a key of that transaction, or a drift marker's
// key (C-1, MaxUint64) just before its first change (#338,
// internal.ChangeKey.Predecessor). A marker's key names no transaction of
// its own, so without this its position would carry no xid and a resume
// from it would skip the transaction check (#447 round-4 B2); see
// savedTransaction for the reading side.
func namesCurrentTx(key, cur internal.ChangeKey) bool {
	if key.CommitLSN == cur.CommitLSN {
		return true
	}
	return key.Seq == math.MaxUint64 && key.CommitLSN+1 == cur.CommitLSN
}

// currentChangeKey returns the key of the change being handled (its
// transaction's commit LSN and its ordinal within that transaction, from the
// subscription), or the zero key when unknown. Every CDC position carries the
// key so a restart can tell which re-sent changes were already delivered
// (#331; see internal.ChangeKey and internal.ResumePoint).
//
// Invariant 2: (TxCommitLSN, TxSeq) increases strictly record by record in
// stream order, even when LastLSN does not (interleaved transactions) or
// repeats (rows of one multi-row insert). The drift marker is the one record
// whose position carries a key below its own change's (#338).
func (h *CDCHandler) currentChangeKey() internal.ChangeKey {
	if h.changeKey == nil {
		return internal.ChangeKey{}
	}
	return h.changeKey()
}

// setBasePositionLowWatermark re-seeds the SnapshotLowWatermarkLSN carried
// forward by buildPosition (DBZ-3 Area 1, acceptance criterion 11). It is called
// once, at the snapshot->CDC handoff, before the subscription goroutine starts —
// see CDCIterator.SetSnapshotLowWatermarkLSN for the concurrency contract and the
// reason the handoff re-seed is load-bearing (on a first run the watermark is not
// known when the handler is constructed, only after the slot is created, so it
// must be re-applied before CDC positions are built).
func (h *CDCHandler) setBasePositionLowWatermark(lsn string) {
	h.basePosition.SnapshotLowWatermarkLSN = lsn
}

// driftKind classifies the shape a delivered change is decoded with, relative
// to everything known about that table's shape.
//
// classifyDrift returns it so the decision is assertable in a test rather than
// only observable in a log line, and it is the seam the drift policy (Area 2
// step 3) attaches to: halt/dlq/evolve is a function of this kind plus
// SchemaDiff.IsIncompatible.
type driftKind int

const (
	// driftNone: the shape matches the last durable version. The common case —
	// Postgres re-sends a RelationMessage after a reconnect, when a new
	// subscriber attaches, and when a restart replays a transaction.
	driftNone driftKind = iota
	// driftInitial: first shape ever recorded for this table. Not drift; there
	// is nothing to compare against.
	driftInitial
	// driftInProcess: the shape differs from the last durable version and this
	// process has seen a RelationMessage with exactly that durable shape (in
	// this run, or replayed by Postgres on resume), so the full column-level
	// diff from the durable shape is available.
	driftInProcess
	// driftAcrossRestart: the shape differs from the last durable version and
	// this process never saw the durable shape, so the change happened while
	// the connector was down. Only the hash survived, so the affected columns
	// are not recoverable.
	driftAcrossRestart
)

// relationKey identifies a table in the durable schema history.
//
// Namespace+name, not RelationID: the ID is a pg_class OID, which a
// drop-and-recreate changes, and history keyed by it would silently start over
// for what an operator considers the same table. The name is also what appears
// in an operator-facing message.
func relationKey(r *pglogrepl.RelationMessage) string {
	return r.Namespace + "." + r.RelationName
}

// columnIdentities projects a RelationMessage onto the identity triple the
// schema hash is computed over. Kept in lockstep with internal.DiffRelations' notion of
// column identity — if the two disagreed, a shape could pass the hash
// comparison while the diff reported drift, or the reverse.
func columnIdentities(r *pglogrepl.RelationMessage) []position.ColumnIdentity {
	out := make([]position.ColumnIdentity, 0, len(r.Columns))
	for _, c := range r.Columns {
		out = append(out, position.ColumnIdentity{
			Name:         c.Name,
			DataType:     c.DataType,
			TypeModifier: c.TypeModifier,
		})
	}
	return out
}

// handleRelation caches a RelationMessage so the changes that follow can be
// decoded, and records that its shape awaits a drift decision. It decides
// nothing: see decideDriftOnDelivery for why the decision waits for a
// delivered change (#335).
//
// The shape is cached even after a drift marker: decoding must keep working,
// and the D4 skip, not the cache, is what stops records.
func (h *CDCHandler) handleRelation(r *pglogrepl.RelationMessage) {
	h.relationSet.Update(r)
	// The shape or the catalog may have changed (SET/DROP NOT NULL sends a
	// new Relation message): build the Avro schemas again for the next change.
	delete(h.avroTexts, r.RelationID)
	// Invariant 6: the registration memo must not outlive the texts it was
	// made from. Dropping both here in lockstep is the whole correctness
	// argument of avroRegistrationValid — a registration left behind would
	// attach the pre-ALTER schema to a post-ALTER record.
	// guard: logrepl-avro-relation-invalidation tests=TestCDCHandler_AvroRegistrationMemo
	delete(h.avroRegistered, r.RelationID)
	h.undecidedRelations[r.RelationID] = struct{}{}

	shapes := h.seenShapes[r.RelationID]
	if shapes == nil {
		shapes = make(map[string]*pglogrepl.RelationMessage)
		h.seenShapes[r.RelationID] = shapes
	}
	shapes[position.ShortHashColumnSet(columnIdentities(r))] = r
}

// skipAfterDriftMarker implements D4: once a drift marker has been emitted,
// every change is dropped, for every relation, without being decided. It
// reports whether the change was skipped.
//
// It runs before any relation lookup that could fail, so a change whose
// relation is unknown cannot error here. A change whose relation has an
// undecided shape that differs from the last durable one is the FM8 case (a
// second DDL while a halt is pending): that shape is deliberately neither
// decided nor committed to the history. Nothing durable claims it, so the
// restart re-delivers its Relation message and change and decides it then.
func (h *CDCHandler) skipAfterDriftMarker(ctx context.Context, relationID uint32, lsn pglogrepl.LSN) bool {
	if !h.driftMarkerPending() {
		return false
	}
	if _, undecided := h.undecidedRelations[relationID]; undecided {
		if rel, err := h.relationSet.Get(relationID); err == nil {
			key := relationKey(rel)
			cols := columnIdentities(rel)
			hash := position.ShortHashColumnSet(cols)
			if prev, ok := h.basePosition.LastSchemaVersion(key); ok && !prev.Matches(cols) {
				// FM8 chaospoint: a second shape reached a delivered change
				// while the first marker is pending. Parking here proves a kill
				// with the second shape seen in-run and not committed — the
				// in-run half of the FM8 window (AC9 parks the down-variant at
				// DriftMarkerAppended instead). No-op outside the conduitchaos
				// build.
				chaospoint.Reach(chaospoint.DriftVersionSkipped)
				sdk.Logger(ctx).Warn().
					Str("table", key).
					Str("lsn", lsn.String()).
					Str("schema_hash", hash).
					Msg("schema changed again while a drift halt is pending; version " +
						"not committed, no second marker emitted (it will halt on restart)")
			}
		}
		// Warn once per sighting. Nothing is decided after a marker anyway.
		delete(h.undecidedRelations, relationID)
	}
	// D4: once the drift marker is emitted, emit nothing — not even for other
	// relations. A record past the marker would let positions advance beyond
	// it, and the drifted table's skipped changes below the resume point
	// would then be lost on the operator-approved restart (invariant 3).
	// Skipping is safe: every position up to and including the marker's is at
	// or below the first new-shape change, so a restart resumes before it and
	// the skip repeats, with the restart-approval admitting the shape.
	// Skipping also avoids emitting old-shape projections through a schema the
	// connector no longer believes in (invariant 6).
	sdk.Logger(ctx).Debug().
		Str("lsn", lsn.String()).
		Str("relationID", strconv.FormatUint(uint64(relationID), 10)).
		Msg("skipping record after schema-drift marker (D4: the marker, then nothing)")
	return true
}

// decideDriftOnDelivery makes the drift decision for the relation of a change
// that is being delivered, if that relation's shape is still undecided. It
// returns the drift kind (driftNone when there was nothing to decide) and
// whether a drift marker was emitted in place of the change (D4: the caller
// then drops the change).
//
// Why here and not on the RelationMessage (#335): on a restart inside a
// transaction, Postgres re-sends the whole transaction, Relation messages
// included, and decodes it with the historic catalog. After an
// in-transaction ALTER TABLE, the replay starts with the pre-ALTER shape,
// while the checkpoint may already record the post-ALTER one. The
// subscription skips the changes the checkpoint covers, but not their
// Relation messages. Only the shape a delivered change is decoded with is a
// shape the connector is about to emit data through, so only that shape is
// decided. A replayed shape that only precedes skipped changes was decided by
// the run that delivered them.
//
// A real revert is still caught: its Relation message is followed by a
// delivered change, which is decided against the durable shape like any other
// (B1 AC5).
//
// Invariant 6: every change is delivered through a shape that was decided and
// accepted by the configured policy. Invariant 3: deferring the decision
// cannot drop a change; a change is skipped only by the resume point or, after
// a marker, by D4.
func (h *CDCHandler) decideDriftOnDelivery(ctx context.Context, relationID uint32, lsn pglogrepl.LSN) (driftKind, bool) {
	if _, undecided := h.undecidedRelations[relationID]; !undecided {
		return driftNone, false
	}
	rel, err := h.relationSet.Get(relationID)
	if err != nil {
		// Unreachable: a relation is marked undecided only after it is cached.
		// The caller's own lookup reports the error.
		return driftNone, false
	}
	delete(h.undecidedRelations, relationID)

	kind, diff, prev, hash := h.classifyDrift(ctx, rel, lsn)
	if !h.haltsOnDrift(kind, diff) {
		// Accepted shape (an unchanged or replayed shape, the first sighting,
		// or an evolve-compatible change): commit it to the live history, so
		// this change's position and every later one carry it.
		key := relationKey(rel)
		h.basePosition.RecordSchemaVersion(key, hash)
		if kind != driftNone {
			// A new shape (the first one, or an accepted change): this is where
			// it was first seen. An unchanged shape keeps the LSN it has.
			h.setFirstSeenLSN(key, lsn)
		}
		// The accepted shape is the only diff base needed from here on.
		h.seenShapes[relationID] = map[string]*pglogrepl.RelationMessage{hash: rel}
		return kind, false
	}

	h.emitDriftMarker(ctx, rel, lsn, kind, diff, prev, hash)
	return kind, true
}

// classifyDrift compares the shape a delivered change is decoded with against
// the last durable shape of its table.
//
// Two sources are combined. The durable history in the position survives
// restarts but stores only a hash, so it can prove the shape changed without
// saying how. The shapes this process has seen (seenShapes) carry the
// columns: when one of them has the durable shape's hash, the diff from the
// durable shape is exact, because the hash covers the same column identity
// the diff compares. A DDL applied while the connector was down, with no
// replay of the old shape, is visible only through the history.
//
// Concurrency: basePosition and seenShapes are read and written only on the
// subscription goroutine (see the basePosition field comment).
func (h *CDCHandler) classifyDrift(
	ctx context.Context,
	r *pglogrepl.RelationMessage,
	lsn pglogrepl.LSN,
) (driftKind, internal.SchemaDiff, position.SchemaVersion, string) {
	key := relationKey(r)
	cols := columnIdentities(r)
	hash := position.ShortHashColumnSet(cols)
	prev, hadHistory := h.basePosition.LastSchemaVersion(key)
	// prev is a copy. Give it the first-seen LSN from memory NOW, before any
	// caller records the new shape and overwrites the map entry: the halt
	// message must name the PREVIOUS shape's LSN, not the new one's.
	prev.FirstSeenLSN = h.firstSeenLSN[key]

	switch {
	case hadHistory && prev.Matches(cols):
		// Same shape as the last durable version: a re-sent or replayed
		// Relation message, or no DDL at all. Must stay silent. A long hash
		// (written by version 1 to 5, or by a build before #408) is proven to be
		// this shape by Matches; the caller's RecordSchemaVersion rewrites the
		// entry short.
		if !prev.IsShort() {
			sdk.Logger(ctx).Debug().
				Str("table", key).
				Str("schema_hash", hash).
				Msg("rewrote the table's stored schema hash in the short form")
		}
		return driftNone, internal.SchemaDiff{}, prev, hash
	case !hadHistory:
		// First shape ever recorded for this table — on a first run, or on the
		// first run after upgrading from a position that predates the history.
		// Nothing to compare against, so this is not drift.
		sdk.Logger(ctx).Debug().
			Str("table", key).
			Str("schema_hash", hash).
			Msg("recorded initial schema version for table")
		return driftInitial, internal.SchemaDiff{}, prev, hash
	}

	if base, ok := h.seenShape(r.RelationID, prev); ok {
		if diff := internal.DiffRelations(base, r); diff.HasDrift() {
			sdk.Logger(ctx).Warn().
				Str("table", key).
				Str("lsn", lsn.String()).
				Bool("incompatible", diff.IsIncompatible(h.withAvroSchema)).
				Msg("schema drift detected: " + diff.String())
			return driftInProcess, diff, prev, hash
		}
	}

	// The shape differs from the last durable version and this process never
	// saw the durable shape: the change happened while the connector was not
	// running. Only the hash is retained, so this reports THAT the schema
	// changed, not which columns.
	sdk.Logger(ctx).Warn().
		Str("table", key).
		Str("lsn", lsn.String()).
		Str("previous_schema_hash", prev.ColumnSetHash).
		Str("previous_seen_lsn", prev.FirstSeenLSN). // empty after a restart from a version 6 position
		Str("current_schema_hash", hash).
		Msg("schema of table changed while the connector was not running; " +
			"the change happened before this process started, so the affected " +
			"columns cannot be reported — compare against your DDL history")
	return driftAcrossRestart, internal.SchemaDiff{}, prev, hash
}

// setFirstSeenLSN remembers where a table's current shape was first seen. It is
// kept in memory only; see the firstSeenLSN field.
func (h *CDCHandler) setFirstSeenLSN(key string, lsn pglogrepl.LSN) {
	if h.firstSeenLSN == nil {
		h.firstSeenLSN = make(map[string]string)
	}
	h.firstSeenLSN[key] = lsn.String()
}

// seenShape returns the shape this process has seen that prev records, for the
// exact column diff. A short prev is looked up by its key, which is the short
// hash. A long prev (a position from version 1 to 5) is matched with
// SchemaVersion.Matches over the few shapes seen since the last decision; no
// match means the shape changed before this process saw it.
func (h *CDCHandler) seenShape(relationID uint32, prev position.SchemaVersion) (*pglogrepl.RelationMessage, bool) {
	shapes := h.seenShapes[relationID]
	if prev.IsShort() {
		rel, ok := shapes[prev.ColumnSetHash]
		return rel, ok
	}
	for _, rel := range shapes {
		if prev.Matches(columnIdentities(rel)) {
			return rel, true
		}
	}
	return nil, false
}

// haltsOnDrift decides whether the drift policy stops records for this drift.
//
// evolve halts only on incompatible (narrowing) changes and accepts additive
// ones silently; everything else halts on any drift. driftAcrossRestart always
// halts, even under evolve, because the diff is unavailable — there is no way
// to verify the change was additive-only (the connector cannot prove a column
// it never saw was merely added).
func (h *CDCHandler) haltsOnDrift(kind driftKind, diff internal.SchemaDiff) bool {
	switch kind {
	case driftNone, driftInitial:
		return false
	case driftAcrossRestart:
		return true
	}
	// driftInProcess
	if h.schemaDriftPolicy == SchemaDriftPolicyEvolve {
		return diff.IsIncompatible(h.withAvroSchema)
	}
	// halt — and dlq, which is rejected at config validation but fails closed
	// here for direct CDCConfig users — stops on any drift.
	return true
}

// emitDriftMarker builds and queues the D1 marker record and publishes the
// acked-gated halt state (D3 step 1: record version, build marker, hand it to
// the batch channel, set the pending flag). The pending state is published
// before the marker is queued; see the ordering invariant in the body.
//
// It runs on the delivered change that decided the drift (see
// decideDriftOnDelivery), so lsn and the change key are that change's: the
// marker takes its place in the stream (D4 drops the change itself in this
// run). The marker's position carries the key one below that change (#338), so
// the approving restart resumes at the change and delivers it, decoded against
// the approved shape. pgoutput
// delivers the RelationMessage with WALStart 0 (verified 2026-08-29), so the
// relation message has no usable position of its own.
//
// The marker is OperationCreate with nil key and nil payload; the evidence is
// all in the metadata (D1). Its position carries the new shape: the shape is
// committed to the live history here, at emission, and the position is built
// from it. Nothing emitted before the marker carries the shape (it was
// undecided until now), and nothing after it is emitted (D4), so the shape
// cannot leak into an unrelated record's checkpoint and dedupe the drift away
// on a restart. A shape sighted after the marker is never committed (FM8, see
// skipAfterDriftMarker), so the marker cannot checkpoint it either (review
// Blocker 1). Everything emitted before the marker has a change key below the
// marker's and is acked ahead of it (FIFO acks); nothing at or after the
// marker in stream order is emitted (D4). That is a statement about change
// keys, not LSNs: with interleaved transactions an earlier-emitted change can
// carry a higher LSN than the marker, which is why the halt arms on the key
// (maybeArmDriftHalt). Handle returns the same LSN for the change, so the
// subscription records the marker's key as the last emitted one
// (internal/subscription.go) and holds the slot advance until the marker is
// acked.
func (h *CDCHandler) emitDriftMarker(
	ctx context.Context,
	r *pglogrepl.RelationMessage,
	lsn pglogrepl.LSN,
	kind driftKind,
	diff internal.SchemaDiff,
	prev position.SchemaVersion,
	hash string,
) {
	// FM3 chaospoint: first statement, before the marker record exists in
	// memory or the shape is committed anywhere. Parking here proves a kill
	// after the drift was decided but before any marker record was queued.
	// Nothing durable claims the shape, so the restart re-delivers the
	// relation message and re-derives the drift — AC4's "restart halts, no dup
	// marker". No-op outside the conduitchaos build.
	chaospoint.Reach(chaospoint.DriftVersionRecorded)

	key := relationKey(r)
	// The D5 error is built at the marker's LSN — the first delivered change
	// that uses the new shape. The prev passed in is the PREVIOUS durable
	// shape, with its first-seen LSN already read from memory by classifyDrift,
	// so recording the new shape below cannot change what the message says.
	// Build the error BEFORE the first-seen map is updated.
	haltErr := newDriftHaltError(kind, key, diff, prev, hash, lsn)
	h.basePosition.RecordSchemaVersion(key, hash)
	h.setFirstSeenLSN(key, lsn)
	metadata := map[string]string{
		MetadataSchemaDrift:       "true", //nolint:goconst // metadata values are plain strings; tests assert the same literal
		MetadataSchemaDriftTable:  key,
		MetadataSchemaDriftLSN:    lsn.String(),
		MetadataSchemaDriftPolicy: string(h.schemaDriftPolicy),
	}
	if kind == driftInProcess {
		// The diff exists only for in-process drift; for driftAcrossRestart the
		// metadata must not fabricate one (FM7/AC7).
		metadata[MetadataSchemaDriftNarrowing] = strconv.FormatBool(diff.IsIncompatible(h.withAvroSchema))
		metadata[MetadataSchemaDriftDiff] = diff.String()
	}

	// #338: the marker's position carries the key one below the deciding
	// change, so the approving restart resumes AT that change instead of past
	// it. Everything emitted before the marker has a key at or below the
	// predecessor and was acked ahead of the marker (FIFO), so the exact resume
	// skips precisely that and delivers the deciding change, now decoded
	// against the approved shape. The LSN stays the deciding change's own: it
	// is what the slot's confirmed_flush_lsn can reach, and it is below the
	// transaction's commit LSN, so Postgres re-sends the transaction.
	//
	// Invariant 3: the deciding change is re-delivered, not dropped.
	// Invariant 1: the flush gate compares the last emitted key (the deciding
	// change, or a later D4-skipped one) with the last acked key (this
	// predecessor), so it stays closed until the deciding change itself is
	// delivered and acked after the restart.
	markerKey := h.currentChangeKey()
	rec := sdk.Util.Source.NewRecordCreate(h.buildMarkerPosition(lsn, markerKey.Predecessor(), key), metadata, nil, nil)

	mp, perr := position.ParseSDKPosition(rec.Position)
	if perr != nil {
		// Cannot happen for a position this handler just serialized. If it
		// did, no ack could match the marker and the halt would never arm.
		sdk.Logger(ctx).Error().Err(perr).
			Msg("failed to parse the drift marker's own position; the halt cannot arm")
	}

	// Ordering invariant (Invariant 1, #369): the pending-marker state is
	// published BEFORE the marker is queued, never after. Once the marker is
	// on the batch channel nothing on this goroutine controls when the engine
	// reads and acks it: the flush timer and the batch-size flush hand it over
	// independently, and the ack arrives on the engine goroutine. If the state
	// were published after the queue, an ack inside that window would see
	// driftMarkerLSN == 0 in maybeArmDriftHalt and return, and since D4 emits
	// nothing after the marker no later ack could arm the halt: the pipeline
	// would stall silently with the slot held. Publishing first makes that
	// impossible, because the marker's ack happens-after the engine received
	// the marker, which happens-after the queue, which happens-after this
	// publish (recordBatchLock and the channel send/receive are the edges).
	//
	// Publishing first is safe for every other reader of driftMarkerLSN: the
	// F6 selects only prefer the batch channel over sub.Done, so a pending
	// flag that is visible slightly before the marker is a wait for a marker
	// that is about to arrive, and the D4 skip checks run on this goroutine.
	// An ack of an earlier record that lands in the gap does not arm: its key
	// is before the marker's key and its position differs from the marker's
	// (maybeArmDriftHalt).
	//
	// The plain fields are written before the atomic store; readers observe
	// them after the store (or after the armed flag / closed channel).
	h.driftHaltErr = haltErr
	h.driftMarkerKey = markerKey
	if perr == nil {
		h.driftMarkerPos = mp
	}
	h.driftMarkerLSN.Store(uint64(lsn))
	h.warnIfMarkerStaysUnacked(ctx, key)

	h.addToBatch(ctx, rec)
	if h.afterMarkerQueued != nil {
		h.afterMarkerQueued()
	}
}

// driftMarkerPending reports whether a drift marker has been emitted but not
// yet acked. It stays true after the halt arms, which is what keeps D4's skip
// (and the F6 marker preference) active for the rest of the run.
func (h *CDCHandler) driftMarkerPending() bool {
	return h.driftMarkerLSN.Load() != 0
}

// maybeArmDriftHalt arms the halt once the engine acks the marker or a change
// after it in stream order (D3 step 3). Arming is one-shot: the first such ack
// wins, and the close of driftHaltCh wakes any NextN already blocked waiting
// for the marker's batch (F6).
//
// The comparison is on change keys (transaction commit LSN, ordinal), never on
// LSNs. The engine acks in the order records were emitted, and the change key
// increases strictly in emission order (internal.ChangeKey), so the first ack
// whose key is at or past the marker's key is the marker's own. Change LSNs do
// not have that property: with interleaved transactions a change emitted
// before the marker can carry a higher LSN than the marker (the transaction
// that wrote it committed first), and arming on `lsn >= markerLSN` let the ack
// of such a change arm the halt before the marker was delivered, stranding the
// marker and the approval checkpoint it carries (#334 review).
//
// When either key is unknown (a handler driven without a subscription, which
// stamps no keys) the comparison falls back to LSNs, the pre-#331 behavior.
//
// Invariant 1: arming is acked-gated, never sighting-gated: the engine
// persists a position before acking it, so an acked marker is proof the
// checkpoint is durable, which is exactly what makes the restart an approval.
//
// #338: the marker's position carries the key one below the deciding change,
// which is also the key of the record delivered just before the marker (when
// the deciding change is not the first of its transaction). An ack's key
// therefore cannot tell the marker's ack from that record's. The position's
// content can: the marker's position records the new schema shape in its
// SchemaHistory, which the previous record's does not. An ack matches when its
// parsed Type, LastLSN, TxCommitLSN, TxSeq and SchemaHistory equal the
// marker's. The comparison is semantic, not byte-exact, so an engine or
// middleware that re-marshals the position (key order, whitespace) still
// arms; a byte comparison turned that into a silent stall, because D4 emits
// nothing after the marker and no later ack can arm instead. An ack with a key
// at or past the deciding change's key still arms, as before.
func (h *CDCHandler) maybeArmDriftHalt(lsn pglogrepl.LSN, key internal.ChangeKey, pos position.Position) {
	markerLSN := pglogrepl.LSN(h.driftMarkerLSN.Load())
	if markerLSN == 0 {
		return
	}
	// driftMarkerKey and driftMarkerPos are safe to read: the atomic load
	// above observed the store that followed their writes.
	if !samePosition(pos, h.driftMarkerPos) {
		if markerKey := h.driftMarkerKey; markerKey.Known() && key.Known() {
			if key.Before(markerKey) {
				return
			}
		} else if lsn < markerLSN {
			return
		}
	}
	if h.driftHaltArmed.CompareAndSwap(false, true) {
		h.stopMarkerWarning()
		close(h.driftHaltCh)
	}
}

// samePosition reports whether two CDC positions are semantically equal on
// the fields that identify a marker: type, LSN, change key and schema history
// (nil and empty histories are equal). A zero Position matches nothing real.
func samePosition(a, b position.Position) bool {
	if a.Type != position.TypeCDC || b.Type != position.TypeCDC {
		return false
	}
	if a.LastLSN != b.LastLSN || a.TxCommitLSN != b.TxCommitLSN || a.TxSeq != b.TxSeq {
		return false
	}
	if len(a.SchemaHistory) == 0 && len(b.SchemaHistory) == 0 {
		return true
	}
	return reflect.DeepEqual(a.SchemaHistory, b.SchemaHistory)
}

// driftMarkerWarnAfter is how long a drift marker may stay unacked before the
// connector says so.
const driftMarkerWarnAfter = 30 * time.Second

// timerStopper is the part of *time.Timer the warning needs, so tests can
// replace the clock.
type timerStopper interface{ Stop() bool }

// warnIfMarkerStaysUnacked logs once if the halt has not armed
// driftMarkerWarnAfter after the marker was emitted. Until the marker is
// acked nothing else is emitted (D4) and the slot is held, so a pipeline that
// never acks the marker (for example because the position it returns is not
// the one the marker carried) waits silently while WAL accumulates. The timer
// is stopped by the arming ack and by Teardown (stopMarkerWarning), so it
// neither outlives the iterator nor fires for an acked marker.
func (h *CDCHandler) warnIfMarkerStaysUnacked(ctx context.Context, key string) {
	t := h.afterFunc(driftMarkerWarnAfter, func() {
		if h.driftHaltArmed.Load() || h.driftWarnStopped.Load() {
			return
		}
		sdk.Logger(ctx).Warn().
			Str("table", key).
			Stringer("marker_lsn", pglogrepl.LSN(h.driftMarkerLSN.Load())).
			Dur("after", driftMarkerWarnAfter).
			Msg("schema drift marker has not been acked; the halt cannot surface and the slot is held. " +
				"The marker's position must be acked unchanged (type, LSN, change key, schema history)")
	})
	h.driftWarnMu.Lock()
	h.driftWarnTimer = t
	h.driftWarnMu.Unlock()
}

// stopMarkerWarning cancels the pending "marker still unacked" warning, if
// any. Safe to call repeatedly and before any marker exists.
func (h *CDCHandler) stopMarkerWarning() {
	h.driftWarnStopped.Store(true)
	h.driftWarnMu.Lock()
	t := h.driftWarnTimer
	h.driftWarnTimer = nil
	h.driftWarnMu.Unlock()
	if t != nil {
		t.Stop()
	}
}

// driftHaltError returns the terminal D5 error once the halt is armed, nil
// otherwise. NextN calls this on entry and the blocked select receives from
// driftHaltCh; both read driftHaltErr only after the armed flag is observed
// set, which orders the write in emitDriftMarker (see the field comment).
func (h *CDCHandler) driftHaltError() error {
	if h.driftHaltArmed.Load() {
		return h.driftHaltErr
	}
	return nil
}

// updateAvroSchema generates and stores avro schema based on the relation's row
// when usage of avro schema is requested.
func (h *CDCHandler) updateAvroSchema(ctx context.Context, rel *pglogrepl.RelationMessage) error {
	if !h.withAvroSchema {
		return nil
	}
	texts, err := h.relationAvroText(ctx, rel)
	if err != nil {
		return err
	}
	if h.avroRegistrationValid(rel, texts) {
		return nil
	}
	return h.registerAvro(ctx, rel, texts)
}

// avroRegistrationTTL is how long a registration may be reused before
// registerAvro runs again. It matches the expiry of the CreateSchema cache in
// the SDK's schema package (conduit-connector-sdk/schema_serde_memo.go), so
// registration is repeated on the same cadence it already was: a handler that
// outlives a replacement of the schema service re-registers within this
// window instead of attaching registrations made against the old service for
// the life of the process.
const avroRegistrationTTL = 15 * time.Minute

// avroRegistration is the registration that payloadSchemas and keySchemas hold
// for one relation: which schema texts it was made from, under which subject
// prefix, and when it was made.
type avroRegistration struct {
	// gen is the relationAvro.gen of the texts that were registered. Comparing
	// generations is exact: nextAvroGen hands out a fresh number for every
	// text set built, so equal generations are the same texts and different
	// texts never compare equal. A hash of the text would trade that for a
	// collision probability, and a collision here attaches the wrong schema to
	// a record (invariant 6) — the same reason the SDK's shape cache keys on a
	// canonical encoding rather than a digest.
	gen uint64
	// name is the subject prefix the texts were registered under
	// (CDCHandler.tableName). Held so a registration cannot be reused for a
	// relation that now resolves to a different subject.
	name string
	// registeredAt is when createSchema last returned for both subjects.
	registeredAt time.Time
}

// avroRegistrationValid reports whether payloadSchemas and keySchemas already
// hold the registration of exactly these texts for this relation, so
// registerAvro can be skipped for this change.
//
// The pre-#473 handler called registerAvro for every change, which meant two
// createSchema calls and two subject strings per record for a relation whose
// schema had not moved — the measured 8.6% of process CPU this removes.
//
// Correctness (invariant 6: schema handling never silently mangles data). The
// only failure that matters is attaching a stale schema to a record, so the
// memo is valid exactly while the schemas in those maps are the ones these
// texts produced:
//
//   - The texts come from avroTexts, which handleRelation drops on every
//     Relation message. pgoutput sends one before the first change decoded
//     with a new shape — the same guarantee RelationSet relies on to decode
//     the change at all — so a column added, dropped or retyped, and a
//     SET/DROP NOT NULL, all rebuild the texts with a fresh generation before
//     the next change reaches here. The memo therefore cannot be staler than
//     the relation the record was decoded with.
//   - handleRelation drops this entry too, so even a text rebuild that
//     happened to reuse a generation could not be mistaken for a hit.
//   - widenForNull registers widened texts with a fresh generation and
//     replaces avroTexts, so the widened schema is attached from its own
//     record on (the narrow entry never matches again).
//   - A table dropped and created again arrives under a new relation ID, so it
//     starts with no entry at all; one that keeps its ID is preceded by a
//     Relation message.
//   - registerAvro drops the entry before it starts and writes it only once
//     both subjects are registered, so a half-finished or failed registration
//     never leaves a claim behind (fail closed: the next change registers
//     again).
//   - An entry older than avroRegistrationTTL is not reused.
func (h *CDCHandler) avroRegistrationValid(rel *pglogrepl.RelationMessage, texts relationAvro) bool {
	r, ok := h.avroRegistered[rel.RelationID]
	if !ok || r.gen != texts.gen || r.gen == 0 {
		return false
	}
	if r.name != h.tableName(rel) {
		return false
	}
	// Both schemas must still be attachable; nothing removes them today except
	// widenForNull's rollback, which also drops this entry, but a missing
	// schema must never be attached as a zero value (invariant 6).
	if _, ok := h.payloadSchemas[r.name]; !ok {
		return false
	}
	if _, ok := h.keySchemas[r.name]; !ok {
		return false
	}
	return h.clock().Sub(r.registeredAt) < avroRegistrationTTL
}

// nextAvroGen returns a generation number no text set has used before. It
// starts at 1 so the zero relationAvro (and the zero avroRegistration) can
// never compare equal to a real one.
func (h *CDCHandler) nextAvroGen() uint64 {
	h.avroGen++
	return h.avroGen
}

// clock is h.now, or time.Now in production where h.now is nil.
func (h *CDCHandler) clock() time.Time {
	if h.now != nil {
		return h.now()
	}
	return time.Now()
}

// registerAvro registers the payload and key schema texts of rel and makes
// them the schemas attached to rel's next records.
func (h *CDCHandler) registerAvro(ctx context.Context, rel *pglogrepl.RelationMessage, texts relationAvro) error {
	name := h.tableName(rel)

	// Nothing may claim a registration while one is in progress: if either
	// createSchema below fails, the maps hold a half-updated pair and the next
	// change must register again rather than reuse what is there. Not marked
	// `// guard:` on purpose: every caller that reaches here with a live memo
	// entry (widenForNull) also restores the maps on failure, so no test can
	// currently kill this line. It is kept as the fail-closed ordering the next
	// caller should be able to rely on, not as a tested guarantee.
	delete(h.avroRegistered, rel.RelationID)

	// Payload schema
	ps, err := h.createSchema(ctx, cschema.TypeAvro, name+"_payload", texts.payload)
	if err != nil {
		return fmt.Errorf("failed creating payload schema for relation %v: %w",
			name, &schema.SubjectError{Subject: name + "_payload", Err: err})
	}
	h.payloadSchemas[name] = ps

	// Key schema
	ks, err := h.createSchema(ctx, cschema.TypeAvro, name+"_key", texts.key)
	if err != nil {
		return fmt.Errorf("failed creating key schema for relation %v: %w",
			name, &schema.SubjectError{Subject: name + "_key", Err: err})
	}
	h.keySchemas[name] = ks

	// Both subjects are registered and attachable: the memo may now claim
	// them for exactly these texts. The map is built by NewCDCHandler; the lazy
	// init is for a handler assembled field by field in a test.
	if h.avroRegistered == nil {
		h.avroRegistered = make(map[uint32]avroRegistration)
	}
	h.avroRegistered[rel.RelationID] = avroRegistration{
		gen:          texts.gen,
		name:         name,
		registeredAt: h.clock(),
	}

	return nil
}

// relationAvro is the Avro schema text of a relation's payload and key, and
// the column nullability it was built with.
type relationAvro struct {
	payload, key []byte
	notNull      schema.NotNull
	// gen identifies this text set within the handler. See
	// CDCHandler.nextAvroGen and avroRegistration.gen. Zero on a zero value,
	// which never matches a registration.
	gen uint64
}

// relationAvroText returns the schema text of rel's payload and key, built once
// per Relation message: the shape, the key column and the column nullability
// do not change between two of them, so the extraction is not repeated for
// every change.
func (h *CDCHandler) relationAvroText(ctx context.Context, rel *pglogrepl.RelationMessage) (relationAvro, error) {
	if ra, ok := h.avroTexts[rel.RelationID]; ok {
		return ra, nil
	}
	notNull, err := h.relationNotNull(ctx, rel)
	if err != nil {
		return relationAvro{}, err
	}
	ra, err := buildRelationAvro(rel, notNull, h.avroKeyColumns(h.tableName(rel))...)
	if err != nil {
		return relationAvro{}, err
	}
	ra.gen = h.nextAvroGen()
	h.avroTexts[rel.RelationID] = ra
	return ra, nil
}

// buildRelationAvro builds the payload and key schema texts of rel with the
// given nullability. The Avro record names are <relation>_payload and
// <relation>_key with the bare relation name, as before #424, also for a
// relation whose subjects are schema-qualified (CDCHandler.tableName): Avro
// would read the schema as a record namespace and reject one that is not a
// valid Avro name (sales-eu, 1x), halting the source. The subject, not the
// record name, tells the tables apart.
func buildRelationAvro(rel *pglogrepl.RelationMessage, notNull schema.NotNull, keyColumns ...string) (relationAvro, error) {
	payload, err := schema.Avro.ExtractLogrepl(rel.RelationName+"_payload", rel, notNull)
	if err != nil {
		return relationAvro{}, fmt.Errorf("failed to extract payload schema: %w", err)
	}
	payloadText, err := schema.Text(payload)
	if err != nil {
		return relationAvro{}, fmt.Errorf("failed to extract payload schema: %w", err)
	}
	key, err := schema.Avro.ExtractLogrepl(rel.RelationName+"_key", rel, notNull, keyColumns...)
	if err != nil {
		return relationAvro{}, fmt.Errorf("failed to extract key schema: %w", err)
	}
	keyText, err := schema.Text(key)
	if err != nil {
		return relationAvro{}, fmt.Errorf("failed to extract key schema: %w", err)
	}

	return relationAvro{payload: payloadText, key: keyText, notNull: notNull}, nil
}

// relationNotNull returns the catalog nullability of every column of rel
// (#326).
//
// pgoutput decodes a change with the catalog as it was when the change was
// written; the lookup reads the catalog as it is now. A column of rel that is
// not in the current catalog was dropped or renamed since (or the table was
// dropped): nothing can make it NOT NULL any more, so it is nullable, the
// schema that accepts every value the WAL can hold. A column that is NOT NULL
// now but held NULL when an older change was written is widened to nullable
// when that change arrives (widenForNull); it is never encoded as anything
// but NULL.
// See "Avro Schema" in the README.
func (h *CDCHandler) relationNotNull(ctx context.Context, rel *pglogrepl.RelationMessage) (schema.NotNull, error) {
	if h.loadNotNull == nil {
		return nil, fmt.Errorf("relation %q: no catalog to read column nullability from", rel.RelationName)
	}
	catalog, err := h.loadNotNull(ctx, rel.RelationID)
	if err != nil {
		return nil, fmt.Errorf("relation %q: %w", rel.RelationName, err)
	}
	nn := make(schema.NotNull, len(rel.Columns))
	for _, c := range rel.Columns {
		// absent: not in the catalog any more, nullable; widened: NULL seen
		// in it by this process (widenForNull)
		nn[c.Name] = catalog[c.Name] && !h.widened[rel.RelationID][c.Name]
	}
	return nn, nil
}

// ErrorCodeAvroUnchangedToast prefixes the error returned when, with Avro
// schemas on, an UPDATE leaves a TOASTed column unchanged and Postgres sends
// no value for it (see requireAllColumns).
const ErrorCodeAvroUnchangedToast = "postgres.avro.unchanged_toast"

// requireAllColumns returns an error coded ErrorCodeAvroUnchangedToast when an
// UPDATE's new row lacks a column of the relation and Avro schemas are on.
// RelationSet.Values leaves out a TOASTed column the UPDATE did not change,
// because Postgres sends no value for it (invariant 6, #317). The payload
// schema gives every nullable column a default of null (#326), and the Avro
// encoder writes a field's default for a field that is missing, so the column
// would reach the destination as NULL and overwrite the real value. A NOT NULL
// column has no default and fails to encode, so it is refused here as well,
// with the same actionable error. Without Avro the column stays omitted.
// The narrowed per-record schema that would let these records through is
// #388.
func (h *CDCHandler) requireAllColumns(values map[string]any, rel *pglogrepl.RelationMessage, lsn pglogrepl.LSN) error {
	if !h.withAvroSchema || len(values) == len(rel.Columns) {
		return nil
	}
	var missing []string
	for _, c := range rel.Columns {
		if _, ok := values[c.Name]; !ok {
			missing = append(missing, c.Name)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return fmt.Errorf(
		"%s: update on table %q (WAL LSN %s) left the TOASTed column(s) %q unchanged, and Postgres did not send their values; "+
			"with logrepl.withAvroSchema the record cannot be encoded without writing NULL over them. "+
			"Fix: set logrepl.withAvroSchema to false and restart, which emits the update without the unchanged columns; "+
			"to keep Avro schemas for later updates, also run ALTER TABLE %s REPLICA IDENTITY FULL, which makes Postgres send the old values",
		ErrorCodeAvroUnchangedToast, rel.RelationName, lsn, missing, pginternal.WrapSQLIdent(rel.RelationName))
}

// ErrorCodeAvroNullInNotNullColumn is schema.ErrorCodeAvroNullInNotNullColumn;
// see widenForNull.
const ErrorCodeAvroNullInNotNullColumn = schema.ErrorCodeAvroNullInNotNullColumn

// fullOldRow returns oldValues when the old tuple is a full old row ('O',
// REPLICA IDENTITY FULL), nil otherwise. A key-only old tuple ('K') carries
// NULL for every non-identity column; those NULLs are not values of the row
// and are never emitted (buildRecordBefore), so they must not be checked.
func fullOldRow(tupleType uint8, oldValues map[string]any) map[string]any {
	// UpdateMessageTupleTypeOld and DeleteMessageTupleTypeOld are both 'O'.
	if tupleType != pglogrepl.UpdateMessageTupleTypeOld {
		return nil
	}
	return oldValues
}

// widenForNull handles a row that holds NULL in a column whose Avro field is
// a plain (NOT NULL) type. That happens when the catalog is newer than the
// change: the column was made NOT NULL after the change was written (the
// connector lags behind a SET NOT NULL). The column's field becomes
// ["null", T] for the rest of the process, the widened schema is registered
// and attached to this record and the next ones, and a warning coded
// ErrorCodeAvroNullInNotNullColumn is logged for each widened column, so once
// per table and column; it names the table and the column, never a value or
// a key.
//
// If the registry rejects the widened schema (a subject with FORWARD or FULL
// compatibility), the change fails with an error coded
// ErrorCodeAvroNullInNotNullColumn and nothing is emitted or acked. Without
// Avro schemas it does nothing.
func (h *CDCHandler) widenForNull(ctx context.Context, rel *pglogrepl.RelationMessage, lsn pglogrepl.LSN, rows ...map[string]any) error {
	if !h.withAvroSchema {
		return nil
	}
	cols := h.nullInNotNull(rel, rows...)
	if len(cols) == 0 {
		return nil
	}
	// Invariant 6: the NULL is delivered as null under a schema that admits
	// it, never coerced to a zero value and never dropped.
	notNull := maps.Clone(h.avroTexts[rel.RelationID].notNull)
	for _, c := range cols {
		notNull[c] = false
	}
	ra, err := buildRelationAvro(rel, notNull, h.avroKeyColumns(h.tableName(rel))...)
	if err != nil {
		return fmt.Errorf("failed to widen avro schema: %w", err)
	}
	// A fresh generation: the widened texts are not the narrow ones, so the
	// registration memo cannot report the narrow registration as covering
	// them (invariant 6).
	ra.gen = h.nextAvroGen()
	prevPayload, hadPayload := h.payloadSchemas[h.tableName(rel)]
	if err := h.registerAvro(ctx, rel, ra); err != nil {
		// Nothing is widened: the cache keeps the narrow texts and the next
		// attempt detects the NULL and widens again. registerAvro dropped the
		// registration before it started and did not write a new one, so the
		// next change registers rather than reusing this half-updated pair.
		// If the payload was registered and the key rejected, the attached
		// payload schema goes back to the narrow one too.
		if hadPayload {
			h.payloadSchemas[h.tableName(rel)] = prevPayload
		} else {
			delete(h.payloadSchemas, h.tableName(rel))
		}
		// The key is widened too when the NULL column is the record key
		// (a configured key that is not the primary key), so the rejected
		// subject can be either one.
		subject := schema.RejectedSubject(err, h.tableName(rel)+"_payload")
		return fmt.Errorf(
			"%s: change on table %q (WAL LSN %s) holds NULL in the column(s) %q, which the catalog declares NOT NULL "+
				"(the column was made NOT NULL after the change was written), and the schema registry rejected the schema "+
				"of the subject %q with the column(s) made nullable: %w. "+
				"Fix: allow the change on the subject %q, and on the key subject too if the column is the record key "+
				"(T -> [\"null\", T] is BACKWARD compatible; FORWARD and FULL reject it), "+
				"for example set its compatibility to BACKWARD or NONE, and restart; or set logrepl.withAvroSchema to false and restart",
			ErrorCodeAvroNullInNotNullColumn, h.tableName(rel), lsn, cols, subject, err, subject)
	}
	h.avroTexts[rel.RelationID] = ra
	if h.widened[rel.RelationID] == nil {
		h.widened[rel.RelationID] = make(map[string]bool)
	}
	// Once per table and column: from here on the cache and relationNotNull
	// say the column is nullable, so its NULLs are not detected again.
	for _, c := range cols {
		h.widened[rel.RelationID][c] = true
		sdk.Logger(ctx).Warn().
			Str("code", ErrorCodeAvroNullInNotNullColumn).
			Str("table", h.tableName(rel)).
			Str("column", c).
			Msg("a change holds NULL in a column the catalog declares NOT NULL (the column was made NOT NULL after the change was written); " +
				"its Avro field is now nullable and a new payload schema version is registered")
	}
	return nil
}

// nullInNotNull returns, in column order, the columns of rel that hold NULL in
// any of rows while their cached nullability says NOT NULL. It reads the
// nullability updateAvroSchema built.
func (h *CDCHandler) nullInNotNull(rel *pglogrepl.RelationMessage, rows ...map[string]any) []string {
	notNull := h.avroTexts[rel.RelationID].notNull
	var cols []string
	for _, c := range rel.Columns {
		if !notNull[c.Name] {
			continue
		}
		for _, row := range rows {
			if v, ok := row[c.Name]; ok && v == nil {
				cols = append(cols, c.Name)
				break
			}
		}
	}
	return cols
}

// avroShape gives the values of rel's nullable columns the shape their
// ["null", T] fields need (types.NullableAvroValue), in place. It runs after
// updateAvroSchema, which built the nullability it reads. Without Avro
// schemas it does nothing.
func (h *CDCHandler) avroShape(rel *pglogrepl.RelationMessage, values map[string]any) {
	if !h.withAvroSchema || values == nil {
		return
	}
	notNull := h.avroTexts[rel.RelationID].notNull
	for _, c := range rel.Columns {
		if v, ok := values[c.Name]; ok && !notNull[c.Name] {
			values[c.Name] = types.NullableAvroValue(c.DataType, v)
		}
	}
}

func (h *CDCHandler) attachSchemas(rec opencdc.Record, relationName string) {
	if !h.withAvroSchema {
		return
	}
	cschema.AttachPayloadSchemaToRecord(rec, h.payloadSchemas[relationName])
	cschema.AttachKeySchemaToRecord(rec, h.keySchemas[relationName])
}

// CodeTruncateRefused: the stream reached a TRUNCATE of a captured table and
// logrepl.allowTruncateSkip is not set (#344). Returned from the stream, so
// the pipeline stops before acknowledging anything past the TRUNCATE.
const CodeTruncateRefused Code = "postgres.source.truncate_refused"

// allowTruncateSkipPath is the config path of logrepl.allowTruncateSkip.
const allowTruncateSkipPath = "logrepl.allowTruncateSkip"

// truncateTables names the tables of a TRUNCATE, schema-qualified, or by
// relation id when the relation is unknown.
func (h *CDCHandler) truncateTables(m *pglogrepl.TruncateMessage) []string {
	tables := make([]string, 0, len(m.RelationIDs))
	for _, id := range m.RelationIDs {
		table := fmt.Sprintf("relation_id=%d", id)
		if h.relationSet != nil {
			if rel, err := h.relationSet.Get(id); err == nil {
				table = rel.Namespace + "." + rel.RelationName
			}
		}
		tables = append(tables, table)
	}
	return tables
}

// truncateRefusedError is the coded refusal of a TRUNCATE.
func (h *CDCHandler) truncateRefusedError(m *pglogrepl.TruncateMessage, lsn pglogrepl.LSN) *SlotError {
	return &SlotError{
		Code: CodeTruncateRefused,
		Path: allowTruncateSkipPath,
		Message: fmt.Sprintf("TRUNCATE of %s at LSN %s cannot be delivered: OpenCDC has no truncate operation and the "+
			"Debezium mode emits no truncate event, so skipping it would leave the removed rows in the destination. "+
			"The source stopped before acknowledging anything at or past it, so a restart stops here again",
			strings.Join(h.truncateTables(m), ", "), lsn),
		Fix: "Repair the destination yourself (for example truncate the same tables there, or re-snapshot: stop the " +
			"pipeline, delete this source connector and create it again so it has no position), then start once with " +
			"`logrepl.allowTruncateSkip: true` to skip it. The setting skips every TRUNCATE while it is set, each with a " +
			"warning naming the tables (DATA LOSS unless the destination is repaired each time)",
	}
}

// truncateWarnInterval is the minimum time between two warnings for the same
// table, so a storm of TRUNCATEs cannot flood the log.
const truncateWarnInterval = time.Minute

// truncateWarn is the rate-limit state of one table.
type truncateWarn struct {
	warnedAt   time.Time // when the last warning for the table was logged
	suppressed uint64    // TRUNCATEs swallowed by the rate limit since then
}

// warnTruncate tells the operator that a TRUNCATE happened and was NOT
// propagated: the rows it removed are still in the destination. It runs only
// with logrepl.allowTruncateSkip (otherwise the TRUNCATE is refused). The
// connector exposes no metrics, so each warning carries "suppressed", the number
// of TRUNCATEs of that table the rate limit swallowed since the previous
// warning; a warning therefore stands for 1+suppressed TRUNCATEs.
//
// State is bounded: on each warning, entries whose window has expired are
// dropped, so it holds only tables truncated within the last interval. An
// evicted entry that still holds a suppressed count is reported with a one-line
// summary as it goes, so a burst's tail is lost only if no other table warns
// before the process exits. The first TRUNCATE of every burst is always logged,
// so the operator is told at least once. There is deliberately no timer for the
// rest: it would add a goroutine to a handler that has none.
//
// Postgres only sends the TRUNCATE message if the publication publishes
// "truncate"; a user-supplied or restricted publication never does, and then
// there is nothing to warn about.
func (h *CDCHandler) warnTruncate(ctx context.Context, m *pglogrepl.TruncateMessage, lsn pglogrepl.LSN) {
	if h.truncateWarns == nil {
		h.truncateWarns = map[string]truncateWarn{}
	}
	now := time.Now
	if h.now != nil {
		now = h.now
	}
	t := now()

	for _, id := range m.RelationIDs {
		table := fmt.Sprintf("relation_id=%d", id)
		if rel, err := h.relationSet.Get(id); err == nil {
			table = rel.Namespace + "." + rel.RelationName
		}

		st, ok := h.truncateWarns[table]
		if ok && t.Sub(st.warnedAt) < truncateWarnInterval {
			st.suppressed++
			h.truncateWarns[table] = st
			continue
		}

		for k, v := range h.truncateWarns {
			if t.Sub(v.warnedAt) < truncateWarnInterval {
				continue
			}
			delete(h.truncateWarns, k)
			if v.suppressed > 0 && k != table { // this table's count goes in its own warning below
				sdk.Logger(ctx).Warn().
					Str("table", k).
					Uint64("suppressed", v.suppressed).
					Msg("rate-limited TRUNCATE warnings for this table (summary): " +
						"these TRUNCATEs were also NOT propagated")
			}
		}
		h.truncateWarns[table] = truncateWarn{warnedAt: t}
		sdk.Logger(ctx).Warn().
			Str("table", table).
			Stringer("lsn", lsn).
			Bool("cascade", m.Option&pglogrepl.TruncateOptionCascade != 0).
			Bool("restart_identity", m.Option&pglogrepl.TruncateOptionRestartIdentity != 0).
			Uint64("suppressed", st.suppressed).
			Msg("TRUNCATE was NOT propagated (logrepl.allowTruncateSkip): the rows it removed still exist downstream. " +
				"No record is emitted for TRUNCATE. See the Limitations section of the connector README.")
	}
}
