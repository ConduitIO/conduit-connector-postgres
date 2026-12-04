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

package source

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/conduitio/conduit-connector-postgres/source/dbzoffset"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
)

type SnapshotMode string

const (
	// SnapshotModeInitial creates a snapshot in the first run of the pipeline.
	SnapshotModeInitial SnapshotMode = "initial"
	// SnapshotModeNever skips snapshot creation altogether.
	SnapshotModeNever SnapshotMode = "never"
)

type CDCMode string

const (
	// CDCModeAuto tries to set up logical replication and falls back to long
	// polling if that is impossible.
	CDCModeAuto CDCMode = "auto"
	// CDCModeLogrepl uses logical replication to listen to changes.
	CDCModeLogrepl CDCMode = "logrepl"

	// AllTablesWildcard can be used if you'd like to listen to all tables.
	AllTablesWildcard = "*"
)

type Config struct {
	sdk.DefaultSourceMiddleware

	// URL is the connection string for the Postgres database.
	// With TLS, SCRAM authentication does not use channel binding by default
	// (`channel_binding=disable`); add `channel_binding=require` to the URL to
	// require SCRAM-SHA-256-PLUS.
	URL string `json:"url" validate:"required"`

	// Tables is a List of table names to read from, separated by a comma, e.g.:"table1,table2".
	// Use "*" if you'd like to listen to all tables of the public schema.
	// Each name is one identifier, case-sensitive, found through the
	// connection's search_path; a dot does not separate a schema. Records
	// carry the name as configured in opencdc.collection.
	Tables []string `json:"tables" validate:"required"`

	// SnapshotMode is whether the plugin will take a snapshot of the entire table before starting cdc mode.
	SnapshotMode SnapshotMode `json:"snapshotMode" validate:"inclusion=initial|never" default:"initial"`

	// Snapshot fetcher size determines the number of rows to retrieve at a time
	// (the snapshot cursor page size). It must be greater than 0: Postgres
	// answers a FETCH with a negative count with zero rows, which would end the
	// snapshot of a table without emitting any record. This is now
	// the only setting for the page size: `sdk.batch.size` no longer sets it.
	SnapshotFetchSize int `json:"snapshot.fetchSize" validate:"gt=0" default:"50000"`

	// CDCMode determines how the connector should listen to changes.
	CDCMode CDCMode `json:"cdcMode" validate:"inclusion=auto|logrepl" default:"auto"`

	// LogreplPublicationName determines the publication name in case the
	// connector uses logical replication to listen to changes (see CDCMode).
	LogreplPublicationName string `json:"logrepl.publicationName" default:"conduitpub"`
	// LogreplSlotName determines the replication slot name in case the
	// connector uses logical replication to listen to changes (see CDCMode).
	// Can only contain lower-case letters, numbers, and the underscore character.
	LogreplSlotName string `json:"logrepl.slotName" validate:"regex=^[a-z0-9_]+$" default:"conduitslot"`

	// LogreplAutoCleanup determines if the replication slot and publication should be
	// removed when the connector is deleted.
	LogreplAutoCleanup bool `json:"logrepl.autoCleanup" default:"true"`

	// LogreplAllowWALGap lets the connector resume from a saved position when
	// the replication slot no longer exists and has to be created again, or
	// when the slot that exists is not the one the position was taken from (it
	// was dropped and created again under the same name, or another client
	// advanced it). Such a slot starts after the saved position, so every
	// change in between is skipped and never delivered: this setting accepts
	// that DATA LOSS. Leave it false (the default) and the connector refuses to
	// start with the error `postgres.source.slot_wal_gap` or
	// `postgres.source.slot_replaced` instead. Use it only after deciding that
	// the destination can be repaired some other way, and remove it once the
	// pipeline has resumed.
	LogreplAllowWALGap bool `json:"logrepl.allowWALGap" default:"false"`

	// LogreplRequireExistingSlot makes the connector refuse to create the
	// replication slot or the publication: both must already exist when it
	// starts, and a missing one stops the start with
	// `postgres.source.slot_missing` or `postgres.source.publication_missing`
	// instead of being created at the current WAL. Without it, a pipeline that
	// has no saved position creates both on its first start, which is what
	// you want for a new pipeline and a silent loss for a pipeline whose slot
	// and publication were created for it by something else (for example
	// `conduit migrate kafka-connect --cutover`) and have since gone. A
	// pipeline with a saved position already refuses a missing slot
	// (`postgres.source.slot_wal_gap`); this setting adds the refusal for the
	// one state that has no position yet. It cannot be combined with
	// `logrepl.allowWALGap`, which asks for the opposite.
	LogreplRequireExistingSlot bool `json:"logrepl.requireExistingSlot" default:"false"`

	// LogreplSlotIdentityCheckTimeout bounds the replication slot identity
	// check at start (#442), which reads the slot without consuming it to
	// find the connector's identity beacon. It decodes from the slot's
	// restart_lsn, so a long-running transaction that holds restart_lsn far
	// back makes it slower; on Postgres 17+ it also waits for the standbys in
	// synchronized_standby_slots. When it times out the start is refused with
	// postgres.source.slot_identity_check_failed and retried.
	LogreplSlotIdentityCheckTimeout time.Duration `json:"logrepl.slotIdentity.checkTimeout" default:"10m"`

	// LogreplSlotIdentityBeaconFailureTimeout is how long the connector keeps
	// an idle replication slot from advancing past its last identity beacon
	// while new beacons cannot be written (#442). After it, the slot advances
	// without a beacon so its WAL cannot fill the disk, and the connector
	// logs `postgres.source.slot_beacon_unavailable` as an error. Until a
	// beacon is written and delivered again, a restart is refused with
	// `postgres.source.slot_replaced` (an outage, never a loss). The connector
	// keeps trying, and recovers on its own once beacons can be written. The
	// WAL held back meanwhile is at most what the server writes in this time.
	LogreplSlotIdentityBeaconFailureTimeout time.Duration `json:"logrepl.slotIdentity.beaconFailureTimeout" default:"5m"`

	// WithAvroSchema determines whether the connector should attach an avro schema on each
	// record.
	WithAvroSchema bool `json:"logrepl.withAvroSchema" default:"true"`

	// LogreplSchemaDriftPolicy determines how the connector handles schema
	// drift (a DDL that changes a table's shape during CDC; DBZ-3 B1):
	//   - "halt" (default): emit a drift marker record, checkpoint before it,
	//     and stop with a terminal error until the pipeline is restarted to
	//     approve the change.
	//   - "evolve": accept additive changes silently; incompatible (narrowing)
	//     changes still halt.
	// "dlq" is reserved for a future version and rejected at validation.
	LogreplSchemaDriftPolicy logrepl.SchemaDriftPolicy `json:"logrepl.schemaDrift.policy" default:"halt"`

	// JSONInvalidUTF8 is what the source does with a json or jsonb value
	// (or an element of a json[] or jsonb[]) whose text is not valid UTF-8,
	// which only a database with server_encoding SQL_ASCII can hold:
	//   - "base64" (default): the field holds the standard base64 (RFC 4648,
	//     padded) of the value's bytes, and the record's metadata
	//     postgres.json.raw_bytes (postgres.json.raw_bytes.before for
	//     Before) lists the column as a JSON array of column names, for
	//     example ["doc"]. For an array column every non-NULL element is
	//     base64. Nothing is replaced, dropped or skipped. A consumer that
	//     does not read that metadata reads the base64 text as if it were
	//     the JSON value; set "halt" to fail closed instead.
	//   - "halt": the source stops with the error postgres.source.json_not_utf8.
	// Valid text is emitted unchanged either way.
	JSONInvalidUTF8 types.JSONInvalidUTF8 `json:"json.invalidUTF8" validate:"inclusion=base64|halt" default:"base64"`

	// LogreplImportDebeziumOffset starts the pipeline from a Debezium Postgres
	// connector's committed offset instead of a snapshot. It is written by
	// `conduit migrate kafka-connect --cutover`, not by hand. It applies only
	// while the pipeline has no position: the first acknowledged record writes
	// an ordinary position and the setting is ignored from then on (remove it
	// once the import is complete). Requires snapshotMode "never" and cdcMode
	// "logrepl", and an existing slot and publication, which import mode
	// never creates. Requires Conduit v0.19.0 or later, which acks a record
	// only after its position is persisted.
	LogreplImportDebeziumOffset string `json:"logrepl.import.debeziumOffset"`
}

// DebeziumImport parses LogreplImportDebeziumOffset. It returns nil and no
// error when the setting is empty.
func (c *Config) DebeziumImport() (*dbzoffset.Import, error) {
	if c.LogreplImportDebeziumOffset == "" {
		return nil, nil
	}
	imp, err := dbzoffset.ParseSetting(c.LogreplImportDebeziumOffset)
	if err != nil {
		return nil, err
	}
	return &imp, nil
}

// ValidateImport runs the offline import checks (D2, S10, Q4). Validate
// calls it; Open calls it again, so an import never runs on a config that
// skipped validation.
func (c *Config) ValidateImport() error {
	imp, err := c.DebeziumImport()
	if err != nil || imp == nil {
		return err
	}
	if c.SnapshotMode != SnapshotModeNever {
		return &dbzoffset.Error{Code: dbzoffset.CodeSnapshotModeConflict, Path: "snapshotMode",
			Message: fmt.Sprintf("snapshotMode is %q, but an import resumes from Debezium's offset with no snapshot", c.SnapshotMode),
			Fix:     "Set `snapshotMode: never`."}
	}
	if c.CDCMode != CDCModeLogrepl {
		return &dbzoffset.Error{Code: dbzoffset.CodeCDCModeConflict, Path: "cdcMode",
			Message: fmt.Sprintf("cdcMode is %q; an import needs logical replication stated explicitly", c.CDCMode),
			Fix:     "Set `cdcMode: logrepl`."}
	}
	if c.LogreplSlotName == imp.Setting.DebeziumSlotName {
		return &dbzoffset.Error{Code: dbzoffset.CodeSlotReuseUnsupported, Path: "logrepl.slotName",
			Message: fmt.Sprintf("logrepl.slotName %q is Debezium's slot; reusing it is not supported in this version", c.LogreplSlotName),
			Fix:     "Use the fresh slot `conduit migrate kafka-connect --cutover` created (`--slot-strategy fresh`). Reusing Debezium's slot arrives in a later release."}
	}
	return nil
}

// CodeRequireExistingSlotConflict is the stable code of the refusal to start
// with both logrepl.requireExistingSlot and logrepl.allowWALGap set.
const CodeRequireExistingSlotConflict = "postgres.source.require_existing_slot_conflict"

// ValidateRequireExistingSlot refuses a configuration in which two settings
// ask for opposite things. allowWALGap accepts a slot created again at the
// current WAL; requireExistingSlot refuses to create one. Taking either
// silently would be a guess about which one the operator meant (invariant 3),
// so it is an error. The check is in Validate, so a pipeline never starts
// with it.
func (c *Config) ValidateRequireExistingSlot() error {
	if c.LogreplRequireExistingSlot && c.LogreplAllowWALGap {
		return fmt.Errorf("%s: logrepl.requireExistingSlot and logrepl.allowWALGap are both true "+
			"(logrepl.requireExistingSlot). Fix: remove one. requireExistingSlot refuses to create a replication slot, "+
			"allowWALGap accepts a slot created again at the current WAL, so no start can satisfy both",
			CodeRequireExistingSlotConflict)
	}
	return nil
}

// Validate validates the provided config values.
func (c *Config) Validate(ctx context.Context) error {
	var errs []error
	if _, err := pgx.ParseConfig(c.URL); err != nil {
		errs = append(errs, fmt.Errorf("invalid url: %w", err))
	}

	err := c.DefaultSourceMiddleware.Validate(ctx)
	if err != nil {
		errs = append(errs, err)
	}

	// "dlq" and unknown values are rejected with a stable coded error
	// (postgres.schema_drift.policy.unsupported); the SDK default fills in
	// "halt" when the param is absent.
	if _, err := logrepl.ParseSchemaDriftPolicy(string(c.LogreplSchemaDriftPolicy)); err != nil {
		errs = append(errs, err)
	}

	if err := c.ValidateImport(); err != nil {
		errs = append(errs, err)
	}

	if err := c.ValidateRequireExistingSlot(); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}
