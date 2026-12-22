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
	"github.com/conduitio/conduit-connector-postgres/source/debezium"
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
	// removed when the connector is deleted. Either is removed only if this
	// connector created it (it carries this connector's owner mark, written
	// since v0.28.5), and the publication only if no other logical
	// replication slot remains in the database; anything else is kept and
	// logged with `postgres.cleanup.slot_kept` or
	// `postgres.cleanup.publication_kept`. Another backend that streams from
	// the slot is never terminated.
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
	// the destination can be repaired some other way, and remove it after a
	// record has been delivered (until a position with the new slot key is
	// saved, a restart from the old position is refused again).
	LogreplAllowWALGap bool `json:"logrepl.allowWALGap" default:"false"`

	// LogreplAllowTruncateSkip lets the logical replication source skip a
	// TRUNCATE. OpenCDC has no truncate operation (and the Debezium mode does
	// not emit truncate events), so a TRUNCATE cannot be delivered, and the
	// rows it removed would stay in the destination. Leave it false (the
	// default) and the source stops at the first TRUNCATE of a captured table
	// with `postgres.source.truncate_refused`, before acknowledging anything
	// past it, and refuses to start on a publication that does not publish
	// TRUNCATE with `postgres.source.publication_skips_truncate`, because
	// Postgres would then drop them without the source ever seeing them.
	// Setting it skips every TRUNCATE with a warning that names the tables
	// (DATA LOSS: the destination keeps the truncated rows; repair it another
	// way, for example by re-snapshotting). It applies to both output modes.
	LogreplAllowTruncateSkip bool `json:"logrepl.allowTruncateSkip" default:"false"`

	// LogreplAllowUnverifiedSlot lets the connector resume from a saved
	// position on a replication slot that is past that position when nothing
	// can prove the slot is the pipeline's own: on Postgres 13, or a standby,
	// which cannot carry the connector's slot identity beacons (refused
	// otherwise with `postgres.source.slot_identity_unverifiable`), and for a
	// position written by a connector version before v0.17.5, which carries
	// no slot identity (refused otherwise with
	// `postgres.source.slot_identity_unverified`). A slot another client
	// advanced or replaced looks the same as the pipeline's own there.
	// Setting it accepts the slot with a warning on every start where it is
	// past the position; if another client did move it, the changes in
	// between are skipped and never delivered (DATA LOSS). Set it once after
	// upgrading from a version that accepted such slots, or to resume from a
	// snapshot position, and remove it after the first change was delivered.
	LogreplAllowUnverifiedSlot bool `json:"logrepl.allowUnverifiedSlot" default:"false"`

	// LogreplAllowSlotTakeover lets a source with no saved position (a new
	// connector, or one that never saved a position) use a replication slot
	// that already exists although it cannot prove it created that slot. Two
	// sources on the same slot consume each other's changes, and deleting one
	// drops the slot the other depends on, so this is refused by default with
	// the error `postgres.source.slot_owned_elsewhere`: most often a second
	// source on the same database that kept the default
	// `logrepl.slotName`. Give each source its own `logrepl.slotName` and
	// `logrepl.publicationName` instead. Set this only to take over a slot on
	// purpose (DATA LOSS for any other source or client still using it: it
	// loses the changes this source consumes), and remove it after the first
	// start: from then on the slot carries this connector's owner mark. It
	// can also lose changes this source has not read yet: if this source ran
	// before on a slot of this name and that slot was replaced, the takeover
	// adopts the replacement, and the changes the old slot held that were
	// never delivered are lost. Set it only when you accept that.
	LogreplAllowSlotTakeover bool `json:"logrepl.allowSlotTakeover" default:"false"`

	// LogreplAllowPublicationFilters lets the source stream from a
	// publication that has a row filter (`FOR TABLE t WHERE ...`) or a column
	// list (`FOR TABLE t (a, b)`) on a configured table (Postgres 15+).
	// Postgres then leaves out the rows the filter rejects and the columns
	// not listed, before the source sees them and with no error, so the start
	// is refused by default with `postgres.source.publication_filtered`. Set
	// this only if the publication filters on purpose and the destination
	// must not get those rows or columns (DATA LOSS otherwise: they are never
	// delivered); every start then logs a warning naming the filtered tables.
	LogreplAllowPublicationFilters bool `json:"logrepl.allowPublicationFilters" default:"false"`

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
	// connector's committed offset instead of a snapshot. You set it by hand;
	// no Conduit command writes it into a pipeline config yet. It applies only
	// while the pipeline has no position: the first acknowledged record writes
	// an ordinary position, and from then on the connector ignores the offset
	// and logs a warning. Remove the setting once the import is complete.
	// Configuration is validated before the connector checks for a position,
	// so a config that still sets this value without
	// logrepl.import.debeziumOffset.confirmNoSkippedRecords is refused with
	// `postgres.import.delivery_unconfirmed` even after the import finished;
	// remove the setting, or confirm it. Requires snapshotMode "never" and
	// cdcMode "logrepl", and an existing slot and publication, which import
	// mode never creates. Requires Conduit v0.19.0 or later, which acks a
	// record only after its position is persisted.
	LogreplImportDebeziumOffset string `json:"logrepl.import.debeziumOffset"`

	// LogreplImportDebeziumOffsetConfirmNoSkippedRecords is the operator's
	// attestation that the Debezium connector whose offset
	// logrepl.import.debeziumOffset imports delivered every record up to that
	// offset to Kafka. Without it, a config that sets
	// logrepl.import.debeziumOffset is refused with
	// `postgres.import.delivery_unconfirmed`, on every start, whether or not
	// the pipeline already has a position. Set it to true only if, for the
	// whole time Debezium ran up to the exported offset, its Kafka Connect
	// config had `errors.tolerance=none`,
	// `event.processing.failure.handling.mode=fail`, and producer acks `all`
	// (or `-1`, the same setting) in the connector's `producer.override.acks`,
	// or the worker's `producer.acks`, with the topics' `min.insync.replicas` above 1 and
	// unclean leader election off. Under any other setting Debezium can commit
	// an offset past a record that never reached Kafka, and the import skips
	// that record: A FALSE CONFIRMATION LOSES RECORDS. The connector cannot
	// read the Kafka Connect config, so it cannot check this itself.
	LogreplImportDebeziumOffsetConfirmNoSkippedRecords bool `json:"logrepl.import.debeziumOffset.confirmNoSkippedRecords" default:"false"`

	// Debezium switches the source to Debezium-compatible output: records
	// carry Debezium-typed values and debezium.* metadata for the
	// debezium.encode processor, which writes the bytes a Debezium Postgres
	// connector would. Requires the built-in connector (builtin:postgres).
	Debezium DebeziumConfig `json:"debezium"`
}

// DebeziumConfig holds the debezium.* settings. Every setting other than
// enabled must keep its default while enabled is false, and this version
// accepts only the default handling modes; see debezium.Settings.Validate.
type DebeziumConfig struct {
	// Enabled switches the output mode. Off by default; with it off the
	// connector's output is unchanged.
	Enabled bool `json:"enabled" default:"false"`
	// Compat is the Debezium version boundary the output emulates: "2.6"
	// (Debezium 2.6 to 2.7) or "3.5" (3.5 and later).
	Compat string `json:"compat" default:"3.5"`
	// Version is the source.version value. Empty means the release the
	// output was verified against for the compat level (2.7.4.Final for
	// 2.6, 3.7.0.Final for 3.5). Set it by hand to the Debezium
	// version that produced the offset; no Conduit command sets it.
	Version string `json:"version"`
	// FormatVersion is the revision of Conduit's emulation; only 1 exists.
	FormatVersion int `json:"format.version" default:"1"`
	// TopicPrefix is Debezium's topic.prefix: the first part of every topic
	// name, source.name, and the schema names. Required when enabled.
	TopicPrefix string `json:"topic.prefix"`
	// TopicDelimiter is Debezium's topic.delimiter.
	TopicDelimiter string `json:"topic.delimiter" default:"."`
	// ProvideTransactionMetadata is Debezium's provide.transaction.metadata:
	// fill each event's transaction block. The transaction topic is not
	// produced.
	ProvideTransactionMetadata bool `json:"provide.transaction.metadata" default:"false"`
	// SkippedOperations is Debezium's skipped.operations. Only "t" (no
	// truncate events, Debezium's default) is supported in this version. A
	// TRUNCATE still stops the source unless logrepl.allowTruncateSkip.
	SkippedOperations string `json:"skipped.operations" default:"t"`
	// UnavailableValuePlaceholder is Debezium's
	// unavailable.value.placeholder, written for unchanged TOAST values.
	UnavailableValuePlaceholder string `json:"unavailable.value.placeholder" default:"__debezium_unavailable_value"`
	// MoneyFractionDigits is Debezium's money.fraction.digits, the scale of
	// money columns.
	MoneyFractionDigits int `json:"money.fraction.digits" default:"2"`
	// DecimalHandlingMode is Debezium's decimal.handling.mode. Only
	// "precise" is supported in this version.
	DecimalHandlingMode string `json:"decimal.handling.mode" default:"precise"`
	// TimePrecisionMode is Debezium's time.precision.mode. Only "adaptive"
	// is supported in this version.
	TimePrecisionMode string `json:"time.precision.mode" default:"adaptive"`
	// BinaryHandlingMode is Debezium's binary.handling.mode. Only "bytes" is
	// supported in this version.
	BinaryHandlingMode string `json:"binary.handling.mode" default:"bytes"`
	// IntervalHandlingMode is Debezium's interval.handling.mode. Only
	// "numeric" is supported in this version.
	IntervalHandlingMode string `json:"interval.handling.mode" default:"numeric"`
	// HstoreHandlingMode is Debezium's hstore.handling.mode. Only "json" is
	// supported in this version.
	HstoreHandlingMode string `json:"hstore.handling.mode" default:"json"`
	// SchemaDrift is the schema drift policy in this mode, used instead of
	// logrepl.schemaDrift.policy. Only "evolve" (additive changes pass,
	// narrowing ones halt) is supported in this version; "halt" is refused
	// until the debezium.encode processor passes drift markers through.
	SchemaDrift string `json:"schema.drift" default:"evolve"`
	// SkipLogicalMessages skips Postgres logical decoding messages
	// (pg_logical_emit_message) instead of stopping on the first one.
	// Debezium writes every message to <prefix>.message; this version cannot
	// yet, so by default the source stops with the error
	// `debezium.logical_message_unsupported`, naming the message prefix and
	// LSN. With this on, each skipped message is logged (prefix, LSN) and
	// counted, and is NOT delivered: THAT IS DATA LOSS for any consumer of
	// <prefix>.message. Use it only when nothing depends on those messages.
	SkipLogicalMessages bool `json:"skipLogicalMessages" default:"false"`
}

// Settings returns the settings in the form the debezium package uses. The
// settings this version does not expose keep their defaults. A zero
// DebeziumConfig (a Config built in code, without the specification's
// defaults) is the default, disabled mode.
func (d DebeziumConfig) Settings() debezium.Settings {
	s := debezium.DefaultSettings()
	if d == (DebeziumConfig{}) {
		return s
	}
	s.Enabled = d.Enabled
	s.Compat = d.Compat
	s.Version = d.Version
	s.FormatVersion = d.FormatVersion
	s.TopicPrefix = d.TopicPrefix
	s.TopicDelimiter = d.TopicDelimiter
	s.ProvideTransactionMetadata = d.ProvideTransactionMetadata
	s.SkippedOperations = d.SkippedOperations
	s.UnavailableValuePlaceholder = d.UnavailableValuePlaceholder
	s.MoneyFractionDigits = d.MoneyFractionDigits
	s.DecimalHandlingMode = d.DecimalHandlingMode
	s.TimePrecisionMode = d.TimePrecisionMode
	s.BinaryHandlingMode = d.BinaryHandlingMode
	s.IntervalHandlingMode = d.IntervalHandlingMode
	s.HstoreHandlingMode = d.HstoreHandlingMode
	s.SchemaDrift = d.SchemaDrift
	s.SkipLogicalMessages = d.SkipLogicalMessages
	return s
}

// ValidateDebezium checks the debezium.* settings and the settings the mode
// constrains. Every failure is coded debezium.config_invalid. Validate
// calls it; Open calls it again.
func (c *Config) ValidateDebezium() error {
	s := c.Debezium.Settings()
	if err := s.Validate(); err != nil {
		return err
	}
	if !s.Enabled {
		return nil
	}
	// Invariant 3: the mode has no snapshot yet, so a snapshot is refused rather than skipped.
	// guard: dbz-snapshot-mode-refused tests=^TestConfig_ValidateDebezium$
	if c.SnapshotMode != SnapshotModeNever {
		return &debezium.Error{Code: debezium.CodeConfigInvalid,
			Message: fmt.Sprintf("snapshotMode is %q; the Debezium mode does not snapshot in this version", c.SnapshotMode),
			Fix:     "Set `snapshotMode: never` (the snapshot arrives in a later version), or resume from a Debezium offset with logrepl.import.debeziumOffset."}
	}
	// guard: dbz-schema-extract-refused tests=^TestConfig_ValidateDebezium$
	if extract := c.SourceWithSchemaExtraction; (extract.PayloadEnabled != nil && *extract.PayloadEnabled) ||
		(extract.KeyEnabled != nil && *extract.KeyEnabled) {
		return &debezium.Error{Code: debezium.CodeConfigInvalid,
			Message: "sdk.schema.extract is on; in the Debezium mode the row schema travels in debezium.descriptor, and extracted schemas would add registry subjects Debezium never creates",
			Fix:     "Set `sdk.schema.extract.payload.enabled: false` and `sdk.schema.extract.key.enabled: false`."}
	}
	return nil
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
	// Invariant 3: Debezium can commit an offset past a record it failed to
	// deliver (errors.tolerance=all, a non-fail
	// event.processing.failure.handling.mode, producer acks 0 or 1), and
	// importing that offset skips the record. Only the operator can see the
	// Kafka Connect config, so the import is refused until they confirm it
	// (#501).
	// guard: import-delivery-unconfirmed-refused tests=^TestConfig_ValidateImport$
	if !c.LogreplImportDebeziumOffsetConfirmNoSkippedRecords {
		return &dbzoffset.Error{Code: dbzoffset.CodeDeliveryUnconfirmed, Path: dbzoffset.ConfirmPath,
			Message: dbzoffset.SettingPath + " is set without " + dbzoffset.ConfirmPath + "; the connector cannot " +
				"tell whether Debezium skipped records before the offset it committed",
			Fix: dbzoffset.FixDeliveryUnconfirmed}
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
			Fix:     dbzoffset.FixSlotReuse}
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

	if err := c.ValidateDebezium(); err != nil {
		errs = append(errs, err)
	}

	return errors.Join(errs...)
}
