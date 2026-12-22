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

package postgres

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/csync"
	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/internal"
	"github.com/conduitio/conduit-connector-postgres/source"
	"github.com/conduitio/conduit-connector-postgres/source/cpool"
	"github.com/conduitio/conduit-connector-postgres/source/dbzoffset"
	"github.com/conduitio/conduit-connector-postgres/source/debezium"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Source is a Postgres source plugin.
type Source struct {
	sdk.UnimplementedSource

	iterator  source.Iterator
	config    source.Config
	pool      *pgxpool.Pool
	tableKeys map[string]string
	// compositeKeys holds the key columns, in key order, of every table whose
	// primary key has more than one column. A table is in tableKeys or here,
	// never both: single-column tables take exactly the paths they took
	// before composite keys were supported.
	compositeKeys map[string][]string
	// pkConstraints is the primary key constraint OID of every captured table.
	pkConstraints map[string]uint32
	// deferrable is the tables whose primary key constraint is DEFERRABLE.
	deferrable map[string]bool
	// json applies json.invalidUTF8 to the snapshot and CDC alike and
	// remembers the (table, column) pairs already warned about, for the life
	// of the source. Built by jsonPolicy.
	json *types.JSONPolicy
	// created is set by LifecycleOnCreated: Conduit is starting this
	// connector for the first time. Conduit calls it once per connector,
	// on the plugin it then opens.
	created bool
}

// assumeFirstStart is a test seam, false in production. This package's tests
// open many new sources without the LifecycleOnCreated call Conduit makes
// first, and set it in TestMain; the tests of the refusal clear it.
var assumeFirstStart bool

// LifecycleOnCreated records that this is the connector's first start. An
// Open with no position that does not follow it is a restart before the
// first acknowledgement, and a missing slot is then refused
// (logrepl.CodeStartPositionLost).
func (s *Source) LifecycleOnCreated(context.Context, config.Config) error {
	s.created = true
	return nil
}

// notFirstStart reports a start with no position (and no Debezium import)
// that Conduit did not announce as the connector's first: a restart before
// the first ack.
func (s *Source) notFirstStart(pos opencdc.Position, imp *dbzoffset.Import) bool {
	return len(pos) == 0 && imp == nil && !s.created && !assumeFirstStart
}

func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// NewSource returns the source wrapped in the SDK middleware its
// configuration declares.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(newSource())
}

// newSource returns the source without the SDK middleware, with the
// middleware defaults this connector pins. Tests wrap it to put a stub between
// the middleware and the connector.
func newSource() *Source {
	return &Source{
		tableKeys:     make(map[string]string),
		compositeKeys: make(map[string][]string),
		pkConstraints: make(map[string]uint32),
		deferrable:    make(map[string]bool),
		config: source.Config{
			DefaultSourceMiddleware: sdk.DefaultSourceMiddleware{
				// Pin the SDK's source batching off (sdk.batch.size 0, delay 0),
				// which is what this connector shipped with. Since SDK v0.18.0
				// the default is 100/adaptive, and that would lower the CDC
				// batch (effectiveCDCBatchSize(100) is 100, not the internal
				// 8192) and the snapshot FETCH size (see
				// docs/design-documents/20261027-default-source-batching.md in
				// ConduitIO/conduit). Non-nil pointers to 0 are what make
				// specgen emit default "0" into connector.yaml (the SDK's
				// overwriteDefaults treats a non-nil pointer as set).
				// TestSourceSpec_BatchingPinned guards this.
				SourceWithBatch: sdk.SourceWithBatch{
					BatchSize:  lang.Ptr(0),
					BatchDelay: lang.Ptr(time.Duration(0)),
				},
				// disable schema extraction by default, postgres will build its own schema
				SourceWithSchemaExtraction: sdk.SourceWithSchemaExtraction{
					PayloadEnabled: lang.Ptr(false),
					KeyEnabled:     lang.Ptr(false),
				},
			},
		},
	}
}

func (s *Source) Open(ctx context.Context, pos opencdc.Position) error {
	pool, err := cpool.New(ctx, s.config.URL)
	if err != nil {
		return fmt.Errorf("failed to create a connection pool to database: %w", err)
	}
	s.pool = pool

	logger := sdk.Logger(ctx)
	if s.readingAllTables() {
		logger.Info().Msg("Detecting all tables...")
		s.config.Tables, err = s.getAllTables(ctx)
		if err != nil {
			return fmt.Errorf("failed to connect to get all tables: %w", err)
		}
		logger.Info().
			Strs("tables", s.config.Tables).
			Int("count", len(s.config.Tables)).
			Msg("Successfully detected tables")
	}

	dbz, err := s.debeziumSettings(ctx)
	if err != nil {
		return err
	}

	// ensure we have keys for all tables
	for _, tableName := range s.config.Tables {
		if dbz != nil {
			// The Debezium mode keys on each relation's primary key from the
			// catalog (composite and absent keys included), and refuses an
			// identity that cannot carry it.
			// Invariant 3: a table whose old rows cannot carry the key is refused before any change is read.
			// guard: dbz-checktable-at-open tests=^TestSource_DebeziumOpenRefusesIdentityIndexWithoutKey$
			if err := debezium.CheckTable(ctx, s.pool, tableName); err != nil {
				return err
			}
			continue
		}
		pk, err := internal.ReadPrimaryKey(ctx, s.pool, internal.WrapSQLIdent(tableName))
		if err != nil {
			return fmt.Errorf("failed to find primary key for table %s: %w", tableName, err)
		}
		cols := pk.Columns
		s.pkConstraints[tableName] = pk.ConstraintOID
		if pk.Deferrable {
			s.deferrable[tableName] = true
		}
		if len(cols) == 1 {
			s.tableKeys[tableName] = cols[0]
		} else {
			s.compositeKeys[tableName] = cols
			sdk.Logger(ctx).Info().
				Str("table", tableName).
				Strs("key_columns", cols).
				Msg("table has a composite primary key; the record key holds every key column")
		}
		// Invariant 3: refuse a replica identity that drops the key from
		// deletes, before any change is read (#380).
		if err := logrepl.CheckReplicaIdentity(ctx, s.pool, tableName, cols...); err != nil {
			return err
		}
		if s.config.WithAvroSchema {
			// Invariant 6: an unchanged TOASTed value is never encoded as
			// NULL; under Avro such an update stops the source. Warn before
			// the first one (warning only, never a refusal).
			logrepl.WarnToastIdentity(ctx, s.pool, tableName)
		}
	}

	// Invariant 6: json text that is not valid UTF-8 is never replaced; it is
	// emitted as base64 or halts (json.invalidUTF8). Warn now if the
	// database allows such text.
	s.warnJSONServerEncoding(ctx, s.pool, s.config.Tables)

	imp, err := s.debeziumImport(ctx, pos)
	if err != nil {
		return err
	}

	driftPolicy := s.config.LogreplSchemaDriftPolicy
	if dbz != nil {
		// debezium.schema.drift replaces logrepl.schemaDrift.policy in this
		// mode (default evolve, as Debezium does not halt on DDL).
		driftPolicy = logrepl.SchemaDriftPolicy(dbz.SchemaDrift)
	}

	switch s.config.CDCMode {
	case source.CDCModeAuto:
		// TODO add logic that checks if the DB supports logical replication
		// (since that's the only thing we support at the moment)
		fallthrough
	case source.CDCModeLogrepl:
		cfg := s.logreplConfig(pos, imp)
		// The connector ID is what proves later that this connector
		// created its slot and publication (#557).
		cfg.OwnerID = sdk.ConnectorIDFromContext(ctx)
		cfg.NotFirstStart = s.notFirstStart(pos, imp)
		cfg.SchemaDriftPolicy = driftPolicy
		cfg.Debezium = dbz
		i, err := logrepl.NewCombinedIterator(ctx, s.pool, cfg)
		if err != nil {
			return fmt.Errorf("failed to create logical replication iterator: %w", err)
		}
		s.iterator = i
	default:
		// shouldn't happen, config was validated
		return fmt.Errorf("unsupported CDC mode %q", s.config.CDCMode)
	}
	return nil
}

// logreplConfig maps the source configuration onto the logical replication
// iterator's. A method of its own so a test can check the mapping without a
// database.
func (s *Source) logreplConfig(pos opencdc.Position, imp *dbzoffset.Import) logrepl.Config {
	return logrepl.Config{
		Position:                pos,
		SlotName:                s.config.LogreplSlotName,
		PublicationName:         s.config.LogreplPublicationName,
		Tables:                  s.config.Tables,
		TableKeys:               s.tableKeys,
		CompositeKeys:           s.compositeKeys,
		PKConstraints:           s.pkConstraints,
		DeferrablePK:            s.deferrable,
		WithSnapshot:            s.config.SnapshotMode == source.SnapshotModeInitial,
		WithAvroSchema:          s.config.WithAvroSchema,
		BatchSize:               *s.config.BatchSize,
		SnapshotFetchSize:       s.config.SnapshotFetchSize,
		SchemaDriftPolicy:       s.config.LogreplSchemaDriftPolicy,
		AllowWALGap:             s.config.LogreplAllowWALGap,
		AllowTruncateSkip:       s.config.LogreplAllowTruncateSkip,
		AllowUnverifiedSlot:     s.config.LogreplAllowUnverifiedSlot,
		AllowSlotTakeover:       s.config.LogreplAllowSlotTakeover,
		AllowPublicationFilters: s.config.LogreplAllowPublicationFilters,
		IdentityCheckTimeout:    s.config.LogreplSlotIdentityCheckTimeout,
		BeaconFailureTimeout:    s.config.LogreplSlotIdentityBeaconFailureTimeout,
		Import:                  imp,
		JSON:                    s.jsonPolicy(),
	}
}

// jsonPolicy returns the source's types.JSONPolicy for json.invalidUTF8,
// building it on first use.
func (s *Source) jsonPolicy() *types.JSONPolicy {
	if s.json == nil {
		s.json = types.NewJSONPolicy(s.config.JSONInvalidUTF8)
	}
	return s.json
}

// debeziumSettings returns the Debezium mode's settings, or nil in the
// default mode. It validates them again, so Open never runs the mode on a
// config that skipped validation, and a standalone build refuses it here
// too (decision 18).
func (s *Source) debeziumSettings(ctx context.Context) (*debezium.Settings, error) {
	if err := s.config.ValidateDebezium(); err != nil {
		return nil, err
	}
	d := s.config.Debezium.Settings()
	if !d.Enabled {
		return nil, nil
	}
	sdk.Logger(ctx).Info().
		Str("compat", d.Compat).
		Str("topic_prefix", d.TopicPrefix).
		Msg("Debezium mode: records carry Debezium-typed values for the debezium.encode processor")
	return &d, nil
}

// debeziumImport returns the Debezium offset import to apply, or nil (#341
// D2). The import applies only to a pipeline with no position; with one, the
// setting is ignored with a warning, so an import never moves an existing
// position forward or back. Before returning it runs the preflight against
// Postgres: every check must pass before replication starts.
func (s *Source) debeziumImport(ctx context.Context, pos opencdc.Position) (*dbzoffset.Import, error) {
	if s.config.LogreplImportDebeziumOffset == "" {
		return nil, nil
	}
	// D2: with a position the setting plays no part, so it is not even
	// validated again here.
	if len(pos) > 0 {
		sdk.Logger(ctx).Warn().Msg("import ignored: pipeline has a position; remove logrepl.import.debeziumOffset")
		return nil, nil
	}
	if err := s.config.ValidateImport(); err != nil {
		return nil, err
	}
	imp, err := s.config.DebeziumImport()
	if err != nil {
		return nil, err
	}

	sysID, err := s.identifySystem(ctx)
	if err != nil {
		return nil, err
	}
	if _, err := dbzoffset.Preflight(ctx, s.pool, *imp, dbzoffset.Target{
		SlotName:         s.config.LogreplSlotName,
		PublicationName:  s.config.LogreplPublicationName,
		Tables:           s.config.Tables,
		SystemIdentifier: sysID,
	}); err != nil {
		return nil, err
	}
	for _, w := range imp.Warnings {
		sdk.Logger(ctx).Warn().Msg("debezium offset import: " + w)
	}
	return imp, nil
}

// identifySystem reads the server's system identifier with IDENTIFY_SYSTEM
// on a replication connection.
func (s *Source) identifySystem(ctx context.Context) (string, error) {
	conn, err := s.pool.Acquire(cpool.WithReplication(ctx))
	if err != nil {
		return "", fmt.Errorf("import preflight: could not open a replication connection: %w", err)
	}
	defer conn.Release()
	res, err := pglogrepl.IdentifySystem(ctx, conn.Conn().PgConn())
	if err != nil {
		return "", fmt.Errorf("import preflight: IDENTIFY_SYSTEM failed: %w", err)
	}
	return res.SystemID, nil
}

func (s *Source) ReadN(ctx context.Context, n int) ([]opencdc.Record, error) {
	return s.iterator.NextN(ctx, n)
}

func (s *Source) Ack(ctx context.Context, pos opencdc.Position) error {
	return s.iterator.Ack(ctx, pos)
}

func (s *Source) Teardown(ctx context.Context) error {
	logger := sdk.Logger(ctx)

	var errs []error
	if s.iterator != nil {
		logger.Debug().Msg("Tearing down iterator...")
		if err := s.iterator.Teardown(ctx); err != nil {
			logger.Warn().Err(err).Msg("Failed to tear down iterator")
			errs = append(errs, fmt.Errorf("failed to tear down iterator: %w", err))
		}
	}
	if s.pool != nil {
		logger.Debug().Msg("Closing connection pool...")
		err := csync.RunTimeout(ctx, s.pool.Close, time.Minute)
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to close DB connection pool: %w", err))
		}
	}
	return errors.Join(errs...)
}

func (s *Source) LifecycleOnDeleted(ctx context.Context, cfg config.Config) error {
	oldConfig, err := parseDeletedConfig(cfg)
	if err != nil {
		return fmt.Errorf("lifecycle delete event: failed to parse configuration: %w", err)
	}

	switch oldConfig.CDCMode {
	case source.CDCModeAuto:
		fallthrough // TODO: Adjust as `auto` changes.
	case source.CDCModeLogrepl:
		if !oldConfig.LogreplAutoCleanup {
			sdk.Logger(ctx).Warn().Msg("Skipping logrepl auto cleanup")
			return nil
		}

		return logrepl.Cleanup(ctx, logrepl.CleanupConfig{
			URL:             oldConfig.URL,
			SlotName:        oldConfig.LogreplSlotName,
			PublicationName: oldConfig.LogreplPublicationName,
			// Invariant 3 (#557): only what this connector created is
			// dropped.
			OwnerID: sdk.ConnectorIDFromContext(ctx),
		})
	default:
		sdk.Logger(ctx).Warn().Msgf("cannot handle CDC mode %q", oldConfig.CDCMode)
		return nil
	}
}

// parseDeletedConfig decodes the config of a deleted connector for
// LifecycleOnDeleted. Conduit passes the config the connector last started
// with, which for a pipeline that imported a Debezium offset before #501 has
// logrepl.import.debeziumOffset and no confirmation. sdk.Util.ParseConfig
// runs Config.Validate, whose import refusal would then fail the delete and
// leave the slot and publication behind (#502 review). Deleting reads no
// records, so this checks the config against the parameters but skips
// Config.Validate: the refusal stays on Validate and Open, which every start
// goes through.
func parseDeletedConfig(cfg config.Config) (source.Config, error) {
	var c source.Config
	params := Connector.NewSpecification().SourceParams
	sanitized := maps.Clone(cfg).Sanitize().ApplyDefaults(params)
	if err := sanitized.Validate(params); err != nil {
		return c, fmt.Errorf("config invalid: %w", err)
	}
	if err := sanitized.DecodeInto(&c); err != nil {
		return c, err
	}
	return c, nil
}

func (s *Source) readingAllTables() bool {
	return len(s.config.Tables) == 1 && s.config.Tables[0] == source.AllTablesWildcard
}

func (s *Source) getAllTables(ctx context.Context) ([]string, error) {
	query := "SELECT tablename FROM pg_tables WHERE schemaname = 'public'"

	rows, err := s.pool.Query(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tables []string
	for rows.Next() {
		var tableName string
		if err := rows.Scan(&tableName); err != nil {
			return nil, fmt.Errorf("failed to scan table name: %w", err)
		}
		tables = append(tables, tableName)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("rows error: %w", err)
	}
	return tables, nil
}
