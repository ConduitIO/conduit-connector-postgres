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

package test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/csync"
	"github.com/conduitio/conduit-connector-postgres/source/cpool"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
)

// envPort returns the value of the environment variable name, or def. The
// compose stack in test/docker-compose.yml publishes the same variables, so a
// suite that starts its own project (test/externalstate) can run next to a
// developer's `make test` stack without sharing a port.
func envPort(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// RepmgrConnString is a replication user connection string for the test postgres
// (port CONDUIT_PG_TEST_PORT, default 5433).
var RepmgrConnString = "postgres://repmgr:repmgrmeroxa@127.0.0.1:" + envPort("CONDUIT_PG_TEST_PORT", "5433") + "/meroxadb?sslmode=disable"

// RegularConnString is a non-replication user connection string for the test postgres.
var RegularConnString = "postgres://meroxauser:meroxapass@127.0.0.1:" + envPort("CONDUIT_PG_TEST_PORT", "5433") + "/meroxadb?sslmode=disable"

// SQLASCIIRepmgrConnString and SQLASCIIRegularConnString are
// RepmgrConnString and RegularConnString for meroxadb_sqlascii, a database
// of the same server whose server_encoding is SQL_ASCII
// (test/initdb/01-sqlascii-db.sql). It stores json text unchecked, so it
// can hold json that is not valid UTF-8.
var (
	SQLASCIIRepmgrConnString  = strings.Replace(RepmgrConnString, "/meroxadb?", "/meroxadb_sqlascii?", 1)
	SQLASCIIRegularConnString = strings.Replace(RegularConnString, "/meroxadb?", "/meroxadb_sqlascii?", 1)
)

// failIfSQLASCIIMissing fails the test with the fix when err says that
// meroxadb_sqlascii does not exist. test/initdb creates it only when the
// compose volume is first initialized, so a volume created before the
// database was added lacks it, and recreating the containers (make test
// does) does not add it.
func failIfSQLASCIIMissing(t *testing.T, connString string, err error) {
	t.Helper()
	var pgErr *pgconn.PgError
	if strings.Contains(connString, "/meroxadb_sqlascii?") && errors.As(err, &pgErr) && pgErr.Code == "3D000" {
		t.Fatalf("database meroxadb_sqlascii does not exist: the test volume predates test/initdb/01-sqlascii-db.sql. " +
			"Recreate it with `docker compose -f test/docker-compose.yml down -v`, then start the stack again (make test)")
	}
}

// BouncerConnString connects the regular user through the test PgBouncer
// (test/docker-compose.yml, test/pgbouncer/pgbouncer.ini): transaction pooling,
// two server connections, and prepared-statement tracking
// (max_prepared_statements=200), so prepared statements are shared between the
// clients of a server connection.
// The port is CONDUIT_PG_TEST_BOUNCER_PORT, default 6432.
var BouncerConnString = "postgres://meroxauser:meroxapass@127.0.0.1:" + envPort("CONDUIT_PG_TEST_BOUNCER_PORT", "6432") + "/meroxadb?sslmode=disable"

// BouncerSingleConnString is BouncerConnString through a pool of one server
// connection (the meroxadb_single alias), so all its clients share one server
// connection and its prepared statements.
const BouncerSingleConnString = "postgres://meroxauser:meroxapass@127.0.0.1:6432/meroxadb_single?sslmode=disable"

// TestTableAvroSchemaV1 is the Avro schema representation of the test table
// defined through testTableCreateQuery.
// The fields are sorted by name. Every column but the primary key is nullable,
// so it is ["null", T] with a default of null (#326).
const TestTableAvroSchemaV1 = `{
    "type": "record",
    "name": "%s",
    "fields":
    [
        {"name":"UppercaseColumn1","type":["null","int"],"default":null},
        {"name":"column1","type":["null","string"],"default":null},
        {"name":"column2","type":["null","int"],"default":null},
        {"name":"column3","type":["null","boolean"],"default":null},
        {"name":"column4","type":["null",{"type":"bytes","logicalType":"decimal","precision":16,"scale":3}],"default":null},
        {"name":"column5","type":["null",{"type":"bytes","logicalType":"decimal","precision":5}],"default":null},
        {"name":"column6","type":["null","string"],"default":null},
        {"name":"column7","type":["null","string"],"default":null},
        {"name":"id","type":"long"},
        {"name":"key","type":["null","bytes"],"default":null}
    ]
}`

// TestTableAvroSchemaV2 is TestTableAvroSchemaV1 with `column101` (local-timestamp-micros) added.
const TestTableAvroSchemaV2 = `{
    "type": "record",
    "name": "%s",
    "fields":
    [
        {"name":"UppercaseColumn1","type":["null","int"],"default":null},
        {"name":"column1","type":["null","string"],"default":null},
        {"name":"column101","type":["null",{"type":"long","logicalType":"local-timestamp-micros"}],"default":null},
        {"name":"column2","type":["null","int"],"default":null},
        {"name":"column3","type":["null","boolean"],"default":null},
        {"name":"column4","type":["null",{"type":"bytes","logicalType":"decimal","precision":16,"scale":3}],"default":null},
        {"name":"column5","type":["null",{"type":"bytes","logicalType":"decimal","precision":5}],"default":null},
        {"name":"column6","type":["null","string"],"default":null},
        {"name":"column7","type":["null","string"],"default":null},
        {"name":"id","type":"long"},
        {"name":"key","type":["null","bytes"],"default":null}
    ]
}`

// TestTableAvroSchemaV3 is TestTableAvroSchemaV2 with `column4` and `column5` dropped.
const TestTableAvroSchemaV3 = `{
    "type": "record",
    "name": "%s",
    "fields":
    [
        {"name":"UppercaseColumn1","type":["null","int"],"default":null},
        {"name":"column1","type":["null","string"],"default":null},
        {"name":"column101","type":["null",{"type":"long","logicalType":"local-timestamp-micros"}],"default":null},
        {"name":"column2","type":["null","int"],"default":null},
        {"name":"column3","type":["null","boolean"],"default":null},
        {"name":"column6","type":["null","string"],"default":null},
        {"name":"column7","type":["null","string"],"default":null},
        {"name":"id","type":"long"},
        {"name":"key","type":["null","bytes"],"default":null}
    ]
}`

// TestTableKeyAvroSchema is the Avro schema for the test table's key column.
const TestTableKeyAvroSchema = `{
    "type": "record",
    "name": "%s",
    "fields":
    [
        {"name":"id","type":"long"}
    ]
}`

// When updating this table, TestTableAvroSchemaV1 needs to be updated too.
const testTableCreateQuery = `
		CREATE TABLE %q (
		id bigserial PRIMARY KEY,
		key bytea,
		column1 varchar(256),
		column2 integer,
		column3 boolean,
		column4 numeric(16,3),
		column5 numeric(5),
		column6 jsonb,
		column7 json,
		"UppercaseColumn1" integer
	)`

type Querier interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func ConnectPool(ctx context.Context, t *testing.T, connString string) *pgxpool.Pool {
	is := is.New(t)
	pool, err := cpool.New(ctx, connString)
	failIfSQLASCIIMissing(t, connString, err)
	is.NoErr(err)
	t.Cleanup(func() {
		// close connection with fresh context
		is := is.New(t)
		is.NoErr(csync.RunTimeout(context.Background(), pool.Close, time.Second*10))
	})
	return pool
}

func ConnectSimple(ctx context.Context, t *testing.T, connString string) *pgx.Conn {
	is := is.New(t)
	pool := ConnectPool(ctx, t, connString)
	conn, err := pool.Acquire(ctx)
	failIfSQLASCIIMissing(t, connString, err)
	is.NoErr(err)
	t.Cleanup(func() {
		conn.Release()
	})
	return conn.Conn()
}

// SetupTestTable creates a new table and returns its name.
func SetupEmptyTestTable(ctx context.Context, t *testing.T, conn Querier) string {
	table := RandomIdentifier(t)
	SetupEmptyTestTableWithName(ctx, t, conn, table)
	return table
}

func SetupEmptyTestTableWithName(ctx context.Context, t *testing.T, conn Querier, table string) {
	is := is.New(t)

	query := fmt.Sprintf(testTableCreateQuery, table)
	_, err := conn.Exec(ctx, query)
	is.NoErr(err)

	t.Cleanup(func() {
		query := `DROP TABLE %q`
		query = fmt.Sprintf(query, table)
		_, err := conn.Exec(context.Background(), query)
		is.NoErr(err)
	})
}

func SetupTestTableWithName(ctx context.Context, t *testing.T, conn Querier, table string) {
	is := is.New(t)
	SetupEmptyTestTableWithName(ctx, t, conn, table)

	query := `
		INSERT INTO %q (key, column1, column2, column3, column4, column5, column6, column7, "UppercaseColumn1")
		VALUES ('1', 'foo', 123, false, 12.2, 4, '{"foo": "bar"}', '{"foo": "baz"}', 1),
		('2', 'bar', 456, true, 13.42, 8, '{"foo": "bar"}', '{"foo": "baz"}', 2),
		('3', 'baz', 789, false, null, 9, '{"foo": "bar"}', '{"foo": "baz"}', 3),
		('4', null, null, null, 91.1, null, null, null, null)`
	query = fmt.Sprintf(query, table)
	_, err := conn.Exec(ctx, query)
	is.NoErr(err)
}

// SetupTestTable creates a new table and returns its name.
func SetupTestTable(ctx context.Context, t *testing.T, conn Querier) string {
	table := RandomIdentifier(t)
	SetupTestTableWithName(ctx, t, conn, table)
	return table
}

func CreateReplicationSlot(t *testing.T, conn Querier, slotName string) {
	is := is.New(t)

	_, err := conn.Exec(
		context.Background(),
		"SELECT pg_create_logical_replication_slot($1, $2)",
		slotName,
		"pgoutput",
	)
	is.NoErr(err)

	t.Cleanup(func() {
		// A test that closed its replication connection can still find the
		// slot active for a moment: the server's walsender exits after the
		// client is gone. Retry while the slot is in use (SQLSTATE 55006)
		// instead of failing a test that passed.
		deadline := time.Now().Add(10 * time.Second)
		for {
			_, err := conn.Exec(
				context.Background(),
				"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1",
				slotName,
			)
			var pgErr *pgconn.PgError
			if err == nil || !errors.As(err, &pgErr) || pgErr.Code != "55006" || time.Now().After(deadline) {
				is.NoErr(err)
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	})
}

func CreatePublication(t *testing.T, conn Querier, pubName string, tables []string) {
	is := is.New(t)

	quotedTables := make([]string, 0, len(tables))
	for _, t := range tables {
		// don't use internal.WrapSQLIdent to prevent import cycle
		quotedTables = append(quotedTables, strconv.Quote(t))
	}

	_, err := conn.Exec(
		context.Background(),
		fmt.Sprintf("CREATE PUBLICATION %s FOR TABLE %s", pubName, strings.Join(quotedTables, ",")),
	)
	is.NoErr(err)

	t.Cleanup(func() {
		_, err := conn.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", pubName))
		is.NoErr(err)
	})
}

// maxIdentifierLen is Postgres' NAMEDATALEN-1. Longer identifiers are
// silently truncated, which makes two distinct long names collapse into one.
const maxIdentifierLen = 63

var (
	// randomIdentifierSeq makes identifiers unique within a process.
	randomIdentifierSeq atomic.Uint64
	// randomIdentifierProc makes identifiers unique across test processes
	// (go test runs each package as its own process against the same server).
	randomIdentifierProc = newProcessID()
)

func newProcessID() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(fmt.Sprintf("test: reading random bytes: %v", err))
	}
	return hex.EncodeToString(b[:])
}

// RandomIdentifier returns a table/slot/publication-safe identifier derived
// from the test name. The result is always lowercase, consists only of
// [a-z0-9_] (valid as an unquoted Postgres identifier) and is at most 63 bytes.
//
// Uniqueness comes from the suffix "_<process id>_<counter>", where the
// process id is random per process and the counter is atomic, so results are
// unique within and across test processes. The test-name part is sanitized and
// truncated to whatever room the suffix leaves, so a long test name can never
// push the unique suffix past Postgres' 63-byte limit (where it would be
// silently cut off).
func RandomIdentifier(t *testing.T) string {
	const prefix = "conduit_"
	suffix := fmt.Sprintf("_%s_%d", randomIdentifierProc, randomIdentifierSeq.Add(1))

	name := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		return '_'
	}, strings.ToLower(t.Name()))

	if room := maxIdentifierLen - len(prefix) - len(suffix); len(name) > room {
		name = name[:room]
	}
	return prefix + name + suffix
}

func IsPgError(is *is.I, err error, wantCode string) {
	is.True(err != nil)
	var pgerr *pgconn.PgError
	ok := errors.As(err, &pgerr)
	is.True(ok) // expected err to be a *pgconn.PgError
	is.Equal(pgerr.Code, wantCode)
}

func Context(t *testing.T) context.Context {
	ctx := context.Background()
	if testing.Short() || !testing.Verbose() {
		return ctx
	}

	writer := zerolog.NewTestWriter(t)
	logger := zerolog.New(writer).Level(zerolog.InfoLevel)
	return logger.WithContext(ctx)
}
