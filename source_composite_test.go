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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/source/snapshot"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// The tests in this file cover composite primary keys in the default mode
// (docs/design-documents/20261216-composite-primary-keys.md). They run against
// the compose Postgres and drive NewSource(), so every record goes through the
// SDK middleware.

// compositeSource opens a source on tables. The slot and publication are
// named after the first table and dropped on cleanup.
func compositeSource(ctx context.Context, t *testing.T, cfg map[string]string, tables string, pos opencdc.Position) (sdk.Source, error) {
	t.Helper()
	first := strings.Split(tables, ",")[0]
	slot, pub := "s_"+first, "p_"+first
	if len(slot) > 63 {
		slot, pub = slot[:63], pub[:63]
	}
	c := map[string]string{
		"url":                     test.RepmgrConnString,
		"tables":                  tables,
		"snapshotMode":            "initial",
		"cdcMode":                 "logrepl",
		"logrepl.slotName":        slot,
		"logrepl.publicationName": pub,
		"logrepl.withAvroSchema":  "false",
		"snapshot.fetchSize":      "4",
	}
	for k, v := range cfg {
		c[k] = v
	}
	s := NewSource()
	if err := sdk.Util.ParseConfig(ctx, c, s.Config(), Connector.NewSpecification().SourceParams); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = s.Teardown(context.Background())
		_ = logrepl.Cleanup(context.Background(), logrepl.CleanupConfig{URL: test.RepmgrConnString, SlotName: slot, PublicationName: pub})
	})
	return s, s.Open(ctx, pos)
}

// compositeRows is the content of the join table the snapshot tests read:
// a table keyed (b, a), declared with a before b so that attnum order and key
// order differ, holding negative values, zero and the int64 and int16 extremes.
func compositeRows() [][2]int64 {
	var rows [][2]int64
	for _, b := range []int64{-9223372036854775808, -5, 0, 3, 9223372036854775807} {
		for _, a := range []int64{-32768, -1, 0, 7, 32767} {
			rows = append(rows, [2]int64{b, a})
		}
	}
	return rows // already ascending by (b, a)
}

func setupCompositeTable(ctx context.Context, t *testing.T, conn test.Querier, rows [][2]int64) string {
	t.Helper()
	is := is.New(t)
	table := test.RandomIdentifier(t)
	_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (a smallint NOT NULL, b bigint NOT NULL, v text NOT NULL, PRIMARY KEY (b, a))`, table))
	is.NoErr(err)
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf(`DROP TABLE IF EXISTS %s`, table)) })
	for _, r := range rows {
		_, err := conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (a, b, v) VALUES ($1, $2, 'x')`, table), r[1], r[0])
		is.NoErr(err)
	}
	return table
}

// keyPair reads the (b, a) of a composite record's key.
func keyPair(t *testing.T, r opencdc.Record) [2]int64 {
	t.Helper()
	k, ok := r.Key.(opencdc.StructuredData)
	if !ok || len(k) != 2 {
		t.Fatalf("key is %T %v, want a structured key of two columns", r.Key, r.Key)
	}
	return [2]int64{toInt64(t, k["b"]), toInt64(t, k["a"])}
}

func toInt64(t *testing.T, v any) int64 {
	t.Helper()
	switch n := v.(type) {
	case int16:
		return int64(n)
	case int32:
		return int64(n)
	case int64:
		return n
	}
	t.Fatalf("key value %v is %T, not an integer", v, v)
	return 0
}

func ackAll(ctx context.Context, t *testing.T, s sdk.Source, recs []opencdc.Record) {
	t.Helper()
	for _, r := range recs {
		if err := s.Ack(ctx, r.Position); err != nil {
			t.Fatal(err)
		}
	}
}

// pkeyName returns the name of the table's primary key constraint (a long
// table name truncates it).
func pkeyName(ctx context.Context, t *testing.T, conn test.Querier, table string) string {
	t.Helper()
	var n string
	row := conn.QueryRow(ctx, `SELECT conname FROM pg_constraint WHERE conrelid = $1::regclass AND contype = 'p'`, table)
	if err := row.Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestSource_CompositeKey_Snapshot(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	rows := compositeRows()
	table := setupCompositeTable(ctx, t, conn, rows)

	s, err := compositeSource(ctx, t, nil, table, nil)
	is.NoErr(err)

	recs := readNThroughMiddleware(ctx, t, s, len(rows))
	ackAll(ctx, t, s, recs) // the snapshot hands over to CDC once every record is acked
	for i, r := range recs {
		is.Equal(r.Operation, opencdc.OperationSnapshot)
		is.Equal(keyPair(t, r), rows[i]) // ascending (b, a), every row once
		p, err := position.ParseSDKPosition(r.Position)
		is.NoErr(err)
		is.Equal(p.Version, position.CurrentPositionVersion)
		is.Equal(p.KeyColumns, map[string][]string{table: {"b", "a"}}) // key order, not attnum order
		is.Equal(p.CompositeSnapshots[table].LastRead, []int64{rows[i][0], rows[i][1]})
		is.Equal(len(p.Snapshots), 0) // never in the integer entries
	}

	// The snapshot hands over to CDC, and CDC positions carry the key columns.
	_, err = conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (a, b, v) VALUES (1, 1, 'cdc')`, table))
	is.NoErr(err)
	cdc := readNThroughMiddleware(ctx, t, s, 1)
	is.Equal(cdc[0].Operation, opencdc.OperationCreate)
	is.Equal(keyPair(t, cdc[0]), [2]int64{1, 1})
	p, err := position.ParseSDKPosition(cdc[0].Position)
	is.NoErr(err)
	is.Equal(p.Type, position.TypeCDC)
	is.Equal(p.KeyColumns, map[string][]string{table: {"b", "a"}})
	is.Equal(len(p.CompositeSnapshots), 0)
}

// TestSource_CompositeKey_SnapshotResumeAfterCrash resumes a snapshot from the
// position of every k-th record, as a crash that lost everything after it
// would, and requires the rows after k, each at least once, none missed
// (invariants 2 and 3).
func TestSource_CompositeKey_SnapshotResumeAfterCrash(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	rows := compositeRows()

	for _, k := range []int{1, 4, 5, 12, len(rows) - 1, len(rows)} {
		t.Run(fmt.Sprintf("after_%d", k), func(t *testing.T) {
			is := is.New(t)
			table := setupCompositeTable(ctx, t, conn, rows)

			first, err := compositeSource(ctx, t, nil, table, nil)
			is.NoErr(err)
			recs := readNThroughMiddleware(ctx, t, first, k)
			pos := recs[k-1].Position
			is.NoErr(first.Teardown(ctx)) // the crash: nothing after record k was acked

			second, err := compositeSource(ctx, t, nil, table, pos)
			is.NoErr(err)
			if k == len(rows) {
				// Everything was read: the resumed snapshot has nothing left.
				return
			}
			rest := readNThroughMiddleware(ctx, t, second, len(rows)-k)
			for i, r := range rest {
				is.Equal(keyPair(t, r), rows[k+i]) // no gap and no repeat
				is.Equal(r.Metadata[snapshot.MetadataSnapshotResumed], "true")
			}
		})
	}
}

func TestSource_CompositeKey_SnapshotEmptyTable(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	table := setupCompositeTable(ctx, t, conn, nil)

	s, err := compositeSource(ctx, t, nil, table, nil)
	is.NoErr(err)
	_, err = conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (a, b, v) VALUES (2, 3, 'cdc')`, table))
	is.NoErr(err)
	recs := readNThroughMiddleware(ctx, t, s, 1)
	is.Equal(recs[0].Operation, opencdc.OperationCreate)
	is.Equal(keyPair(t, recs[0]), [2]int64{3, 2})
}

func TestSource_CompositeKey_RefusedOrAccepted(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	t.Run("non-integer member: refused when a snapshot would run", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (a int, tenant uuid, PRIMARY KEY (tenant, a))`, table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf(`DROP TABLE %s`, table)) })

		_, err = compositeSource(ctx, t, nil, table, nil)
		is.True(err != nil)
		is.True(strings.Contains(err.Error(), snapshot.ErrorCodeCompositeKeyTypeUnsupported+": "))
		is.True(strings.Contains(err.Error(), "snapshotMode"))
	})

	t.Run("non-integer member: CDC only works", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (a int, tenant uuid, PRIMARY KEY (tenant, a))`, table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf(`DROP TABLE %s`, table)) })

		s, err := compositeSource(ctx, t, map[string]string{"snapshotMode": "never"}, table, nil)
		is.NoErr(err)
		_, err = conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s VALUES (1, '11111111-1111-1111-1111-111111111111')`, table))
		is.NoErr(err)
		recs := readNThroughMiddleware(ctx, t, s, 1)
		k, _ := recs[0].Key.(opencdc.StructuredData)
		is.Equal(len(k), 2)
	})

	t.Run("identity index on part of the key refused", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		for _, q := range []string{
			`CREATE TABLE %[1]s (a int, b int, c int NOT NULL, PRIMARY KEY (a, b))`,
			`CREATE UNIQUE INDEX ux_%[1]s_c ON %[1]s (c, a)`,
			`ALTER TABLE %[1]s REPLICA IDENTITY USING INDEX ux_%[1]s_c`,
		} {
			_, err := conn.Exec(ctx, fmt.Sprintf(q, table))
			is.NoErr(err)
		}
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf(`DROP TABLE %s`, table)) })
		_, err := compositeSource(ctx, t, map[string]string{"snapshotMode": "never"}, table, nil)
		is.True(err != nil)
		is.True(strings.HasPrefix(err.Error(), logrepl.ErrorCodeReplicaIdentityExcludesKey+": "))
	})

	t.Run("primary key with INCLUDE column is a single-column key", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (id int, c int, PRIMARY KEY (id) INCLUDE (c))`, table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf(`DROP TABLE %s`, table)) })
		_, err = conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s VALUES (1, 2)`, table))
		is.NoErr(err)
		s, err := compositeSource(ctx, t, nil, table, nil)
		is.NoErr(err)
		recs := readNThroughMiddleware(ctx, t, s, 1)
		is.Equal(recs[0].Key, opencdc.StructuredData{"id": int32(1)})
	})
}

func TestSource_CompositeKey_PrimaryKeyChanged(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	for _, tc := range []struct {
		name, ddl string
		rows      [][2]int64
	}{
		// b alone must be unique for the key to be able to drop a.
		{"column dropped from the key", `ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (b)`, [][2]int64{{1, 1}, {2, 2}, {3, 3}, {4, 4}}},
		{"key reordered", `ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (a, b)`, compositeRows()},
		{"column added to the key", `ALTER TABLE %[1]s ADD COLUMN c int NOT NULL DEFAULT 0, DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (b, a, c)`, compositeRows()},
	} {
		t.Run("between runs: "+tc.name, func(t *testing.T) {
			is := is.New(t)
			table := setupCompositeTable(ctx, t, conn, tc.rows)
			first, err := compositeSource(ctx, t, nil, table, nil)
			is.NoErr(err)
			recs := readNThroughMiddleware(ctx, t, first, 3)
			pos := recs[2].Position
			is.NoErr(first.Teardown(ctx))

			_, err = conn.Exec(ctx, fmt.Sprintf(tc.ddl, table, pkeyName(ctx, t, conn, table)))
			is.NoErr(err)
			_, err = compositeSource(ctx, t, nil, table, pos)
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), logrepl.ErrorCodePrimaryKeyChanged+": "))
		})

		t.Run("between runs, in CDC: "+tc.name, func(t *testing.T) {
			is := is.New(t)
			table := setupCompositeTable(ctx, t, conn, nil)
			first, err := compositeSource(ctx, t, nil, table, nil)
			is.NoErr(err)
			_, err = conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (a, b, v) VALUES (1, 2, 'x')`, table))
			is.NoErr(err)
			recs := readNThroughMiddleware(ctx, t, first, 1)
			pos := recs[0].Position
			is.NoErr(first.Teardown(ctx))

			_, err = conn.Exec(ctx, fmt.Sprintf(tc.ddl, table, pkeyName(ctx, t, conn, table)))
			is.NoErr(err)
			_, err = compositeSource(ctx, t, nil, table, pos)
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), logrepl.ErrorCodePrimaryKeyChanged+": "))
		})
	}

	t.Run("while the pipeline runs", func(t *testing.T) {
		is := is.New(t)
		table := setupCompositeTable(ctx, t, conn, nil)
		s, err := compositeSource(ctx, t, map[string]string{"snapshotMode": "never"}, table, nil)
		is.NoErr(err)
		_, err = conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE %[1]s ADD COLUMN c int NOT NULL DEFAULT 0, DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (b, a, c)`, table, pkeyName(ctx, t, conn, table)))
		is.NoErr(err)
		_, err = conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s (a, b, v, c) VALUES (1, 2, 'x', 3)`, table))
		is.NoErr(err)

		var readErr error
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, readErr = s.ReadN(rctx, 1)
			cancel()
			if readErr != nil && !errors.Is(readErr, sdk.ErrBackoffRetry) && !errors.Is(readErr, context.DeadlineExceeded) {
				break
			}
		}
		is.True(readErr != nil)
		is.True(strings.Contains(readErr.Error(), logrepl.ErrorCodePrimaryKeyChanged+": "))
	})
}

// TestSource_CompositeKey_Changes covers insert, updates that leave the key
// alone and delete of a composite table, under every replica identity that carries
// the key, with and without Avro.
func TestSource_CompositeKey_Changes(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	type row = map[string]string
	for _, identity := range []struct {
		name string
		ddl  []string
	}{
		{"default", nil},
		{"full", []string{`ALTER TABLE %[1]s REPLICA IDENTITY FULL`}},
		{"index_with_key", []string{
			`CREATE UNIQUE INDEX ux_%[1]s ON %[1]s (i, b, a)`,
			`ALTER TABLE %[1]s REPLICA IDENTITY USING INDEX ux_%[1]s`,
		}},
	} {
		for _, withAvro := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/avro=%v", identity.name, withAvro), func(t *testing.T) {
				is := is.New(t)
				table := test.RandomIdentifier(t)
				ddl := append([]string{`CREATE TABLE %[1]s (a smallint, b bigint, i int NOT NULL, t text NOT NULL, PRIMARY KEY (b, a))`}, identity.ddl...)
				for _, q := range ddl {
					_, err := conn.Exec(ctx, fmt.Sprintf(q, table))
					is.NoErr(err)
				}
				t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf(`DROP TABLE %s`, table)) })
				s, err := compositeSource(ctx, t, map[string]string{
					"snapshotMode": "never", "logrepl.withAvroSchema": fmt.Sprint(withAvro),
				}, table, nil)
				is.NoErr(err)

				for _, q := range []string{
					`INSERT INTO %[1]s VALUES (1, 2, 10, 'a')`,
					`UPDATE %[1]s SET t = 'b' WHERE b = 2 AND a = 1`,
					`UPDATE %[1]s SET i = 11 WHERE b = 2 AND a = 1`, // another column of the index: a K tuple under USING INDEX, an O tuple under FULL
					`DELETE FROM %[1]s WHERE b = 2 AND a = 1`,
				} {
					_, err := conn.Exec(ctx, fmt.Sprintf(q, table))
					is.NoErr(err)
				}
				recs := readNThroughMiddleware(ctx, t, s, 4)
				is.Equal(recs[0].Operation, opencdc.OperationCreate)
				is.Equal(decodeRow(ctx, t, recs[0], recs[0].Key, true), row{"a": "1", "b": "2"})
				is.Equal(recs[1].Operation, opencdc.OperationUpdate)
				is.Equal(decodeRow(ctx, t, recs[1], recs[1].Key, true), row{"a": "1", "b": "2"})
				is.Equal(recs[2].Operation, opencdc.OperationUpdate)
				is.Equal(decodeRow(ctx, t, recs[2], recs[2].Key, true), row{"a": "1", "b": "2"})
				is.Equal(recs[3].Operation, opencdc.OperationDelete)
				is.Equal(decodeRow(ctx, t, recs[3], recs[3].Key, true), row{"a": "1", "b": "2"})
				if withAvro {
					_, isRaw := recs[3].Key.(opencdc.RawData)
					is.True(isRaw)
				}
			})
		}
	}
}

// TestSource_CompositeKey_MixedWithSingle runs a single-column and a composite
// table in one source: the single-column table's records and positions are
// what they were before composite keys.
func TestSource_CompositeKey_MixedWithSingle(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	comp := setupCompositeTable(ctx, t, conn, [][2]int64{{1, 1}, {1, 2}})
	single := test.RandomIdentifier(t)
	_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (id bigint PRIMARY KEY, v text)`, single))
	is.NoErr(err)
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf(`DROP TABLE %s`, single)) })
	_, err = conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s VALUES (7, 'x'), (8, 'y')`, single))
	is.NoErr(err)

	s, err := compositeSource(ctx, t, nil, comp+","+single, nil)
	is.NoErr(err)
	recs := readNThroughMiddleware(ctx, t, s, 4)
	var singles, comps int
	for _, r := range recs {
		var raw map[string]json.RawMessage
		is.NoErr(json.Unmarshal(r.Position, &raw))
		switch r.Metadata[opencdc.MetadataCollection] {
		case single:
			singles++
			k, _ := r.Key.(opencdc.StructuredData)
			is.Equal(len(k), 1) // exactly today's shape
		case comp:
			comps++
			is.Equal(len(r.Key.(opencdc.StructuredData)), 2)
		}
		_, hasKeys := raw["key_columns"]
		is.True(hasKeys) // the run has a composite table, so every position names it
		p, err := position.ParseSDKPosition(r.Position)
		is.NoErr(err)
		is.Equal(len(p.KeyColumns), 2) // every table is stamped
	}
	is.Equal(singles, 2)
	is.Equal(comps, 2)
}

// TestSource_SingleColumn_PositionStamp: a source of single-column tables
// writes what it wrote before, plus the stamp of each table's key (version 7):
// no composite snapshot field, and the key columns and constraint of the table.
func TestSource_SingleColumn_PositionStamp(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	single := test.RandomIdentifier(t)
	_, err := conn.Exec(ctx, fmt.Sprintf(`CREATE TABLE %s (id bigint PRIMARY KEY, v text)`, single))
	is.NoErr(err)
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf(`DROP TABLE %s`, single)) })
	_, err = conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s VALUES (7, 'x')`, single))
	is.NoErr(err)

	s, err := compositeSource(ctx, t, nil, single, nil)
	is.NoErr(err)
	recs := readNThroughMiddleware(ctx, t, s, 1)
	p, err := position.ParseSDKPosition(recs[0].Position)
	is.NoErr(err)
	is.Equal(p.Version, position.CurrentPositionVersion)
	is.Equal(p.KeyColumns, map[string][]string{single: {"id"}})
	is.True(p.PKConstraints[single] != 0)
	is.Equal(len(p.CompositeSnapshots), 0)
	is.Equal(len(p.Snapshots), 1) // the integer entry, as before
}
