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
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// readUntilKeyError reads s until ReadN returns an error that is not a retry and
// returns it with the records read before it.
func readUntilKeyError(ctx context.Context, t *testing.T, s sdk.Source) ([]opencdc.Record, error) {
	t.Helper()
	var got []opencdc.Record
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		recs, err := s.ReadN(rctx, 10)
		cancel()
		got = append(got, recs...)
		if err != nil && !errors.Is(err, sdk.ErrBackoffRetry) && !errors.Is(err, context.DeadlineExceeded) {
			return got, err
		}
	}
	t.Fatalf("no error after 30s, read %d records", len(got))
	return nil, nil
}

func ckExecf(ctx context.Context, t *testing.T, conn test.Querier, format string, args ...any) {
	t.Helper()
	if _, err := conn.Exec(ctx, fmt.Sprintf(format, args...)); err != nil {
		t.Fatalf("%s: %v", format, err)
	}
}

func hasCode(err error, code string) bool {
	return err != nil && strings.Contains(err.Error(), code+": ")
}

// keyOrderRows returns the rows of the key-order table in primary key order
// (m, z, a). Several values of each column per value of the others, extremes
// included, and a few combinations absent, so a bound built in the wrong
// column order is a visible gap.
func keyOrderRows() [][3]int64 {
	var rows [][3]int64
	i := 0
	for _, m := range []int64{-5, 0, 3} {
		for _, z := range []int64{-32768, -1, 7, 32767} {
			for _, a := range []int64{-9223372036854775808, 0, 9223372036854775807} {
				if i++; i%5 == 0 {
					continue
				}
				rows = append(rows, [3]int64{m, z, a})
			}
		}
	}
	return rows
}

// setupKeyOrderTable: columns declared (z, a, m), primary key (m, z, a). The
// attnum order (z, a, m), the column-name order (a, m, z) and the key order
// (m, z, a) all differ, so code that builds a position or a bound in any of
// the other two orders reads the wrong rows.
func setupKeyOrderTable(ctx context.Context, t *testing.T, conn test.Querier) (string, [][3]int64) {
	t.Helper()
	table := test.RandomIdentifier(t)
	ckExecf(ctx, t, conn, "CREATE TABLE %s (z smallint NOT NULL, a bigint NOT NULL, m int NOT NULL, v text, PRIMARY KEY (m, z, a))", table)
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
	rows := keyOrderRows()
	for i := len(rows) - 1; i >= 0; i-- { // inserted backwards: the heap order is not the key order
		ckExecf(ctx, t, conn, "INSERT INTO %s (z, a, m, v) VALUES (%d, %d, %d, 'x')", table, rows[i][1], rows[i][2], rows[i][0])
	}
	return table, rows
}

func triple(t *testing.T, r opencdc.Record) [3]int64 {
	t.Helper()
	k, ok := r.Key.(opencdc.StructuredData)
	if !ok || len(k) != 3 {
		t.Fatalf("key is %T %v, want a structured key of three columns", r.Key, r.Key)
	}
	return [3]int64{toInt64(t, k["m"]), toInt64(t, k["z"]), toInt64(t, k["a"])}
}

// TestSource_CompositeKey_KeyOrderTable reads a table whose key order, name
// order and attnum order differ, and resumes from many positions: the rows
// delivered are exactly SELECT m, z, a ORDER BY m, z, a, from the position on.
func TestSource_CompositeKey_KeyOrderTable(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	t.Run("snapshot order and positions", func(t *testing.T) {
		is := is.New(t)
		table, rows := setupKeyOrderTable(ctx, t, conn)
		var want [][3]int64
		q, err := conn.Query(ctx, fmt.Sprintf("SELECT m, z, a FROM %s ORDER BY m, z, a", table))
		is.NoErr(err)
		for q.Next() {
			var m int32
			var z int16
			var a int64
			is.NoErr(q.Scan(&m, &z, &a))
			want = append(want, [3]int64{int64(m), int64(z), a})
		}
		q.Close()
		is.Equal(want, rows)

		s, err := compositeSource(ctx, t, nil, table, nil)
		is.NoErr(err)
		recs := readNThroughMiddleware(ctx, t, s, len(rows))
		for i, r := range recs {
			is.Equal(triple(t, r), rows[i])
			p, err := position.ParseSDKPosition(r.Position)
			is.NoErr(err)
			is.Equal(p.KeyColumns[table], []string{"m", "z", "a"}) // key order
			is.Equal(p.CompositeSnapshots[table].LastRead, []int64{rows[i][0], rows[i][1], rows[i][2]})
		}
	})

	for _, k := range []int{1, 2, 3, 4, 5, 9, 14, 20} {
		t.Run(fmt.Sprintf("resume after %d", k), func(t *testing.T) {
			is := is.New(t)
			table, rows := setupKeyOrderTable(ctx, t, conn)
			if k >= len(rows) {
				t.Skip()
			}
			first, err := compositeSource(ctx, t, nil, table, nil)
			is.NoErr(err)
			recs := readNThroughMiddleware(ctx, t, first, k)
			pos := recs[k-1].Position
			is.NoErr(first.Teardown(ctx)) // the crash

			second, err := compositeSource(ctx, t, nil, table, pos)
			is.NoErr(err)
			rest := readNThroughMiddleware(ctx, t, second, len(rows)-k)
			for i, r := range rest {
				is.Equal(triple(t, r), rows[k+i])
			}
		})
	}
}

// singleTable creates (id bigint PRIMARY KEY, ver int NOT NULL, v text).
func singleTable(ctx context.Context, t *testing.T, conn test.Querier, identity string) string {
	t.Helper()
	table := test.RandomIdentifier(t)
	ckExecf(ctx, t, conn, "CREATE TABLE %s (id bigint PRIMARY KEY, ver int NOT NULL DEFAULT 0, v text)", table)
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
	if identity == "full" {
		ckExecf(ctx, t, conn, "ALTER TABLE %s REPLICA IDENTITY FULL", table)
	}
	return table
}

// TestSource_SingleColumnKey_PrimaryKeyChanged: a single-column table is
// stamped with its key columns and primary key constraint, and refused or
// halted when the key changes, including a change that is reverted.
func TestSource_SingleColumnKey_PrimaryKeyChanged(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	toComposite := "ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (id, ver)"
	backToSingle := "ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (id)"
	readdSame := "ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (id)"

	for _, identity := range []string{"default", "full"} {
		// (a) and (b) and (c), while the pipeline runs: the source halts
		// before a record under the new shape is emitted.
		for _, tc := range []struct {
			name string
			ddl  []string
		}{
			{"(a) id becomes (id, ver)", []string{toComposite}},
			{"(b) single to composite and back", []string{toComposite, backToSingle}},
			{"(c) dropped and added again with the same column", []string{readdSame}},
		} {
			t.Run(identity+"/running/"+tc.name, func(t *testing.T) {
				is := is.New(t)
				table := singleTable(ctx, t, conn, identity)
				s, err := compositeSource(ctx, t, map[string]string{"snapshotMode": "never"}, table, nil)
				is.NoErr(err)
				for _, q := range tc.ddl {
					ckExecf(ctx, t, conn, q, table, pkeyName(ctx, t, conn, table))
				}
				ckExecf(ctx, t, conn, "INSERT INTO %s (id, ver, v) VALUES (1, 2, 'x')", table)
				recs, err := readUntilKeyError(ctx, t, s)
				is.True(hasCode(err, logrepl.ErrorCodePrimaryKeyChanged))
				is.Equal(len(recs), 0) // nothing under the new shape was emitted
			})
		}

		// (b) and (c) while the pipeline is stopped: refused at Open.
		for _, tc := range []struct {
			name string
			ddl  []string
		}{
			{"(a) id becomes (id, ver)", []string{toComposite}},
			{"(b) single to composite and back", []string{toComposite, backToSingle}},
			{"(c) dropped and added again with the same column", []string{readdSame}},
		} {
			t.Run(identity+"/stopped/"+tc.name, func(t *testing.T) {
				is := is.New(t)
				table := singleTable(ctx, t, conn, identity)
				first, err := compositeSource(ctx, t, map[string]string{"snapshotMode": "never"}, table, nil)
				is.NoErr(err)
				ckExecf(ctx, t, conn, "INSERT INTO %s (id, v) VALUES (1, 'x')", table)
				recs := readNThroughMiddleware(ctx, t, first, 1)
				pos := recs[0].Position
				is.NoErr(first.Teardown(ctx))

				for _, q := range tc.ddl {
					ckExecf(ctx, t, conn, q, table, pkeyName(ctx, t, conn, table))
				}
				_, err = compositeSource(ctx, t, map[string]string{"snapshotMode": "never"}, table, pos)
				is.True(hasCode(err, logrepl.ErrorCodePrimaryKeyChanged))
			})
		}
	}
}

// TestSource_CompositeKey_PrimaryKeyChangedAndReverted: a primary key changed
// and changed back leaves the same columns and a new constraint OID, and no
// replica identity flag shows it under USING INDEX or FULL. The catalog
// re-read compares the OID.
func TestSource_CompositeKey_PrimaryKeyChangedAndReverted(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	setup := func(t *testing.T, identity string) string {
		table := test.RandomIdentifier(t)
		ckExecf(ctx, t, conn, "CREATE TABLE %s (a int, b int, c int NOT NULL, d text, PRIMARY KEY (a, b))", table)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
		switch identity {
		case "full":
			ckExecf(ctx, t, conn, "ALTER TABLE %s REPLICA IDENTITY FULL", table)
		case "index":
			// An index that covers the primary key before and after the change.
			ckExecf(ctx, t, conn, "CREATE UNIQUE INDEX ux_%[1]s ON %[1]s (a, b, c)", table)
			ckExecf(ctx, t, conn, "ALTER TABLE %[1]s REPLICA IDENTITY USING INDEX ux_%[1]s", table)
		}
		return table
	}
	changeAndRevert := func(t *testing.T, table string) {
		ckExecf(ctx, t, conn, "ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (a, c)", table, pkeyName(ctx, t, conn, table))
		ckExecf(ctx, t, conn, "ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (a, b)", table, pkeyName(ctx, t, conn, table))
	}
	never := map[string]string{"snapshotMode": "never"}

	for _, identity := range []string{"default", "index", "full"} {
		t.Run(identity+"/running", func(t *testing.T) {
			is := is.New(t)
			table := setup(t, identity)
			s, err := compositeSource(ctx, t, never, table, nil)
			is.NoErr(err)
			changeAndRevert(t, table)
			ckExecf(ctx, t, conn, "INSERT INTO %s (a, b, c) VALUES (1, 2, 3)", table)
			recs, err := readUntilKeyError(ctx, t, s)
			is.True(hasCode(err, logrepl.ErrorCodePrimaryKeyChanged))
			is.Equal(len(recs), 0)
		})

		t.Run(identity+"/stopped", func(t *testing.T) {
			is := is.New(t)
			table := setup(t, identity)
			first, err := compositeSource(ctx, t, never, table, nil)
			is.NoErr(err)
			ckExecf(ctx, t, conn, "INSERT INTO %s (a, b, c) VALUES (1, 2, 3)", table)
			pos := readNThroughMiddleware(ctx, t, first, 1)[0].Position
			is.NoErr(first.Teardown(ctx))

			changeAndRevert(t, table)
			_, err = compositeSource(ctx, t, never, table, pos)
			is.True(hasCode(err, logrepl.ErrorCodePrimaryKeyChanged))
		})

		// A REINDEX CONCURRENTLY keeps the constraint: no halt, no refusal.
		t.Run(identity+"/reindex does not halt", func(t *testing.T) {
			is := is.New(t)
			table := setup(t, identity)
			s, err := compositeSource(ctx, t, never, table, nil)
			is.NoErr(err)
			ckExecf(ctx, t, conn, "INSERT INTO %s (a, b, c) VALUES (1, 2, 3)", table)
			pos := readNThroughMiddleware(ctx, t, s, 1)[0].Position
			ckExecf(ctx, t, conn, "REINDEX INDEX CONCURRENTLY %s", pkeyName(ctx, t, conn, table))
			ckExecf(ctx, t, conn, "ALTER TABLE %s ADD COLUMN e int", table) // a Relation message is sent again
			ckExecf(ctx, t, conn, "INSERT INTO %s (a, b, c) VALUES (4, 5, 6)", table)
			readNThroughMiddleware(ctx, t, s, 1)
			is.NoErr(s.Teardown(ctx))
			_, err = compositeSource(ctx, t, never, table, pos)
			is.NoErr(err)
		})
	}
}

// TestSource_CompositeKey_UnstampedAndRollForward: positions written by
// v0.26.0 (version 6, no key columns) and by N+1 after a v0.26.0 rewrite.
func TestSource_CompositeKey_UnstampedAndRollForward(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	never := map[string]string{"snapshotMode": "never"}

	// asV6 is the position as v0.26.0 writes it: the new fields are unknown to it.
	asV6 := func(t *testing.T, pos opencdc.Position) opencdc.Position {
		var m map[string]json.RawMessage
		if err := json.Unmarshal(pos, &m); err != nil {
			t.Fatal(err)
		}
		delete(m, "key_columns")
		delete(m, "pk_constraints")
		delete(m, "composite_snapshots")
		m["version"] = json.RawMessage("6")
		out, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	t.Run("single-column table on a v6 position resumes and is stamped", func(t *testing.T) {
		is := is.New(t)
		table := singleTable(ctx, t, conn, "default")
		first, err := compositeSource(ctx, t, never, table, nil)
		is.NoErr(err)
		ckExecf(ctx, t, conn, "INSERT INTO %s (id) VALUES (1)", table)
		pos := asV6(t, readNThroughMiddleware(ctx, t, first, 1)[0].Position)
		is.NoErr(first.Teardown(ctx))

		second, err := compositeSource(ctx, t, never, table, pos)
		is.NoErr(err)
		ckExecf(ctx, t, conn, "INSERT INTO %s (id) VALUES (2)", table)
		rec := readNThroughMiddleware(ctx, t, second, 1)[0]
		p, err := position.ParseSDKPosition(rec.Position)
		is.NoErr(err)
		is.Equal(p.KeyColumns[table], []string{"id"})
		is.True(p.PKConstraints[table] != 0)
	})

	t.Run("single to composite on a v6 position is refused", func(t *testing.T) {
		is := is.New(t)
		table := singleTable(ctx, t, conn, "default")
		first, err := compositeSource(ctx, t, never, table, nil)
		is.NoErr(err)
		ckExecf(ctx, t, conn, "INSERT INTO %s (id) VALUES (1)", table)
		pos := asV6(t, readNThroughMiddleware(ctx, t, first, 1)[0].Position)
		is.NoErr(first.Teardown(ctx))

		ckExecf(ctx, t, conn, "ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (id, ver)", table, pkeyName(ctx, t, conn, table))
		_, err = compositeSource(ctx, t, never, table, pos)
		is.True(hasCode(err, logrepl.ErrorCodePrimaryKeyChanged))
		is.True(strings.Contains(err.Error(), "does NOT re-snapshot")) // the remedy says what it means
	})

	t.Run("single to composite on a v7 position is refused", func(t *testing.T) {
		is := is.New(t)
		table := singleTable(ctx, t, conn, "default")
		first, err := compositeSource(ctx, t, never, table, nil)
		is.NoErr(err)
		ckExecf(ctx, t, conn, "INSERT INTO %s (id) VALUES (1)", table)
		pos := readNThroughMiddleware(ctx, t, first, 1)[0].Position
		is.NoErr(first.Teardown(ctx))

		ckExecf(ctx, t, conn, "ALTER TABLE %[1]s DROP CONSTRAINT %[2]s, ADD PRIMARY KEY (id, ver)", table, pkeyName(ctx, t, conn, table))
		_, err = compositeSource(ctx, t, never, table, pos)
		is.True(hasCode(err, logrepl.ErrorCodePrimaryKeyChanged))
	})

	t.Run("composite table: N+1, v0.26.0, N+1", func(t *testing.T) {
		is := is.New(t)
		table := setupCompositeTable(ctx, t, conn, nil)
		first, err := compositeSource(ctx, t, never, table, nil)
		is.NoErr(err)
		ckExecf(ctx, t, conn, "INSERT INTO %s (a, b, v) VALUES (1, 2, 'x')", table)
		pos := readNThroughMiddleware(ctx, t, first, 1)[0].Position
		is.NoErr(first.Teardown(ctx))

		// v0.26.0 refuses to start with this table, so the operator removes it
		// for a start there; its rewritten position has no key columns.
		rolledBack := asV6(t, pos)
		_, err = compositeSource(ctx, t, never, table, rolledBack)
		is.True(hasCode(err, logrepl.ErrorCodePrimaryKeyChanged)) // refused once, never silent
		is.True(strings.Contains(err.Error(), "remove it from"))
	})
}

var lsnInError = regexp.MustCompile(`pg_replication_slot_advance\('[^']*', '([0-9A-F]+/[0-9A-F]+)'\)`)

// TestSource_CompositeKey_KeyChangeFailsClosed: an update that changes a key
// column of a composite table stops the source, one that leaves the key alone
// does not (under every replica identity), and the runbook in the error moves
// the slot past the transaction and the source resumes: no slot-identity
// refusal and no WAL-gap refusal.
func TestSource_CompositeKey_KeyChangeFailsClosed(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	admin := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	never := map[string]string{"snapshotMode": "never", "logrepl.withAvroSchema": "false"}

	setup := func(t *testing.T, identity string) string {
		table := test.RandomIdentifier(t)
		ckExecf(ctx, t, conn, "CREATE TABLE %s (a int, b int, c int NOT NULL, PRIMARY KEY (a, b))", table)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
		switch identity {
		case "full":
			ckExecf(ctx, t, conn, "ALTER TABLE %s REPLICA IDENTITY FULL", table)
		case "index":
			ckExecf(ctx, t, conn, "CREATE UNIQUE INDEX ux_%[1]s ON %[1]s (a, b, c)", table)
			ckExecf(ctx, t, conn, "ALTER TABLE %[1]s REPLICA IDENTITY USING INDEX ux_%[1]s", table)
		}
		return table
	}

	for _, identity := range []string{"default", "index", "full"} {
		t.Run(identity+"/non-key update is delivered", func(t *testing.T) {
			is := is.New(t)
			table := setup(t, identity)
			s, err := compositeSource(ctx, t, never, table, nil)
			is.NoErr(err)
			ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, 2, 3)", table)
			ckExecf(ctx, t, conn, "UPDATE %s SET c = 4 WHERE a = 1 AND b = 2", table) // K tuple under USING INDEX, O under FULL
			ckExecf(ctx, t, conn, "UPDATE %s SET b = b WHERE a = 1", table)           // the key is set to itself
			recs := readNThroughMiddleware(ctx, t, s, 3)
			is.Equal(recs[1].Operation, opencdc.OperationUpdate)
			is.Equal(recs[2].Operation, opencdc.OperationUpdate)
		})

		t.Run(identity+"/key update carries its old key", func(t *testing.T) {
			is := is.New(t)
			table := setup(t, identity)
			s, err := compositeSource(ctx, t, never, table, nil)
			is.NoErr(err)
			ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, 2, 3)", table)
			ckExecf(ctx, t, conn, "UPDATE %s SET a = 9 WHERE a = 1 AND b = 2", table) // a key column changes
			recs := readNThroughMiddleware(ctx, t, s, 2)
			is.Equal(recs[1].Operation, opencdc.OperationUpdate)
			is.Equal(recs[1].Metadata[types.MetadataOldKey], `{"a":"1","b":"2"}`)
			is.Equal(len(recs[1].Key.(opencdc.StructuredData)), 2)
			_, has := recs[0].Metadata[types.MetadataOldKey]
			is.True(!has)
		})
	}

	// A key whose old value cannot be carried exactly stops the source, and the
	// runbook in the error moves the slot past the transaction.
	t.Run("old key whose type is not carried (timestamptz): stops, and the runbook resumes", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		ckExecf(ctx, t, conn, "CREATE TABLE %s (a int, k timestamptz, c int, PRIMARY KEY (a, k))", table)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
		s, err := compositeSource(ctx, t, never, table, nil)
		is.NoErr(err)
		ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, '2020-01-01 00:00:00+00', 3)", table)
		pos := readNThroughMiddleware(ctx, t, s, 1)[0].Position
		ckExecf(ctx, t, conn, "UPDATE %s SET k = '2020-01-02 00:00:00+00' WHERE a = 1", table)

		recs, err := readUntilKeyError(ctx, t, s)
		is.Equal(len(recs), 0)
		is.True(hasCode(err, logrepl.ErrorCodeKeyChangeUnsupported))
		m := lsnInError.FindStringSubmatch(err.Error())
		is.True(m != nil) // the error carries the LSN to advance to
		is.True(strings.Contains(err.Error(), "WAL LSN "))
		is.NoErr(s.Teardown(ctx))

		// The runbook: stop the pipeline, apply the change downstream (here: nothing
		// to do), advance the slot past the transaction.
		slot := "s_" + table
		if len(slot) > 63 {
			slot = slot[:63]
		}
		ckExecf(ctx, t, admin, "SELECT pg_replication_slot_advance('%s', '%s')", slot, m[1])
		ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (5, '2020-02-01 00:00:00+00', 7)", table)
		// The advance moved the slot past the saved position, so the connector
		// refuses it once, as the README step 6 of the runbook says. Skipping the
		// transaction is the operator's decision, and logrepl.allowWALGap is how
		// it is accepted.
		_, err = compositeSource(ctx, t, never, table, pos)
		is.True(hasCode(err, "postgres.source.slot_replaced"))
		withGap := map[string]string{"snapshotMode": "never", "logrepl.withAvroSchema": "false", "logrepl.allowWALGap": "true"}
		s2, err := compositeSource(ctx, t, withGap, table, pos)
		is.NoErr(err)
		rec := readNThroughMiddleware(ctx, t, s2, 1)[0]
		is.Equal(rec.Operation, opencdc.OperationCreate)
	})
}

// TestSource_KeyChange_ReachesTheDestination is the #386 repro, from a Postgres
// source to a Postgres destination: source ids 3, 4 and 5, then 5 becomes 20;
// the destination must end with exactly 3, 4 and 20. Single-column and composite
// keys, with and without Avro.
func TestSource_KeyChange_ReachesTheDestination(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	for _, tc := range []struct {
		name, ddl, rows, change, cols string
		want                          []string
	}{
		{"single", "CREATE TABLE %s (id int PRIMARY KEY, v text)", "(3, 'a'), (4, 'b'), (5, 'c')", "UPDATE %s SET id = 20 WHERE id = 5", "id", []string{"3", "4", "20"}},
		{"composite", "CREATE TABLE %s (a int, b int, v text, PRIMARY KEY (a, b))", "(1, 3, 'a'), (1, 4, 'b'), (1, 5, 'c')", "UPDATE %s SET b = 20 WHERE b = 5", "a, b", []string{"1,3", "1,4", "1,20"}},
	} {
		for _, withAvro := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/avro=%v", tc.name, withAvro), func(t *testing.T) {
				is := is.New(t)
				src, dst := test.RandomIdentifier(t), test.RandomIdentifier(t)
				ckExecf(ctx, t, conn, tc.ddl, src)
				ckExecf(ctx, t, conn, tc.ddl, dst)
				t.Cleanup(func() {
					_, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+src)
					_, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+dst)
				})
				ckExecf(ctx, t, conn, "INSERT INTO %s VALUES "+tc.rows, src)

				s, err := compositeSource(ctx, t, map[string]string{"logrepl.withAvroSchema": fmt.Sprint(withAvro)}, src, nil)
				is.NoErr(err)
				d := newKeyDestination(ctx, t, dst)

				snap := readNThroughMiddleware(ctx, t, s, 3)
				ackAll(ctx, t, s, snap)
				ckExecf(ctx, t, conn, tc.change, src)
				upd := readNThroughMiddleware(ctx, t, s, 1)
				is.Equal(upd[0].Operation, opencdc.OperationUpdate)

				// The destination table is named by the template, so the records are
				// written to dst whatever collection they name.
				_, err = d.Write(ctx, append(snap, upd...))
				is.NoErr(err)
				is.Equal(dstRows(ctx, t, conn, dst, tc.cols), tc.want)
			})
		}
	}
}
