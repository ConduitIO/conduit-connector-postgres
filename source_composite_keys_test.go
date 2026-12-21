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
	"math/rand"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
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

		t.Run(identity+"/key update is a delete of the old key and a create", func(t *testing.T) {
			is := is.New(t)
			table := setup(t, identity)
			s, err := compositeSource(ctx, t, never, table, nil)
			is.NoErr(err)
			ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, 2, 3)", table)
			ckExecf(ctx, t, conn, "UPDATE %s SET a = 9 WHERE a = 1 AND b = 2", table) // a key column changes
			recs := readNThroughMiddleware(ctx, t, s, 3)
			// #553: the old key is the delete's Key, not metadata.
			is.Equal(recs[1].Operation, opencdc.OperationDelete)
			is.Equal(recs[1].Key, opencdc.Data(opencdc.StructuredData{"a": int32(1), "b": int32(2)}))
			is.Equal(recs[2].Operation, opencdc.OperationCreate)
			is.Equal(recs[2].Key, opencdc.Data(opencdc.StructuredData{"a": int32(9), "b": int32(2)}))
			for _, r := range recs {
				_, has := r.Metadata[types.MetadataOldKey]
				is.True(!has)
			}
		})
	}

	// A key whose old value cannot be carried exactly stops the source, and the
	// runbook in the error moves the slot past the transaction.
	t.Run("old key whose type is not carried (float8): stops, and the runbook resumes", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		ckExecf(ctx, t, conn, "CREATE TABLE %s (a int, k float8, c int, PRIMARY KEY (a, k))", table)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
		s, err := compositeSource(ctx, t, never, table, nil)
		is.NoErr(err)
		ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, 1.5, 3)", table)
		pos := readNThroughMiddleware(ctx, t, s, 1)[0].Position
		ckExecf(ctx, t, conn, "UPDATE %s SET k = 2.5 WHERE a = 1", table)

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
		ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (5, 7.5, 7)", table)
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
				upd := readNThroughMiddleware(ctx, t, s, 2)
				// #553: a delete of the old key, then a create of the new one.
				is.Equal(upd[0].Operation, opencdc.OperationDelete)
				is.Equal(upd[1].Operation, opencdc.OperationCreate)

				// The destination table is named by the template, so the records are
				// written to dst whatever collection they name.
				_, err = d.Write(ctx, append(snap, upd...))
				is.NoErr(err)
				is.Equal(dstRows(ctx, t, conn, dst, tc.cols), tc.want)
			})
		}
	}
}

// A DEFERRABLE primary key lets UPDATE t SET id = id + 1 pass through keys that
// are still taken: pgoutput sends 1 to 2 and then 2 to 3, and applying them one
// at a time deletes the row just written under 2. The source stops at the first
// key change instead (the destination had lost a row, [3,row2] for the source's
// [2,row1 3,row2]).
func TestSource_KeyChange_DeferrablePrimaryKeyStops(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	admin := test.ConnectSimple(ctx, t, test.RepmgrConnString)
	_ = admin
	table := test.RandomIdentifier(t)
	ckExecf(ctx, t, conn, "CREATE TABLE %s (id int, v text, PRIMARY KEY (id) DEFERRABLE INITIALLY IMMEDIATE)", table)
	ckExecf(ctx, t, conn, "ALTER TABLE %s REPLICA IDENTITY FULL", table) // DEFAULT refuses updates on a deferrable key
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })

	s, err := compositeSource(ctx, t, map[string]string{"snapshotMode": "never"}, table, nil)
	if err != nil {
		t.Fatal(err)
	}
	ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, 'row1'), (2, 'row2')", table)
	ckExecf(ctx, t, conn, "UPDATE %s SET id = id + 1", table)

	recs, err := readUntilKeyError(ctx, t, s)
	for _, r := range recs { // the inserts may be held back with the batch the stop fails, but nothing of the shift is emitted
		if r.Operation != opencdc.OperationCreate {
			t.Fatalf("record %v before the stop", r.Operation)
		}
	}
	if !hasCode(err, logrepl.ErrorCodeKeyChangeUnsupported) || !strings.Contains(err.Error(), "DEFERRABLE") {
		t.Fatalf("error %v, want key_change_unsupported naming the deferrable key", err)
	}
}

// TestSource_KeyChange_ConvergesToTheSource runs random statements against a
// source table, reads what the source emits and writes it to a destination table
// in random batches, and requires the destination to end with the source's rows
// (SELECT from the source table, not a model of the destination), for single and
// composite keys, key-shifting statements included. The seed is logged;
// CONDUIT_COMPOSITE_SEED reruns one.
func TestSource_KeyChange_ConvergesToTheSource(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	seed := time.Now().UnixNano()
	if v, err := strconv.ParseInt(os.Getenv("CONDUIT_COMPOSITE_SEED"), 10, 64); err == nil {
		seed = v
	}
	t.Logf("seed %d", seed)

	for _, tc := range []struct {
		name, ddl, cols string
		composite       bool
		identity        string
	}{
		{"single/default", "CREATE TABLE %s (a int PRIMARY KEY, b text, v int)", "a, v", false, "default"},
		{"single/full", "CREATE TABLE %s (a int PRIMARY KEY, b text, v int)", "a, v", false, "full"},
		{"composite/default", "CREATE TABLE %s (a int, b text, v int, PRIMARY KEY (a, b))", "a, b, v", true, "default"},
		{"composite/full", "CREATE TABLE %s (a int, b text, v int, PRIMARY KEY (a, b))", "a, b, v", true, "full"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			rng := rand.New(rand.NewSource(seed)) //nolint:gosec // a test seed
			src, dst := test.RandomIdentifier(t), test.RandomIdentifier(t)
			ckExecf(ctx, t, conn, tc.ddl, src)
			ckExecf(ctx, t, conn, tc.ddl, dst)
			if tc.identity == "full" {
				ckExecf(ctx, t, conn, "ALTER TABLE %s REPLICA IDENTITY FULL", src)
			}
			t.Cleanup(func() {
				_, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+src)
				_, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+dst)
			})
			s, err := compositeSource(ctx, t, map[string]string{"snapshotMode": "never"}, src, nil)
			is.NoErr(err)
			d := newKeyDestination(ctx, t, dst)

			keyVals := func() (int, string) { return rng.Intn(6), "xyz"[rng.Intn(3):][:1] }
			insertCols := func(a int, b string) string {
				return fmt.Sprintf("INSERT INTO %s (a, b, v) VALUES (%d, '%s', %d)", src, a, b, rng.Intn(1000))
			}
			for round := 0; round < 12; round++ {
				ckExecf(ctx, t, conn, "DELETE FROM %s", src)
				var stmts []string
				for range 15 {
					a, b := keyVals()
					a2, b2 := keyVals()
					switch rng.Intn(6) {
					case 0, 1:
						stmts = append(stmts, insertCols(a, b))
					case 2:
						stmts = append(stmts, fmt.Sprintf("UPDATE %s SET v = %d WHERE a = %d", src, rng.Intn(1000), a))
					case 3: // a key change of one row
						if tc.composite {
							stmts = append(stmts, fmt.Sprintf("UPDATE %s SET a = %d, b = '%s' WHERE a = %d AND b = '%s'", src, a2, b2, a, b))
						} else {
							stmts = append(stmts, fmt.Sprintf("UPDATE %s SET a = %d WHERE a = %d", src, a2, a))
						}
					case 4: // every key shifted at once (a unique violation fails the statement, as in Postgres)
						stmts = append(stmts, fmt.Sprintf("UPDATE %s SET a = a + 100", src))
					case 5:
						stmts = append(stmts, fmt.Sprintf("DELETE FROM %s WHERE a = %d", src, a))
					}
				}
				for _, q := range stmts {
					if _, err := conn.Exec(ctx, q); err != nil {
						t.Logf("refused: %s: %v", q, err)
					}
				}
				ckExecf(ctx, t, conn, "INSERT INTO %s (a, b, v) VALUES (-1, 'sentinel', 0)", src)

				var recs []opencdc.Record
				for sentinel := false; !sentinel; {
					got := readNThroughMiddleware(ctx, t, s, 1)
					recs = append(recs, got...)
					ackAll(ctx, t, s, got)  // the source holds the next batch until this one is acked
					for _, r := range got { // a read can return many records
						k, _ := r.Key.(opencdc.StructuredData)
						sentinel = sentinel || (r.Operation == opencdc.OperationCreate && fmt.Sprint(k["a"]) == "-1")
					}
				}
				for rest := recs; len(rest) > 0; {
					n := 1 + rng.Intn(len(rest))
					_, err := d.Write(ctx, rest[:n])
					is.NoErr(err)
					rest = rest[n:]
				}
				want := dstRows(ctx, t, conn, src, tc.cols)
				got := dstRows(ctx, t, conn, dst, tc.cols)
				if !slices.Equal(got, want) {
					t.Fatalf("round %d (seed %d): destination %v, source %v\nstatements: %v", round, seed, got, want, stmts)
				}
			}
		})
	}
}

// TestSource_KeyChange_HostileSessionSettings: the old key of a date, time,
// timestamp, timestamptz, timetz or interval key travels as text, and the
// destination parses it under its own session. Both sides run with settings that
// do not parse each other's text unpinned (DateStyle SQL/DMY, IntervalStyle
// sql_standard, a time zone away from UTC): the source pins the replication
// session, and the text it sends is the canonical form, which any session reads
// as the same value.
func TestSource_KeyChange_HostileSessionSettings(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	hostile := "&options=" + strings.ReplaceAll(url.QueryEscape("-c DateStyle=SQL,DMY -c IntervalStyle=sql_standard -c TimeZone=America/Los_Angeles"), "+", "%20")

	const ddl = "CREATE TABLE %s (ts timestamptz, d date, iv interval, tm time, tz timetz, ts2 timestamp, v int, PRIMARY KEY (ts, d, iv, tm, tz, ts2))"
	src, dst := test.RandomIdentifier(t), test.RandomIdentifier(t)
	ckExecf(ctx, t, conn, ddl, src)
	ckExecf(ctx, t, conn, ddl, dst)
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+src)
		_, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+dst)
	})

	s, err := compositeSource(ctx, t, map[string]string{"snapshotMode": "never", "url": test.RepmgrConnString + hostile}, src, nil)
	is.NoErr(err)
	d := newKeyDestinationURL(ctx, t, dst, test.RegularConnString+hostile)

	ckExecf(ctx, t, conn, `INSERT INTO %s VALUES ('2026-05-06 15:30:00.123456+05:30', '2026-05-06', '-1 days -02:00:00', '10:11:12.5', '10:11:12.5+03', '2026-05-06 10:00:00.5', 1)`, src)
	ckExecf(ctx, t, conn, `UPDATE %s SET ts = '2026-05-07 01:00:00+00', iv = '1 year 2 mons 3 days 04:05:06.789'`, src)
	ckExecf(ctx, t, conn, `UPDATE %s SET d = '2027-01-02'`, src)

	// The insert, then a delete and a create for each key change (#553).
	recs := readNThroughMiddleware(ctx, t, s, 5)
	is.Equal(recs[1].Operation, opencdc.OperationDelete) // carried, not refused
	is.Equal(recs[2].Operation, opencdc.OperationCreate)
	_, err = d.Write(ctx, recs)
	is.NoErr(err)

	var n int
	is.NoErr(conn.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", dst)).Scan(&n))
	is.Equal(n, 1) // the row moved twice: no stale row
	is.NoErr(conn.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %[1]s s JOIN %[2]s d USING (ts, d, iv, tm, tz, ts2, v)", src, dst)).Scan(&n))
	is.Equal(n, 1) // and it is the source's row
}
