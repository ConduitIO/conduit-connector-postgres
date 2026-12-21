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

package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/matryer/is"
)

// genericDestination applies records by key and nothing else, as a destination
// that knows no connector-specific metadata does (conduit-connector-mysql sends
// every create and update to an upsert and every delete to a delete by Key). It
// is the model #553 is about.
type genericDestination map[string]string

func (d genericDestination) apply(t *testing.T, recs []opencdc.Record) {
	t.Helper()
	for _, r := range recs {
		k := sortedFields(t, r.Key)
		switch r.Operation {
		case opencdc.OperationCreate, opencdc.OperationUpdate, opencdc.OperationSnapshot:
			d[k] = sortedFields(t, r.Payload.After)
		case opencdc.OperationDelete:
			delete(d, k)
		default:
			t.Fatalf("operation %v", r.Operation)
		}
	}
}

// rows returns the destination's rows, sorted.
func (d genericDestination) rows() []string {
	out := make([]string, 0, len(d))
	for _, v := range d {
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

// sortedFields formats structured data as "col=value" pairs sorted by column.
func sortedFields(t *testing.T, data opencdc.Data) string {
	t.Helper()
	sd, ok := data.(opencdc.StructuredData)
	if !ok {
		t.Fatalf("data is %T, want structured data", data)
	}
	parts := make([]string, 0, len(sd))
	for k, v := range sd {
		parts = append(parts, fmt.Sprintf("%s=%v", k, v))
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

// sourceRows returns the source table's rows in the form sortedFields gives.
func sourceRows(ctx context.Context, t *testing.T, conn test.Querier, table string, cols []string) []string {
	t.Helper()
	sorted := slices.Clone(cols)
	sort.Strings(sorted)
	sel := make([]string, len(sorted))
	for i, c := range sorted {
		sel[i] = fmt.Sprintf("'%[1]s=' || %[1]s::text", c)
	}
	q, err := conn.Query(ctx, fmt.Sprintf("SELECT %s FROM %s", strings.Join(sel, " || ' ' || "), table))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	var out []string
	for q.Next() {
		var s string
		if err := q.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// TestSource_KeyChange_GenericDestination is the #553 regression test. The
// source table goes through key changes (alone in a transaction, in the middle
// of one, several rows shifted by one statement), under DEFAULT and FULL
// replica identity, for a single-column and a composite key. The records are
// applied by key only, with no metadata read, and the result must be the source
// table. Before #553 a key change was one update keyed by the new key, and the
// rows under the old keys stayed.
func TestSource_KeyChange_GenericDestination(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	for _, tc := range []struct {
		name, ddl string
		cols      []string
		stmts     []string
	}{
		{
			name: "single", ddl: "CREATE TABLE %s (id int PRIMARY KEY, v text)", cols: []string{"id", "v"},
			stmts: []string{
				"UPDATE %s SET id = 10 WHERE id = 1",
				"BEGIN; INSERT INTO %[1]s VALUES (4, 'd'); UPDATE %[1]s SET id = 20 WHERE id = 2; UPDATE %[1]s SET v = 'x' WHERE id = 20; COMMIT",
				"UPDATE %s SET id = id + 100",
				"INSERT INTO %s VALUES (-1, 'sentinel')",
			},
		},
		{
			name: "composite", ddl: "CREATE TABLE %s (a int, b int, v text, PRIMARY KEY (a, b))", cols: []string{"a", "b", "v"},
			stmts: []string{
				"UPDATE %s SET b = 10 WHERE a = 1",
				"BEGIN; INSERT INTO %[1]s VALUES (4, 4, 'd'); UPDATE %[1]s SET a = 20 WHERE a = 2; UPDATE %[1]s SET v = 'x' WHERE a = 20; COMMIT",
				"UPDATE %s SET a = a + 100",
				"INSERT INTO %s VALUES (-1, -1, 'sentinel')",
			},
		},
	} {
		for _, identity := range []string{"default", "full"} {
			t.Run(tc.name+"/"+identity, func(t *testing.T) {
				is := is.New(t)
				table := test.RandomIdentifier(t)
				ckExecf(ctx, t, conn, tc.ddl, table)
				t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
				if identity == "full" {
					ckExecf(ctx, t, conn, "ALTER TABLE %s REPLICA IDENTITY FULL", table)
				}
				if tc.name == "single" {
					ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", table)
				} else {
					ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')", table)
				}

				s, err := compositeSource(ctx, t, nil, table, nil)
				is.NoErr(err)
				dst := genericDestination{}
				snap := readNThroughMiddleware(ctx, t, s, 3)
				ackAll(ctx, t, s, snap)
				dst.apply(t, snap)

				for _, q := range tc.stmts {
					ckExecf(ctx, t, conn, strings.ReplaceAll(q, "%s", "%[1]s"), table)
				}
				var cdc []opencdc.Record
				for done := false; !done; {
					got := readNThroughMiddleware(ctx, t, s, 1)
					ackAll(ctx, t, s, got)
					cdc = append(cdc, got...)
					for _, r := range got {
						done = done || (r.Operation == opencdc.OperationCreate && strings.Contains(sortedFields(t, r.Payload.After), "sentinel"))
					}
				}
				dst.apply(t, cdc)

				want := sourceRows(ctx, t, conn, table, tc.cols)
				if got := dst.rows(); !slices.Equal(got, want) {
					var ops []string
					for _, r := range cdc {
						ops = append(ops, fmt.Sprintf("%s %s", r.Operation, sortedFields(t, r.Key)))
					}
					t.Fatalf("destination %v, source %v\nrecords: %v", got, want, ops)
				}
			})
		}
	}
}

// keyChangeRun runs a key change that is the first change of its transaction,
// one in the middle of a transaction, and an insert after them, and returns the
// seven records: create 1, delete 1, create 10, create 5, delete 5, create 50,
// create 7.
func keyChangeRun(ctx context.Context, t *testing.T, conn test.Querier, table string) {
	t.Helper()
	ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (1, 'a')", table)
	ckExecf(ctx, t, conn, "UPDATE %s SET id = 10 WHERE id = 1", table)
	ckExecf(ctx, t, conn, "BEGIN; INSERT INTO %[1]s VALUES (5, 'e'); UPDATE %[1]s SET id = 50 WHERE id = 5; COMMIT", table)
	ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (7, 'g')", table)
}

// opsOf formats records as "op key" for comparison.
func opsOf(t *testing.T, recs []opencdc.Record) []string {
	t.Helper()
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = fmt.Sprintf("%s %s", r.Operation, sortedFields(t, r.Key))
	}
	return out
}

// TestSource_KeyChange_ResumeAfterDelete (#553): the two records of a key
// change have distinct positions, and a restart from either one is exact. From
// the delete's position (the delete acked, the create not) the next record is
// the create, not the delete again; from the create's position the change is
// not delivered again. The key change is tested as the first change of its
// transaction (the delete's key is then (C-1, MaxUint64)) and in the middle of
// one (the delete's key is then the key of the insert before it). A position
// read without key_change_delete, as v0.28.2 and earlier read it, delivers the
// whole change again: a duplicate delete, no gap.
func TestSource_KeyChange_ResumeAfterDelete(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	never := map[string]string{"snapshotMode": "never"}

	want := []string{
		"create id=1", "delete id=1", "create id=10",
		"create id=5", "delete id=5", "create id=50",
		"create id=7",
	}
	for _, tc := range []struct {
		name      string
		from      int  // the record whose position the restart uses
		dropField bool // remove key_change_delete from the position
		next      int  // the first record delivered after the restart
	}{
		{"from the delete, first change of its transaction", 1, false, 2},
		{"from the delete, mid-transaction", 4, false, 5},
		{"from the create, first change of its transaction", 2, false, 3},
		{"from the create, mid-transaction", 5, false, 6},
		{"from the insert before the mid-transaction delete (same change key)", 3, false, 4},
		{"from the delete without the field (v0.28.2), first change", 1, true, 1},
		{"from the delete without the field (v0.28.2), mid-transaction", 4, true, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			table := test.RandomIdentifier(t)
			ckExecf(ctx, t, conn, "CREATE TABLE %s (id int PRIMARY KEY, v text)", table)
			t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })

			s, err := compositeSource(ctx, t, never, table, nil)
			is.NoErr(err)
			keyChangeRun(ctx, t, conn, table)
			recs := readNThroughMiddleware(ctx, t, s, len(want))
			is.Equal(opsOf(t, recs), want)
			for i := range recs {
				for j := range i {
					if string(recs[i].Position) == string(recs[j].Position) {
						t.Fatalf("records %d and %d share the position %s", j, i, recs[i].Position)
					}
				}
			}
			p, err := position.ParseSDKPosition(recs[1].Position)
			is.NoErr(err)
			is.True(p.KeyChangeDelete)
			// The insert before the mid-transaction delete has the delete's change key.
			ins, err := position.ParseSDKPosition(recs[3].Position)
			is.NoErr(err)
			del, err := position.ParseSDKPosition(recs[4].Position)
			is.NoErr(err)
			is.Equal(ins.TxCommitLSN, del.TxCommitLSN)
			is.Equal(ins.TxSeq, del.TxSeq)
			is.True(!ins.KeyChangeDelete && del.KeyChangeDelete)

			// Ack up to the restart point only, as the engine would before a
			// crash, then restart from it.
			ackAll(ctx, t, s, recs[:tc.from+1])
			is.NoErr(s.Teardown(ctx))

			pos := recs[tc.from].Position
			if tc.dropField {
				var m map[string]json.RawMessage
				is.NoErr(json.Unmarshal(pos, &m))
				delete(m, "key_change_delete")
				pos, err = json.Marshal(m)
				is.NoErr(err)
			}
			s2, err := compositeSource(ctx, t, never, table, pos)
			is.NoErr(err)
			got := readNThroughMiddleware(ctx, t, s2, len(want)-tc.next)
			is.Equal(opsOf(t, got), want[tc.next:])
			// The restarted run writes the positions the first run wrote.
			for i, r := range got {
				a, err := position.ParseSDKPosition(r.Position)
				is.NoErr(err)
				b, err := position.ParseSDKPosition(recs[tc.next+i].Position)
				is.NoErr(err)
				is.Equal([]any{a.LastLSN, a.TxCommitLSN, a.TxSeq, a.KeyChangeDelete}, []any{b.LastLSN, b.TxCommitLSN, b.TxSeq, b.KeyChangeDelete})
			}
		})
	}
}
