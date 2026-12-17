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
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"pgregory.net/rapid"
)

// The tests in this file cover an update that carries its old key
// (types.MetadataOldKey): the destination deletes the row under the old key and
// upserts the new one in one transaction (#386).

func newKeyDestination(ctx context.Context, t *testing.T, table string) sdk.Destination {
	t.Helper()
	return newKeyDestinationURL(ctx, t, table, test.RegularConnString)
}

func newKeyDestinationURL(ctx context.Context, t *testing.T, table, url string) sdk.Destination {
	t.Helper()
	d := NewDestination()
	err := sdk.Util.ParseConfig(ctx, map[string]string{"url": url, "table": table},
		d.Config(), Connector.NewSpecification().DestinationParams)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Open(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Teardown(context.Background()) })
	return d
}

// keyChangeRec is what the source emits for an update from oldID to id.
func keyChangeRec(table string, oldKey string, key opencdc.StructuredData, v string) opencdc.Record {
	cols := make([]string, 0, len(key))
	values := make(map[string]string, len(key))
	for c, x := range key {
		cols = append(cols, c)
		values[c] = fmt.Sprint(x)
	}
	check, err := types.NewKeyCheck(cols, cols, values).Encode()
	if err != nil {
		panic(err)
	}
	return opencdc.Record{
		Position:  opencdc.Position("p"),
		Operation: opencdc.OperationUpdate,
		Metadata:  map[string]string{opencdc.MetadataCollection: table, types.MetadataOldKey: oldKey, types.MetadataKeyCheck: check},
		Key:       key,
		Payload:   opencdc.Change{After: withKey(key, v)},
	}
}

func withKey(key opencdc.StructuredData, v string) opencdc.StructuredData {
	m := opencdc.StructuredData{"v": v}
	for k, x := range key {
		m[k] = x
	}
	return m
}

func rec(op opencdc.Operation, table string, key opencdc.StructuredData, v string) opencdc.Record {
	r := opencdc.Record{Position: opencdc.Position("p"), Operation: op, Metadata: map[string]string{opencdc.MetadataCollection: table}, Key: key}
	if op != opencdc.OperationDelete {
		r.Payload = opencdc.Change{After: withKey(key, v)}
	}
	return r
}

func dstRows(ctx context.Context, t *testing.T, conn test.Querier, table, cols string) []string {
	t.Helper()
	rows, err := conn.Query(ctx, fmt.Sprintf("SELECT concat_ws(',', %[2]s) FROM %[1]s ORDER BY %[2]s", table, cols))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	return out
}

func TestDestination_KeyChange(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	t.Run("single-column: the #386 repro, ids 3 4 20", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+table) })
		d := newKeyDestination(ctx, t, table)

		_, err = d.Write(ctx, []opencdc.Record{
			rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 3}, "a"),
			rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 4}, "b"),
			rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 5}, "c"),
		})
		is.NoErr(err)
		_, err = d.Write(ctx, []opencdc.Record{keyChangeRec(table, `{"id":"5"}`, opencdc.StructuredData{"id": 20}, "c")})
		is.NoErr(err)
		is.Equal(dstRows(ctx, t, conn, table, "id"), []string{"3", "4", "20"}) // not 3 4 5 20
	})

	t.Run("composite: ids (1,3) (1,4) (2,20)", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (a int, b int, v text, PRIMARY KEY (a, b))", table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+table) })
		d := newKeyDestination(ctx, t, table)

		_, err = d.Write(ctx, []opencdc.Record{
			rec(opencdc.OperationCreate, table, opencdc.StructuredData{"a": 1, "b": 3}, "x"),
			rec(opencdc.OperationCreate, table, opencdc.StructuredData{"a": 1, "b": 4}, "y"),
			rec(opencdc.OperationCreate, table, opencdc.StructuredData{"a": 1, "b": 5}, "z"),
		})
		is.NoErr(err)
		// one key column of the two changes
		_, err = d.Write(ctx, []opencdc.Record{keyChangeRec(table, `{"a":"1","b":"5"}`, opencdc.StructuredData{"a": 2, "b": 5}, "z")})
		is.NoErr(err)
		_, err = d.Write(ctx, []opencdc.Record{keyChangeRec(table, `{"a":"2","b":"5"}`, opencdc.StructuredData{"a": 2, "b": 20}, "z")})
		is.NoErr(err)
		is.Equal(dstRows(ctx, t, conn, table, "a, b"), []string{"1,3", "1,4", "2,20"})
	})

	t.Run("a key change in the middle of a batch, and a chain of them", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id text PRIMARY KEY, v text)", table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+table) })
		d := newKeyDestination(ctx, t, table)

		k := func(s string) opencdc.StructuredData { return opencdc.StructuredData{"id": s} }
		n, err := d.Write(ctx, []opencdc.Record{
			rec(opencdc.OperationCreate, table, k("a"), "1"),
			rec(opencdc.OperationCreate, table, k("b"), "2"),
			rec(opencdc.OperationCreate, table, k("c"), "3"),
			keyChangeRec(table, `{"id":"b"}`, k("d"), "2"),    // b -> d, in the middle
			rec(opencdc.OperationUpdate, table, k("c"), "33"), // an ordinary update after it
			keyChangeRec(table, `{"id":"d"}`, k("e"), "2"),    // d -> e: a chain
			keyChangeRec(table, `{"id":"a"}`, k("d"), "1"),    // a -> d: reuses a freed key
			rec(opencdc.OperationDelete, table, k("c"), ""),
		})
		is.NoErr(err)
		is.Equal(n, 8)
		is.Equal(dstRows(ctx, t, conn, table, "id, v"), []string{"d,1", "e,2"})
	})

	t.Run("an update without an old key is written as before", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+table) })
		d := newKeyDestination(ctx, t, table)
		_, err = d.Write(ctx, []opencdc.Record{
			rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 1}, "a"),
			rec(opencdc.OperationUpdate, table, opencdc.StructuredData{"id": 2}, "b"), // upserts, as the destination always did
		})
		is.NoErr(err)
		is.Equal(dstRows(ctx, t, conn, table, "id, v"), []string{"1,a", "2,b"})
	})

	t.Run("an unusable old key refuses the record", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+table) })
		d := newKeyDestination(ctx, t, table)
		for _, bad := range []string{``, `not json`, `{}`, `{"id":1}`, `{"id":[1]}`, `{"id":null}`, `{"id":"1"} x`} {
			_, err = d.Write(ctx, []opencdc.Record{keyChangeRec(table, bad, opencdc.StructuredData{"id": 2}, "b")})
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), ErrorCodeDestinationOldKeyInvalid+": "))
		}
		is.Equal(len(dstRows(ctx, t, conn, table, "id")), 0) // nothing written
	})

	t.Run("an old key that is not bound to the record's key refuses it", func(t *testing.T) {
		is := is.New(t)
		table := test.RandomIdentifier(t)
		_, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", table))
		is.NoErr(err)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+table) })
		d := newKeyDestination(ctx, t, table)
		_, err = d.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 5}, "c"), rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 7}, "d")})
		is.NoErr(err)

		good := keyChangeRec(table, `{"id":"5"}`, opencdc.StructuredData{"id": 20}, "c")
		noCheck := good
		noCheck.Metadata = map[string]string{opencdc.MetadataCollection: table, types.MetadataOldKey: `{"id":"5"}`}
		badCheck := good
		badCheck.Metadata = map[string]string{opencdc.MetadataCollection: table, types.MetadataOldKey: `{"id":"5"}`, types.MetadataKeyCheck: "nope"}
		// A processor hashed, prefixed or cast the key value: the check no longer matches.
		transformed := good
		transformed.Key = opencdc.StructuredData{"id": 2000}
		transformed.Payload.After = opencdc.StructuredData{"id": 2000, "v": "c"}
		// A processor renamed the key field.
		renamed := good
		renamed.Key = opencdc.StructuredData{"uid": 20}
		renamed.Payload.After = opencdc.StructuredData{"uid": 20, "v": "c"}
		for name, r := range map[string]opencdc.Record{"no check": noCheck, "unreadable check": badCheck, "value transformed": transformed, "column renamed": renamed} {
			_, err = d.Write(ctx, []opencdc.Record{r})
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), ErrorCodeDestinationOldKeyMismatch+": ")) // "+name+"
			_ = name
		}
		is.Equal(dstRows(ctx, t, conn, table, "id"), []string{"5", "7"}) // nothing written, no delete, no upsert
	})
}

// TestDestination_KeyChangeRollsBackAndReplays: the delete of the old key and
// the upsert of the new row are one transaction. A failure between them (here
// the upsert, which names a column the table does not have) rolls the delete
// back, and the redelivery of the record converges, as does a replay of one
// that already applied.
func TestDestination_KeyChangeRollsBackAndReplays(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	table := test.RandomIdentifier(t)
	_, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id int PRIMARY KEY, v text)", table))
	is.NoErr(err)
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+table) })
	d := newKeyDestination(ctx, t, table)

	_, err = d.Write(ctx, []opencdc.Record{
		rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 3}, "a"),
		rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 5}, "c"),
	})
	is.NoErr(err)

	good := keyChangeRec(table, `{"id":"5"}`, opencdc.StructuredData{"id": 20}, "c")
	bad := keyChangeRec(table, `{"id":"5"}`, opencdc.StructuredData{"id": 20}, "c")
	bad.Payload.After = opencdc.StructuredData{"id": 20, "v": "c", "no_such_column": 1}

	n, err := d.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 4}, "b"), bad})
	is.True(err != nil)
	is.Equal(n, 0)
	// The delete of 5 was in the failed batch: it is rolled back with the rest.
	is.Equal(dstRows(ctx, t, conn, table, "id"), []string{"3", "5"})

	_, err = d.Write(ctx, []opencdc.Record{rec(opencdc.OperationCreate, table, opencdc.StructuredData{"id": 4}, "b"), good})
	is.NoErr(err)
	is.Equal(dstRows(ctx, t, conn, table, "id"), []string{"3", "4", "20"})

	// A replay of a record that already applied (a crash after the commit,
	// before the ack) changes nothing.
	_, err = d.Write(ctx, []opencdc.Record{good})
	is.NoErr(err)
	is.Equal(dstRows(ctx, t, conn, table, "id"), []string{"3", "4", "20"})
}

// TestDestination_KeyChangeConvergesProperty: for random sequences of insert,
// update, key-changing update and delete, the destination ends with exactly the
// rows of a real table that the same operations were run against. The expected
// state is the model table's, as Postgres applied the operations, not a model of
// what the destination does with them: an operation Postgres refuses (a key that
// is taken) is not sent. The records are what the source emits for each
// operation (a key-changing update carries its old key and its key check), the
// batch boundaries are random, and a replay of the whole sequence from an empty
// destination ends the same.
func TestDestination_KeyChangeConvergesProperty(t *testing.T) { //nolint:gocyclo // one generator, one case per operation
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	table, model := test.RandomIdentifier(t), test.RandomIdentifier(t)
	for _, name := range []string{table, model} {
		if _, err := conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (a int, b text, v int, PRIMARY KEY (a, b))", name)); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE "+name) })
	}
	d := newKeyDestination(ctx, t, table)

	type key struct {
		a int
		b string
	}
	rapid.Check(t, func(rt *rapid.T) {
		for _, name := range []string{table, model} {
			if _, err := conn.Exec(ctx, "TRUNCATE "+name); err != nil {
				rt.Fatal(err)
			}
		}
		exists := func(k key) bool {
			var n int
			if err := conn.QueryRow(ctx, "SELECT count(*) FROM "+model+" WHERE a = $1 AND b = $2", k.a, k.b).Scan(&n); err != nil {
				rt.Fatal(err)
			}
			return n > 0
		}
		run := func(sql string, args ...any) bool { // false when Postgres refuses it
			_, err := conn.Exec(ctx, sql, args...)
			return err == nil
		}
		keyGen := rapid.Custom(func(rt *rapid.T) key {
			return key{rapid.IntRange(0, 3).Draw(rt, "a"), rapid.SampledFrom([]string{"x", "y", "z"}).Draw(rt, "b")}
		})
		toKey := func(k key) opencdc.StructuredData { return opencdc.StructuredData{"a": k.a, "b": k.b} }
		var recs []opencdc.Record
		for i := range rapid.IntRange(1, 25).Draw(rt, "ops") {
			k := keyGen.Draw(rt, "key")
			switch rapid.IntRange(0, 3).Draw(rt, "op") {
			case 0: // insert
				if !run("INSERT INTO "+model+" VALUES ($1, $2, $3)", k.a, k.b, i) {
					continue
				}
				r := rec(opencdc.OperationCreate, table, toKey(k), "")
				r.Payload.After = opencdc.StructuredData{"a": k.a, "b": k.b, "v": i}
				recs = append(recs, r)
			case 1: // update in place
				if !exists(k) || !run("UPDATE "+model+" SET v = $3 WHERE a = $1 AND b = $2", k.a, k.b, i) {
					continue
				}
				r := rec(opencdc.OperationUpdate, table, toKey(k), "")
				r.Payload.After = opencdc.StructuredData{"a": k.a, "b": k.b, "v": i}
				recs = append(recs, r)
			case 2: // key change, to a key that Postgres accepts
				to := keyGen.Draw(rt, "to")
				if to == k || !exists(k) || !run("UPDATE "+model+" SET a = $3, b = $4 WHERE a = $1 AND b = $2", k.a, k.b, to.a, to.b) {
					continue
				}
				var v int // the row as the source has it after the update: the key moved, the value did not
				if err := conn.QueryRow(ctx, "SELECT v FROM "+model+" WHERE a = $1 AND b = $2", to.a, to.b).Scan(&v); err != nil {
					rt.Fatal(err)
				}
				r := keyChangeRec(table, fmt.Sprintf(`{"a":"%d","b":%q}`, k.a, k.b), toKey(to), "")
				r.Payload.After = opencdc.StructuredData{"a": to.a, "b": to.b, "v": v}
				recs = append(recs, r)
			case 3: // delete
				if !exists(k) || !run("DELETE FROM "+model+" WHERE a = $1 AND b = $2", k.a, k.b) {
					continue
				}
				recs = append(recs, rec(opencdc.OperationDelete, table, toKey(k), ""))
			}
		}
		if len(recs) == 0 {
			return
		}
		want := dstRows(ctx, t, conn, model, "a, b, v")

		for pass := 0; pass < 2; pass++ { // the second pass is a replay after the destination was lost
			if pass == 1 {
				if _, err := conn.Exec(ctx, "TRUNCATE "+table); err != nil {
					rt.Fatal(err)
				}
			}
			for rest := recs; len(rest) > 0; {
				n := rapid.IntRange(1, len(rest)).Draw(rt, "batch")
				if _, err := d.Write(ctx, rest[:n]); err != nil {
					rt.Fatal(err)
				}
				rest = rest[n:]
			}
			if got := dstRows(ctx, t, conn, table, "a, b, v"); !slices.Equal(got, want) {
				rt.Fatalf("pass %d: destination %v, source %v", pass, got, want)
			}
		}
	})
}
