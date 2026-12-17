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
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	"github.com/conduitio/conduit-connector-postgres/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/matryer/is"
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
	values := make(map[string]string, len(key))
	typeNames := make(map[string]string, len(key))
	for c, x := range key {
		values[c] = fmt.Sprint(x)
		typeNames[c] = "text" // the helper's tables use int and text keys
		if _, isInt := x.(int); isInt {
			typeNames[c] = "integer"
		}
	}
	check, err := types.NewKeyCheck(values, typeNames, typeNames).Encode()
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

// TestDestination_KeyChangeConvergesToTheModel: for random sequences of insert,
// update, key-changing update and delete, the destination ends with exactly the
// rows of a real table that the same operations were run against. The expected
// state is the model table's, as Postgres applied the operations, not a model of
// what the destination does with them: an operation Postgres refuses (a key that
// is taken) is not sent. The records are what the source emits for each
// operation (a key-changing update carries its old key and its key check), the
// batch boundaries are random, and a replay of the whole sequence from an empty
// destination ends the same.
//
// It is a seeded loop, not a rapid property: it needs a database, and the nightly
// property run (-run Property, 20000 checks) starts none. The seed is logged;
// CONDUIT_COMPOSITE_SEED reruns one.
func TestDestination_KeyChangeConvergesToTheModel(t *testing.T) { //nolint:gocyclo // one generator, one case per operation
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	seed := time.Now().UnixNano()
	if v, err := strconv.ParseInt(os.Getenv("CONDUIT_COMPOSITE_SEED"), 10, 64); err == nil {
		seed = v
	}
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // a test seed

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
	newKey := func() key { return key{rng.Intn(4), "xyz"[rng.Intn(3):][:1]} }
	toKey := func(k key) opencdc.StructuredData { return opencdc.StructuredData{"a": k.a, "b": k.b} }

	for round := range 150 {
		for _, name := range []string{table, model} {
			if _, err := conn.Exec(ctx, "TRUNCATE "+name); err != nil {
				t.Fatal(err)
			}
		}
		exists := func(k key) bool {
			var n int
			if err := conn.QueryRow(ctx, "SELECT count(*) FROM "+model+" WHERE a = $1 AND b = $2", k.a, k.b).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n > 0
		}
		run := func(sql string, args ...any) bool { // false when Postgres refuses it
			_, err := conn.Exec(ctx, sql, args...)
			return err == nil
		}
		var recs []opencdc.Record
		for i := range 1 + rng.Intn(25) {
			k := newKey()
			switch rng.Intn(4) {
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
				to := newKey()
				if to == k || !exists(k) || !run("UPDATE "+model+" SET a = $3, b = $4 WHERE a = $1 AND b = $2", k.a, k.b, to.a, to.b) {
					continue
				}
				var v int // the row as the source has it after the update: the key moved, the value did not
				if err := conn.QueryRow(ctx, "SELECT v FROM "+model+" WHERE a = $1 AND b = $2", to.a, to.b).Scan(&v); err != nil {
					t.Fatal(err)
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
			continue
		}
		want := dstRows(ctx, t, conn, model, "a, b, v")

		for pass := range 2 { // the second pass is a replay after the destination was lost
			if pass == 1 {
				if _, err := conn.Exec(ctx, "TRUNCATE "+table); err != nil {
					t.Fatal(err)
				}
			}
			for rest := recs; len(rest) > 0; {
				n := 1 + rng.Intn(len(rest))
				if _, err := d.Write(ctx, rest[:n]); err != nil {
					t.Fatal(err)
				}
				rest = rest[n:]
			}
			if got := dstRows(ctx, t, conn, table, "a, b, v"); !slices.Equal(got, want) {
				t.Fatalf("round %d pass %d (seed %d): destination %v, source %v", round, pass, seed, got, want)
			}
		}
	}
}

// TestDestination_KeyChangeCheckPerType: for every key type the source carries,
// an update whose Key is what the check says moves the row, and one whose Key was
// rewritten after the check was made (a processor: another uuid, a shifted
// timestamp, a rescaled numeric, a truncated date, a lookup) is refused with
// old_key_mismatch and deletes nothing: the batch is rolled back and the table is
// as it was. The comparison is the database's, so the Key may take any form its
// column parses (a Go value, a JSON number, a string).
func TestDestination_KeyChangeCheckPerType(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	enum, domain, domainTS := test.RandomIdentifier(t), test.RandomIdentifier(t), test.RandomIdentifier(t)
	ckExecf(ctx, t, conn, "CREATE TYPE %s AS ENUM ('sad', 'ok', 'happy')", enum)
	ckExecf(ctx, t, conn, "CREATE DOMAIN %s AS int", domain)
	ckExecf(ctx, t, conn, "CREATE DOMAIN %s AS timestamp", domainTS)
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), "DROP DOMAIN IF EXISTS "+domain)
		_, _ = conn.Exec(context.Background(), "DROP DOMAIN IF EXISTS "+domainTS)
		_, _ = conn.Exec(context.Background(), "DROP TYPE IF EXISTS "+enum)
	})

	for _, tc := range []struct {
		name, typ, oldText, newText string
		good                        any
		bad                         any    // the key after a processor rewrote it
		src                         string // the source's type, when it is not the destination's
		srcBase                     string // the base type the source's type resolves to, when it is a domain
		typeRefused                 bool   // the types do not name the same value: refused whatever the Key
	}{
		{"int2", "int2", "1", "2", int64(2), int64(3), "", "", false},
		{"int4", "int4", "1", "2", float64(2), float64(3), "", "", false}, // a JSON number
		{"int8", "int8", "9223372036854775806", "9223372036854775807", "9223372036854775807", "9223372036854775805", "", "", false},
		{"text", "text", "a b", "c d", "c d", "c e", "", "", false},
		{"varchar", "varchar(10)", "a", "b", "b", "c", "", "", false},
		{"bpchar", "char(3)", "abc", "abd", "abd", "abe", "", "", false},
		{"uuid", "uuid", "11111111-1111-1111-1111-111111111111", "22222222-2222-2222-2222-222222222222", "22222222-2222-2222-2222-222222222222", "33333333-3333-3333-3333-333333333333", "", "", false},
		{"bool", "bool", "f", "t", true, false, "", "", false},
		{"bytea", "bytea", `\x01`, `\x02`, []byte{2}, []byte{3}, "", "", false},
		{"numeric", "numeric", "1.50", "2.50", "2.50", "3.50", "", "", false},
		{"numeric as a number", "numeric", "1.50", "2.50", float64(2.5), float64(25), "", "", false}, // rescaled by a processor
		{"date", "date", "2026-05-06", "2026-05-07", "2026-05-07", "2026-05-06", "", "", false},      // truncated back onto the neighbour
		{"time", "time", "10:11:12.5", "11:11:12.5", "11:11:12.5", "10:11:12.5", "", "", false},
		{"timetz", "timetz", "10:11:12.5+03", "11:11:12.5+03", "11:11:12.5+03", "11:11:12.5+04", "", "", false},
		{"timestamp", "timestamp", "2026-05-06 10:00:00.5", "2026-05-07 10:00:00.5", "2026-05-07T10:00:00.5Z", "2026-05-07T11:00:00.5Z", "", "", false},
		{"timestamptz", "timestamptz", "2026-05-06 15:30:00+05:30", "2026-05-07 01:00:00+00", time.Date(2026, 5, 7, 1, 0, 0, 0, time.UTC), time.Date(2026, 5, 7, 2, 0, 0, 0, time.UTC), "", "", false},
		{"timestamptz as text", "timestamptz", "2026-05-06 15:30:00+05:30", "2026-05-07 01:00:00+00", "2026-05-07T06:30:00+05:30", "2026-05-07T01:00:00+05:30", "", "", false}, // the same instant, written in another zone
		{"interval", "interval", "-1 days -02:00:00", "1 day", "1 day", "2 days", "", "", false},
		{"enum", enum, "sad", "ok", "ok", "happy", "", "", false},
		{"domain", domain, "1", "2", int64(2), int64(3), "", "integer", false},
		// A destination domain of the source's name over another base type is another type.
		{"same-named domain over timestamp for one over timestamptz", domainTS, "2026-07-01 11:00:00+01", "2026-01-15 10:00:00+00", time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC), nil, domainTS, "timestamp with time zone", true},
		// Source and destination types differ.
		{"timestamptz to timestamp", "timestamp", "2026-07-01 11:00:00+01", "2026-01-15 10:00:00+00", time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC), nil, "timestamp with time zone", "", true},
		{"timetz to time", "time", "11:00:00+01", "10:00:00+00", "10:00:00", nil, "time with time zone", "", true},
		{"numeric(10,2) to numeric(10,0)", "numeric(10,0)", "2.00", "3.00", "3", nil, "numeric(10,2)", "", true},
		{"bigint to integer", "int4", "1", "2", int64(2), nil, "bigint", "", true},
		{"text to varchar(n)", "varchar(5)", "a", "b", "b", nil, "text", "", true},
		{"character(n) to text", "text", "abc", "abd", "abd", nil, "character(3)", "", true},
		{"integer to smallint", "int2", "1", "2", int64(2), nil, "integer", "", true},
		// Exact equivalences.
		{"smallint to bigint", "int8", "1", "2", int64(2), int64(3), "smallint", "", false},
		{"integer to bigint", "int8", "1", "2", int64(2), int64(3), "integer", "", false},
		{"varchar(n) to text", "text", "a", "b", "b", "c", "character varying(10)", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			table := test.RandomIdentifier(t)
			ckExecf(ctx, t, conn, "CREATE TABLE %s (k %s PRIMARY KEY, v text)", table, tc.typ)
			t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
			d := newKeyDestination(ctx, t, table)
			reset := func() {
				ckExecf(ctx, t, conn, "TRUNCATE %s", table)
				_, err := conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES ($1::%s, 'v')", table, tc.typ), tc.oldText)
				is.NoErr(err)
			}
			rowsText := func() []string { return dstRows(ctx, t, conn, table, "v") }
			countRows := func() int {
				var n int
				is.NoErr(conn.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&n))
				return n
			}
			oldKey := fmt.Sprintf(`{"k":%q}`, tc.oldText)
			srcType := tc.src
			if srcType == "" { // the same type as the destination column
				is.NoErr(conn.QueryRow(ctx, "SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = $1::regclass AND attname = 'k'", table).Scan(&srcType))
			}
			mk := func(key any) opencdc.Record {
				r := keyChangeRec(table, oldKey, opencdc.StructuredData{"k": key}, "v")
				srcBase := tc.srcBase
				if srcBase == "" {
					srcBase = srcType
				}
				check, err := types.NewKeyCheck(map[string]string{"k": tc.newText}, map[string]string{"k": srcType}, map[string]string{"k": srcBase}).Encode()
				is.NoErr(err)
				r.Metadata[types.MetadataKeyCheck] = check
				return r
			}

			if tc.typeRefused {
				reset()
				_, err := d.Write(ctx, []opencdc.Record{mk(tc.good)})
				is.True(err != nil)
				is.True(strings.Contains(err.Error(), ErrorCodeDestinationOldKeyTypeMismatch+": "))
				is.Equal(countRows(), 1)
				var old bool
				is.NoErr(conn.QueryRow(ctx, fmt.Sprintf("SELECT k = $1::%s FROM %s", tc.typ, table), tc.oldText).Scan(&old))
				is.True(old) // nothing was deleted or written
				return
			}

			reset()
			_, err := d.Write(ctx, []opencdc.Record{mk(tc.good)})
			is.NoErr(err)
			is.Equal(countRows(), 1) // moved: the old row is gone, the new one is there
			var moved bool
			is.NoErr(conn.QueryRow(ctx, fmt.Sprintf("SELECT k = $1::%s FROM %s", tc.typ, table), tc.newText).Scan(&moved))
			is.True(moved)

			reset()
			_, err = d.Write(ctx, []opencdc.Record{mk(tc.bad)})
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), ErrorCodeDestinationOldKeyMismatch+": "))
			is.Equal(countRows(), 1)
			var old bool
			is.NoErr(conn.QueryRow(ctx, fmt.Sprintf("SELECT k = $1::%s FROM %s", tc.typ, table), tc.oldText).Scan(&old))
			is.True(old) // the row under the old key was not deleted, nothing was upserted
			is.Equal(rowsText(), []string{"v"})
		})
	}
}

// The key type check is a statement of the batch, not a read made while the plan
// is built, so it runs on the batch's connection, in its transaction, after
// ensureConn.
func TestDestination_KeyChangeTypeCheckRunsInTheBatch(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)

	setup := func(t *testing.T, typ string) (string, *Destination) {
		table := test.RandomIdentifier(t)
		ckExecf(ctx, t, conn, "CREATE TABLE %s (id %s PRIMARY KEY, v text)", table, typ)
		ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (5, 'c'), (7, 'd')", table)
		t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
		return table, newRawDestinationURL(ctx, t, table, test.RegularConnString)
	}
	rows := func(table string) []string { return dstRows(ctx, t, conn, table, "id") }

	t.Run("a closed connection is replaced before a key-change batch", func(t *testing.T) {
		is := is.New(t)
		table, d := setup(t, "int")
		is.NoErr(d.conn.Close(ctx)) // as pgx leaves it after an error it cannot recover from
		_, err := d.Write(ctx, []opencdc.Record{keyChangeRec(table, `{"id":"5"}`, opencdc.StructuredData{"id": 20}, "c")})
		is.NoErr(err)
		is.Equal(d.stats.reconnects.Load(), uint64(1))
		is.Equal(rows(table), []string{"7", "20"})
	})

	t.Run("a type changed after the plan was made is judged by the batch", func(t *testing.T) {
		is := is.New(t)
		table, d := setup(t, "int")
		p, err := d.planWrites(ctx, []opencdc.Record{keyChangeRec(table, `{"id":"5"}`, opencdc.StructuredData{"id": 20}, "c")})
		is.NoErr(err)
		// The destination column becomes a type the source's integer may not be read
		// into, between planning and the batch.
		ckExecf(ctx, t, conn, "ALTER TABLE %s ALTER COLUMN id TYPE numeric(10,2)", table)
		_, err = d.attemptWrite(ctx, p)
		is.True(err != nil)
		is.True(strings.Contains(err.Error(), ErrorCodeDestinationOldKeyTypeMismatch+": "))
		is.Equal(rows(table), []string{"5.00", "7.00"}) // nothing deleted, nothing written
	})
}

// The key type check holds ACCESS SHARE on the destination table until the batch
// commits, so an ALTER of a key column cannot land between the check and the delete
// in exec and simple_protocol modes, which have no schema guard. Deterministic:
// the check runs in an open transaction, a second connection tries the ALTER with
// a short lock_timeout and must fail on the lock, and succeeds after the commit.
func TestDestination_KeyTypeCheckHoldsTheTableLockUntilCommit(t *testing.T) {
	ctx := test.Context(t)
	is := is.New(t)
	admin := test.ConnectSimple(ctx, t, test.RegularConnString)
	other := test.ConnectSimple(ctx, t, test.RegularConnString)
	table := test.RandomIdentifier(t)
	ckExecf(ctx, t, admin, "CREATE TABLE %s (id int PRIMARY KEY, v text)", table)
	ckExecf(ctx, t, admin, "INSERT INTO %s VALUES (5, 'c')", table)
	t.Cleanup(func() { _, _ = admin.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })

	tx, err := admin.Begin(ctx)
	is.NoErr(err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	want := `[{"col":"id","types":["integer","bigint"],"bases":["integer","bigint"]}]`
	_, err = tx.Exec(ctx, keyTypeCheckQuery(quoteIdent(table)), want, quoteIdent(table), 1)
	is.NoErr(err) // the check passes, and its transaction is still open

	_, err = other.Exec(ctx, "SET lock_timeout = '300ms'")
	is.NoErr(err)
	_, err = other.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN id TYPE numeric(10,2)", table))
	var pgErr *pgconn.PgError
	is.True(errors.As(err, &pgErr))
	is.Equal(pgErr.Code, "55P03") // lock_not_available: the ALTER waited for the batch's transaction

	is.NoErr(tx.Commit(ctx))
	_, err = other.Exec(ctx, fmt.Sprintf("ALTER TABLE %s ALTER COLUMN id TYPE numeric(10,2)", table))
	is.NoErr(err) // after the commit it goes through
}

// A key-change batch in exec and simple_protocol modes, which cache nothing and
// have no schema guard, applies.
func TestDestination_KeyChangeInExecModes(t *testing.T) {
	ctx := test.Context(t)
	conn := test.ConnectSimple(ctx, t, test.RegularConnString)
	for _, mode := range []string{"exec", "simple_protocol"} {
		t.Run(mode, func(t *testing.T) {
			is := is.New(t)
			table := test.RandomIdentifier(t)
			ckExecf(ctx, t, conn, "CREATE TABLE %s (id int PRIMARY KEY, v text)", table)
			ckExecf(ctx, t, conn, "INSERT INTO %s VALUES (5, 'c'), (7, 'd')", table)
			t.Cleanup(func() { _, _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS "+table) })
			d := newRawDestinationURL(ctx, t, table, test.RegularConnString+"&default_query_exec_mode="+mode)
			_, err := d.Write(ctx, []opencdc.Record{keyChangeRec(table, `{"id":"5"}`, opencdc.StructuredData{"id": 20}, "c")})
			is.NoErr(err)
			is.Equal(dstRows(ctx, t, conn, table, "id"), []string{"7", "20"})
		})
	}
}
