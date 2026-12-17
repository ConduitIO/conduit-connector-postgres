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

package snapshot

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
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/matryer/is"
)

// The tests in this file cover the snapshot of a table with a composite
// primary key (docs/design-documents/20261216-composite-primary-keys.md).

func TestFetchWorker_CompositeNonIntegerMemberRefused(t *testing.T) {
	ctx := test.Context(t)
	pool := test.ConnectPool(context.Background(), t, test.RegularConnString)

	mk := func(t *testing.T, ddl string) string {
		table := test.RandomIdentifier(t)
		_, err := pool.Exec(ctx, fmt.Sprintf(ddl, table))
		is.New(t).NoErr(err)
		t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE "+table) })
		return table
	}

	t.Run("uuid member", func(t *testing.T) {
		is := is.New(t)
		table := mk(t, "CREATE TABLE %s (a int, tenant uuid, PRIMARY KEY (tenant, a))")
		f := NewFetchWorker(pool, nil, FetchConfig{Table: table, KeyColumns: []string{"tenant", "a"}})
		err := f.Validate(ctx)
		is.True(err != nil)
		is.True(strings.HasPrefix(err.Error(), ErrorCodeCompositeKeyTypeUnsupported+": "))
		is.True(strings.Contains(err.Error(), "uuid"))
	})

	t.Run("integer members", func(t *testing.T) {
		is := is.New(t)
		table := mk(t, "CREATE TABLE %s (a smallint, b bigint, c int, PRIMARY KEY (c, a, b))")
		f := NewFetchWorker(pool, nil, FetchConfig{Table: table, KeyColumns: []string{"c", "a", "b"}})
		is.NoErr(f.Validate(ctx))
	})

	t.Run("config needs two columns or a key", func(t *testing.T) {
		is := is.New(t)
		is.True(FetchConfig{Table: "t", KeyColumns: []string{"a"}}.Validate() != nil)
		is.NoErr(FetchConfig{Table: "t", KeyColumns: []string{"a", "b"}, Position: position.Position{}}.Validate())
	})
}

func TestFetchWorker_CompositeSelect(t *testing.T) {
	is := is.New(t)
	f := &FetchWorker{conf: FetchConfig{Table: "t", KeyColumns: []string{"m", "z", "a"}}}

	f.pass = scanPass{throughKey: []int64{9, -1, 3}}
	is.Equal(f.compositeSelect(), `SELECT * FROM "t" WHERE ("m", "z", "a") <= (9, -1, 3) ORDER BY "m", "z", "a"`)

	f.pass = scanPass{afterKey: []int64{1, 2, -9223372036854775808}, throughKey: []int64{9, -1, 9223372036854775807}}
	is.Equal(f.compositeSelect(), `SELECT * FROM "t" WHERE ("m", "z", "a") > (1, 2, -9223372036854775808) AND ("m", "z", "a") <= (9, -1, 9223372036854775807) ORDER BY "m", "z", "a"`)
}

// compositeDelivery is a record read from a composite table.
type compositeDelivery struct {
	key []int64
	pos position.Position
}

// readComposite runs a snapshot iterator over one composite table from pos,
// acking every record. With limit > 0 it stops after limit records and tears
// the iterator down without draining it: the crash.
func readComposite(ctx context.Context, t *testing.T, pool *pgxpool.Pool, pos []byte, limit, fetchSize int, table string, cols []string) []compositeDelivery {
	t.Helper()
	is := is.New(t)
	it, err := NewIterator(ctx, pool, Config{
		Position:        pos,
		Tables:          []string{table},
		CompositeKeys:   map[string][]string{table: cols},
		FetchSize:       fetchSize,
		SnapshotResumed: len(pos) > 0,
	})
	is.NoErr(err)
	defer func() { is.NoErr(it.Teardown(ctx)) }()

	var out []compositeDelivery
	for limit == 0 || len(out) < limit {
		recs, err := it.NextN(ctx, 1)
		if errors.Is(err, ErrIteratorDone) {
			break
		}
		is.NoErr(err)
		for _, r := range recs {
			p, err := position.ParseSDKPosition(r.Position)
			is.NoErr(err)
			key, ok := r.Key.(opencdc.StructuredData)
			is.True(ok)
			is.Equal(len(key), len(cols))
			k := make([]int64, len(cols))
			for i, c := range cols {
				switch v := key[c].(type) {
				case int16:
					k[i] = int64(v)
				case int32:
					k[i] = int64(v)
				case int64:
					k[i] = v
				default:
					t.Fatalf("key column %s is %T", c, key[c])
				}
			}
			// The position says where the scan is: the key of this row, in key order.
			is.Equal(p.CompositeSnapshots[table].LastRead, k)
			is.Equal(len(p.Snapshots), 0)
			out = append(out, compositeDelivery{key: k, pos: p})
			is.NoErr(it.Ack(ctx, r.Position))
		}
	}
	return out
}

func lastPosition(t *testing.T, dd []compositeDelivery) []byte {
	t.Helper()
	if len(dd) == 0 {
		return nil
	}
	return dd[len(dd)-1].pos.ToSDKPosition()
}

// selectKeys is the reference: the table's keys in primary key order, by Postgres.
func selectKeys(ctx context.Context, t *testing.T, pool *pgxpool.Pool, table string, cols []string) [][]int64 {
	t.Helper()
	q := fmt.Sprintf("SELECT %[1]s FROM %[2]s ORDER BY %[1]s", strings.Join(cols, ", "), table)
	rows, err := pool.Query(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out [][]int64
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			t.Fatal(err)
		}
		k := make([]int64, len(vals))
		for i, v := range vals {
			n, err := keyInt64(v)
			if err != nil {
				t.Fatal(err)
			}
			k[i] = n
		}
		out = append(out, k)
	}
	return out
}

func keysOf(dd []compositeDelivery) [][]int64 {
	out := make([][]int64, len(dd))
	for i, d := range dd {
		out[i] = d.key
	}
	return out
}

// TestSnapshot_CompositeCrashResumeMatchesOrderByPK is the real-Postgres check
// of the composite snapshot: for random tables whose primary key order,
// column-name order and attnum order all differ, a random sequence of crashes
// across several fetch batches, each followed by a resume from the last acked
// position, delivers exactly "SELECT key ORDER BY pk": no key missing, none out
// of order, and none repeated, since every delivered record was acked
// (invariants 2 and 3). A fake cursor would test the fake; the SQL bounds and
// the ORDER BY are what this exercises. It is not a rapid test: each case is
// several queries against a server, and the nightly property run would
// multiply that by 200. The seed is logged; CONDUIT_COMPOSITE_SEED reruns one.
func TestSnapshot_CompositeCrashResumeMatchesOrderByPK(t *testing.T) {
	ctx := test.Context(t)
	pool := test.ConnectPool(context.Background(), t, test.RegularConnString)

	// columns declared (z, a, m); key (m, z, a): attnum order z, a, m; name
	// order a, m, z; key order m, z, a. All three differ.
	table := test.RandomIdentifier(t)
	_, err := pool.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (z smallint NOT NULL, a bigint NOT NULL, m int NOT NULL, v text, PRIMARY KEY (m, z, a))", table))
	is.New(t).NoErr(err)
	t.Cleanup(func() { _, _ = pool.Exec(context.Background(), "DROP TABLE "+table) })
	cols := []string{"m", "z", "a"}

	seed := time.Now().UnixNano()
	if v, err := strconv.ParseInt(os.Getenv("CONDUIT_COMPOSITE_SEED"), 10, 64); err == nil {
		seed = v
	}
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed)) //nolint:gosec // a test seed, not a secret

	pick := func(n int, from []int64) []int64 {
		out := slices.Clone(from)
		rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
		return out[:1+rng.Intn(n)]
	}
	mAll := []int64{-3, -1, 0, 1, 2, 3}
	zAll := []int64{-32768, -1, 0, 5, 32767}
	aAll := []int64{-9223372036854775808, -2, 0, 1, 9223372036854775807}

	for i := range 40 {
		is := is.New(t)
		_, err := pool.Exec(ctx, "TRUNCATE "+table)
		is.NoErr(err)
		// A sparse cross product: several values of each column per value of
		// the others, extremes included, so a wrong bound order is a gap.
		for _, m := range pick(4, mAll) {
			for _, z := range pick(4, zAll) {
				for _, a := range pick(4, aAll) {
					if rng.Intn(4) == 0 {
						continue
					}
					_, err := pool.Exec(ctx, fmt.Sprintf("INSERT INTO %s (z, a, m) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", table), z, a, m)
					is.NoErr(err)
				}
			}
		}
		want := selectKeys(ctx, t, pool, table, cols)
		fetchSize := 1 + rng.Intn(5)

		var got [][]int64
		var pos []byte
		for range rng.Intn(4) { // crashes
			dd := readComposite(ctx, t, pool, pos, 1+rng.Intn(6), fetchSize, table, cols)
			got = append(got, keysOf(dd)...)
			if len(dd) > 0 {
				pos = lastPosition(t, dd)
			}
		}
		got = append(got, keysOf(readComposite(ctx, t, pool, pos, 0, fetchSize, table, cols))...)

		if !slices.EqualFunc(got, want, slices.Equal[[]int64, int64]) {
			t.Fatalf("case %d (seed %d, fetchSize %d): delivered %v, want SELECT ... ORDER BY pk = %v", i, seed, fetchSize, got, want)
		}
	}
}
