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

package logrepl

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pgx/v5"
	"github.com/matryer/is"
)

// Publication coverage (#511). Each test runs in a database of its own: a
// FOR ALL TABLES publication would otherwise cover other tests' tables.

// coverageIterator starts a CDC iterator on tables with publication pub (and
// a slot of the same name), and tears it down when the test ends.
func coverageIterator(ctx context.Context, t *testing.T, url, pub string, tables ...string) error {
	t.Helper()
	pool := test.ConnectPool(ctx, t, url)
	keys := map[string]string{}
	for _, tbl := range tables {
		keys[tbl] = "id"
	}
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: pub, PublicationName: pub})
	})
	i, err := NewCDCIterator(ctx, pool, CDCConfig{
		Tables: tables, TableKeys: keys, PublicationName: pub, SlotName: pub, BatchSize: 2, OwnerID: "conn-a",
	})
	if err != nil {
		return err
	}
	is.New(t).NoErr(i.Teardown(ctx))
	return nil
}

// shortName is a name for a publication, slot or table of these tests that
// stays unique with a suffix: test.RandomIdentifier is long enough that
// Postgres truncates a suffixed copy of it to the same 63 bytes.
func shortName(suffix string) string {
	return fmt.Sprintf("pcov_%d_%s", time.Now().UnixNano()%1_000_000_000_000, suffix)
}

func coverageSetup(ctx context.Context, t *testing.T) (string, *pgx.Conn) {
	t.Helper()
	url := test.CreateDatabase(ctx, t, test.RepmgrConnString)
	return url, test.ConnectSimple(ctx, t, url)
}

func exec(ctx context.Context, t *testing.T, conn *pgx.Conn, sql string) {
	t.Helper()
	_, err := conn.Exec(ctx, sql)
	is.New(t).NoErr(err)
}

// An existing publication that does not cover a configured table is refused,
// naming the table (before #511 the source started and streamed nothing of
// it).
func TestPublicationCoverage_MissingTable_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	t1 := test.SetupEmptyTestTable(ctx, t, conn)
	t2 := test.SetupEmptyTestTable(ctx, t, conn)
	pub := shortName("pub")
	test.CreatePublication(t, conn, pub, []string{t1})

	err := coverageIterator(ctx, t, url, pub, t1, t2)
	is.True(err != nil)
	is.Equal(CodeOf(err), CodePublicationMismatch)
	is.True(strings.Contains(err.Error(), t2))
	is.True(!strings.Contains(err.Error(), t1+",")) // only the missing table is named

	// A table that does not exist is refused too, and named as such.
	err = coverageIterator(ctx, t, url, pub, t1, "no_such_table")
	is.Equal(CodeOf(err), CodePublicationMismatch)
	is.True(strings.Contains(err.Error(), "no_such_table (does not exist)"))

	// Once the publication covers it, the source starts.
	exec(ctx, t, conn, fmt.Sprintf("ALTER PUBLICATION %q ADD TABLE %q", pub, t2))
	is.NoErr(coverageIterator(ctx, t, url, pub, t1, t2))
}

// A publication that publishes more than the configured tables is accepted
// ("at least", as before #511): a superset, FOR ALL TABLES, FOR TABLES IN
// SCHEMA.
func TestPublicationCoverage_Superset_Accepted(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	t1 := test.SetupEmptyTestTable(ctx, t, conn)
	t2 := test.SetupEmptyTestTable(ctx, t, conn)

	both := shortName("both")
	test.CreatePublication(t, conn, both, []string{t1, t2})
	is.NoErr(coverageIterator(ctx, t, url, both, t1))

	all := shortName("all")
	exec(ctx, t, conn, fmt.Sprintf("CREATE PUBLICATION %q FOR ALL TABLES", all))
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", all)) })
	is.NoErr(coverageIterator(ctx, t, url, all, t1, t2))

	schema := shortName("schema")
	exec(ctx, t, conn, fmt.Sprintf("CREATE PUBLICATION %q FOR TABLES IN SCHEMA public", schema))
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", schema)) })
	is.NoErr(coverageIterator(ctx, t, url, schema, t1, t2))
}

// Partitioned tables: the publication the connector creates for a partitioned
// table covers it, with and without partitions, and so does one that lists
// every leaf partition; one that lists only some of them does not.
func TestPublicationCoverage_PartitionedTable(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	parent := shortName("parent")
	exec(ctx, t, conn, fmt.Sprintf("CREATE TABLE %q (id bigint, key text) PARTITION BY RANGE (id)", parent))

	// No partitions yet: listed nowhere, but a member of the publication.
	is.NoErr(coverageIterator(ctx, t, url, parent+"_p0", parent))

	exec(ctx, t, conn, fmt.Sprintf("CREATE TABLE %q PARTITION OF %q FOR VALUES FROM (0) TO (100)", parent+"_a", parent))
	exec(ctx, t, conn, fmt.Sprintf("CREATE TABLE %q PARTITION OF %q FOR VALUES FROM (100) TO (200)", parent+"_b", parent))
	is.NoErr(coverageIterator(ctx, t, url, parent+"_p1", parent))

	viaRoot := parent + "_root"
	exec(ctx, t, conn, fmt.Sprintf("CREATE PUBLICATION %q FOR TABLE %q WITH (publish_via_partition_root = true)", viaRoot, parent))
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", viaRoot)) })
	is.NoErr(coverageIterator(ctx, t, url, viaRoot, parent))
	is.NoErr(coverageIterator(ctx, t, url, viaRoot, parent+"_a")) // a partition of a published root

	leaves := parent + "_leaves"
	exec(ctx, t, conn, fmt.Sprintf("CREATE PUBLICATION %q FOR TABLE %q, %q", leaves, parent+"_a", parent+"_b"))
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", leaves)) })
	is.NoErr(coverageIterator(ctx, t, url, leaves, parent))

	some := parent + "_some"
	exec(ctx, t, conn, fmt.Sprintf("CREATE PUBLICATION %q FOR TABLE %q", some, parent+"_a"))
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", some)) })
	err := coverageIterator(ctx, t, url, some, parent)
	is.Equal(CodeOf(err), CodePublicationMismatch)
}

// A publication that does not publish DELETE (or INSERT, or UPDATE) is
// refused: Postgres drops those changes before the source sees them.
func TestPublicationCoverage_SkipsDelete_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	t1 := test.SetupEmptyTestTable(ctx, t, conn)
	pub := shortName("pub")
	exec(ctx, t, conn, fmt.Sprintf("CREATE PUBLICATION %q FOR TABLE %q WITH (publish = 'insert, update, truncate')", pub, t1))
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", pub)) })

	err := coverageIterator(ctx, t, url, pub, t1)
	is.True(err != nil)
	is.Equal(CodeOf(err), CodePublicationMismatch)
	is.True(strings.Contains(err.Error(), "does not publish DELETE"))
}
