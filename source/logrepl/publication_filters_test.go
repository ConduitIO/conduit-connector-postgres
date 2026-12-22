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
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/dbzoffset"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/test"
	"github.com/jackc/pgx/v5"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
)

// Publication filters (review N6 on #558). Each test runs in a database of
// its own, like the coverage tests.

// filtersIterator starts a CDC iterator on table with publication pub (and a
// slot of the same name), with logrepl.allowPublicationFilters set to allow,
// and tears it down. It returns the start's log and error.
func filtersIterator(ctx context.Context, t *testing.T, url, pub string, allow bool, table string) (string, error) {
	t.Helper()
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: pub, PublicationName: pub})
	})
	var logs bytes.Buffer
	lctx := zerolog.New(&logs).WithContext(ctx)
	i, err := NewCDCIterator(lctx, pool, CDCConfig{
		Tables: []string{table}, TableKeys: map[string]string{table: "id"}, PublicationName: pub, SlotName: pub,
		BatchSize: 2, OwnerID: "conn-a", AllowPublicationFilters: allow,
	})
	if err == nil {
		is.New(t).NoErr(i.Teardown(ctx))
	}
	return logs.String(), err
}

// requireFilterServer skips on a server without row filters and column lists
// (before Postgres 15); the suite's default server is 17.
func requireFilterServer(ctx context.Context, t *testing.T, url string) {
	t.Helper()
	server, err := internal.ReadServerInfo(ctx, test.ConnectPool(ctx, t, url))
	is.New(t).NoErr(err)
	if server.Version < minPublicationFilterServerVersion {
		t.Skipf("Postgres %d has no publication row filters or column lists", server.Version)
	}
}

func filteredPublication(ctx context.Context, t *testing.T, conn *pgx.Conn, ddl string) string {
	t.Helper()
	pub := shortName("pub")
	exec(ctx, t, conn, fmt.Sprintf("CREATE PUBLICATION %q "+ddl, pub))
	t.Cleanup(func() { _, _ = conn.Exec(context.Background(), fmt.Sprintf("DROP PUBLICATION IF EXISTS %q", pub)) })
	return pub
}

// A row filter on a configured table is refused: Postgres would not stream
// the rows it rejects. Before, the coverage check accepted it and the source
// started.
func TestPublicationFilters_RowFilter_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	requireFilterServer(ctx, t, url)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pub := filteredPublication(ctx, t, conn, fmt.Sprintf("FOR TABLE %q WHERE (id > 100)", table))

	_, err := filtersIterator(ctx, t, url, pub, false, table)
	is.True(err != nil)
	is.Equal(CodeOf(err), CodePublicationFiltered)
	is.True(strings.Contains(err.Error(), table+" (row filter)"))
}

// A column list on a configured table is refused: Postgres would not stream
// the columns it leaves out.
func TestPublicationFilters_ColumnList_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	requireFilterServer(ctx, t, url)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pub := filteredPublication(ctx, t, conn, fmt.Sprintf("FOR TABLE %q (id, key)", table))

	_, err := filtersIterator(ctx, t, url, pub, false, table)
	is.True(err != nil)
	is.Equal(CodeOf(err), CodePublicationFiltered)
	is.True(strings.Contains(err.Error(), table+" (column list)"))
}

// A filter on a partition of a configured partitioned table is refused too:
// which filter Postgres applies depends on publish_via_partition_root.
func TestPublicationFilters_PartitionFilter_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	requireFilterServer(ctx, t, url)
	parent := shortName("parent")
	exec(ctx, t, conn, fmt.Sprintf("CREATE TABLE %q (id bigint PRIMARY KEY, key text) PARTITION BY RANGE (id)", parent))
	exec(ctx, t, conn, fmt.Sprintf("CREATE TABLE %q PARTITION OF %q FOR VALUES FROM (0) TO (100)", parent+"_a", parent))
	exec(ctx, t, conn, fmt.Sprintf("CREATE TABLE %q PARTITION OF %q FOR VALUES FROM (100) TO (200)", parent+"_b", parent))
	pub := filteredPublication(ctx, t, conn, fmt.Sprintf("FOR TABLE %q WHERE (id > 10), %q", parent+"_a", parent+"_b"))

	_, err := filtersIterator(ctx, t, url, pub, false, parent)
	is.Equal(CodeOf(err), CodePublicationFiltered)
}

// With logrepl.allowPublicationFilters the source starts, and the start logs
// a warning naming the filtered table.
func TestPublicationFilters_Allowed_Warns(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	requireFilterServer(ctx, t, url)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pub := filteredPublication(ctx, t, conn, fmt.Sprintf("FOR TABLE %q (id, key) WHERE (id > 100)", table))

	logs, err := filtersIterator(ctx, t, url, pub, true, table)
	is.NoErr(err)
	is.True(strings.Contains(logs, string(CodePublicationFiltersAccepted)))
	is.True(strings.Contains(logs, table+" (row filter, column list)"))
}

// A publication with no filter on the configured table is accepted, even when
// it filters another table.
func TestPublicationFilters_OtherTableFiltered_Accepted(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	requireFilterServer(ctx, t, url)
	t1 := test.SetupEmptyTestTable(ctx, t, conn)
	t2 := test.SetupEmptyTestTable(ctx, t, conn)
	pub := filteredPublication(ctx, t, conn, fmt.Sprintf("FOR TABLE %q, %q WHERE (id > 100)", t1, t2))

	logs, err := filtersIterator(ctx, t, url, pub, false, t1)
	is.NoErr(err)
	is.True(!strings.Contains(logs, string(CodePublicationFiltersAccepted)))
}

// Review R5 on #558: the filter check runs in import mode too, which skips the
// coverage check (the import preflight checks the tables). Moving the filter
// check after the import return would make an import stream silently through
// a filtered publication.
func TestPublicationFilters_ImportMode_Refused(t *testing.T) {
	is := is.New(t)
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	requireFilterServer(ctx, t, url)
	pool := test.ConnectPool(ctx, t, url)
	server, err := internal.ReadServerInfo(ctx, pool)
	is.NoErr(err)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pub := filteredPublication(ctx, t, conn, fmt.Sprintf("FOR TABLE %q WHERE (id > 100)", table))

	err = ensurePublication(ctx, pool, CDCConfig{
		Tables: []string{table}, PublicationName: pub, Import: &dbzoffset.Import{},
	}, server)
	is.Equal(CodeOf(err), CodePublicationFiltered)
}

// Review R5 on #558: logrepl.allowPublicationFilters reaches the CDC iterator
// through the combined iterator's config; without it the start is refused,
// with it the start succeeds and warns.
func TestPublicationFilters_CombinedConfigWiring(t *testing.T) {
	ctx := test.Context(t)
	url, conn := coverageSetup(ctx, t)
	requireFilterServer(ctx, t, url)
	table := test.SetupEmptyTestTable(ctx, t, conn)
	pub := filteredPublication(ctx, t, conn, fmt.Sprintf("FOR TABLE %q WHERE (id > 100)", table))
	pool := test.ConnectPool(ctx, t, url)
	t.Cleanup(func() {
		_ = forceCleanup(context.Background(), CleanupConfig{URL: url, SlotName: pub, PublicationName: pub})
	})
	for _, allow := range []bool{false, true} {
		is := is.New(t)
		// The combined iterator logs from its goroutines too, also after
		// Teardown returns.
		logs := &syncBuffer{}
		lctx := zerolog.New(logs).WithContext(ctx)
		it, err := NewCombinedIterator(lctx, pool, Config{
			Position: opencdc.Position{}, Tables: []string{table}, TableKeys: map[string]string{table: "id"},
			PublicationName: pub, SlotName: pub, OwnerID: "conn-a", AllowPublicationFilters: allow,
		})
		if !allow {
			is.Equal(CodeOf(err), CodePublicationFiltered)
			continue
		}
		is.NoErr(err)
		is.NoErr(it.Teardown(ctx))
		is.True(strings.Contains(logs.String(), string(CodePublicationFiltersAccepted)))
	}
}
