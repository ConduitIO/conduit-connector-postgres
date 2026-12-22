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

	"github.com/conduitio/conduit-connector-postgres/internal"
	logreplinternal "github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Publication filters (review N6 on #558).
//
// From Postgres 15 a publication can carry a row filter (FOR TABLE t WHERE
// ...) or a column list (FOR TABLE t (a, b)) per table. pgoutput then leaves
// out every row the filter rejects (an UPDATE that leaves the filter is sent
// as a DELETE, one that enters it as an INSERT) and every column not listed,
// before the source sees the change, with no error on either side. The
// coverage check (checkPublicationCoverage) accepts such a publication: the
// table is published. So a filter on a configured table is refused unless
// logrepl.allowPublicationFilters.

const (
	// CodePublicationFiltered: the publication has a row filter or a column
	// list on a configured table.
	CodePublicationFiltered Code = "postgres.source.publication_filtered"
	// CodePublicationFiltersAccepted is the warning of a start that streams
	// from such a publication because logrepl.allowPublicationFilters is set.
	CodePublicationFiltersAccepted Code = "postgres.source.publication_filters_accepted"
)

// minPublicationFilterServerVersion is the first Postgres version with row
// filters and column lists (pg_publication_rel.prqual, prattrs).
const minPublicationFilterServerVersion = 150000

// publicationFiltersQuery reports, for each configured table ($2; $3 is the
// same name as the connector quotes it), whether publication $1 has a row
// filter or a column list on it, on a partition ancestor of it, or on one of
// its partitions. Which of those Postgres applies depends on
// publish_via_partition_root; any of them is reported.
const publicationFiltersQuery = `
SELECT t.name, bool_or(pr.prqual IS NOT NULL), bool_or(pr.prattrs IS NOT NULL)
FROM unnest($2::text[], $3::text[]) WITH ORDINALITY AS t(name, quoted, n)
JOIN pg_catalog.pg_class c ON c.oid = to_regclass(t.quoted)
-- pg_partition_ancestors and pg_partition_tree return no rows for a table
-- that is neither a partition nor partitioned.
CROSS JOIN LATERAL (
	SELECT c.oid AS relid
	UNION SELECT relid FROM pg_partition_ancestors(c.oid)
	UNION SELECT relid FROM pg_partition_tree(c.oid)) r
JOIN pg_catalog.pg_publication_rel pr ON pr.prrelid = r.relid
JOIN pg_catalog.pg_publication p ON p.oid = pr.prpubid AND p.pubname = $1
WHERE pr.prqual IS NOT NULL OR pr.prattrs IS NOT NULL
GROUP BY t.name, t.n
ORDER BY t.n`

// checkPublicationFilters refuses a publication with a row filter or a column
// list on a configured table, unless AllowPublicationFilters, which logs a
// warning on every start instead. Servers before Postgres 15 have neither.
func checkPublicationFilters(ctx context.Context, pool *pgxpool.Pool, c CDCConfig, server logreplinternal.ServerInfo) error {
	if server.Version < minPublicationFilterServerVersion {
		return nil
	}
	filtered, err := filteredTables(ctx, pool, c.PublicationName, c.Tables)
	if err != nil {
		// Fail closed: the check could not say what the publication filters.
		return err
	}
	if len(filtered) == 0 {
		return nil
	}
	// Invariant 3 and 6 (review N6 on #558): Postgres drops the rows a row
	// filter rejects and the columns a column list leaves out before the
	// source sees them; the destination would silently miss them.
	// guard: logrepl-publication-filtered-refused tests=^TestPublicationFilters_RowFilter_Refused$|^TestPublicationFilters_ColumnList_Refused$
	if !c.AllowPublicationFilters {
		return newPublicationFilteredError(c, filtered)
	}
	sdk.Logger(ctx).Warn().
		Str("code", string(CodePublicationFiltersAccepted)).
		Str("publication", c.PublicationName).
		Strs("tables", filtered).
		Msgf("PUBLICATION FILTERS ACCEPTED (logrepl.allowPublicationFilters): publication %q filters the configured "+
			"tables %s. Postgres does not stream the rows its row filters reject or the columns its column lists leave "+
			"out, so the destination never gets them", c.PublicationName, strings.Join(filtered, ", "))
	return nil
}

// filteredTables returns the configured tables publication filters, each
// with what filters it: " (row filter)", " (column list)" or both.
func filteredTables(ctx context.Context, pool *pgxpool.Pool, publication string, tables []string) ([]string, error) {
	quoted := make([]string, len(tables))
	for i, t := range tables {
		quoted[i] = internal.WrapSQLIdent(t)
	}
	rows, err := pool.Query(ctx, publicationFiltersQuery, publication, tables, quoted)
	if err != nil {
		return nil, fmt.Errorf("could not read the row filters and column lists of publication %q: %w", publication, err)
	}
	defer rows.Close()
	var filtered []string
	for rows.Next() {
		var name string
		var rowFilter, columnList bool
		if err := rows.Scan(&name, &rowFilter, &columnList); err != nil {
			return nil, fmt.Errorf("could not read the row filters and column lists of publication %q: %w", publication, err)
		}
		var what []string
		if rowFilter {
			what = append(what, "row filter")
		}
		if columnList {
			what = append(what, "column list")
		}
		filtered = append(filtered, fmt.Sprintf("%s (%s)", name, strings.Join(what, ", ")))
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("could not read the row filters and column lists of publication %q: %w", publication, err)
	}
	return filtered, nil
}

func newPublicationFilteredError(c CDCConfig, filtered []string) *SlotError {
	pub := pgx.Identifier{c.PublicationName}.Sanitize()
	return &SlotError{
		Code: CodePublicationFiltered,
		Path: publicationNamePath,
		Message: fmt.Sprintf("publication %q filters the configured tables %s: Postgres does not stream the rows a row "+
			"filter rejects or the columns a column list leaves out, so the destination would never get them, with no "+
			"error. The connector never creates a filtered publication; this one was made or changed by hand",
			c.PublicationName, strings.Join(filtered, ", ")),
		Fix: fmt.Sprintf("Remove the filters: `ALTER PUBLICATION %s SET TABLE ...` with every table of the publication and "+
			"no WHERE clause or column list (changes the filters dropped before that are not streamed; re-snapshot if "+
			"the destination needs them). Or, if the publication filters on purpose and the destination must not get "+
			"those rows and columns, set `logrepl.allowPublicationFilters: true`. %s", pub, firstStartRefusalNote),
	}
}
