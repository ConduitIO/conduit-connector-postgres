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
	"errors"
	"fmt"
	"strings"

	"github.com/conduitio/conduit-connector-postgres/internal"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Publication coverage (#511, review F1 on #558).
//
// The connector creates its publication only when none of that name exists,
// and then uses an existing one as it is: one left by a deleted source (a
// delete keeps the publication while any logical slot remains in the
// database, or when it cannot prove it created it), one another source uses,
// or one made by hand. pgoutput streams only what the publication publishes,
// so a configured table the publication does not cover, or an operation it
// does not publish, is a change the source never sees, with no error on
// either side.
//
// The rule is "at least": every configured table must be published, with
// INSERT, UPDATE and DELETE (TRUNCATE has its own check and opt-in,
// checkPublicationTruncate). A publication that publishes more tables is
// accepted, as before: the source names their records "<schema>.<table>"
// (CDCHandler.tableName), it loses nothing, and a FOR ALL TABLES or FOR
// TABLES IN SCHEMA publication, or one shared on purpose, keeps working.

// CodePublicationMismatch: the publication exists and does not publish every
// change of the configured tables.
const CodePublicationMismatch Code = "postgres.source.publication_mismatch"

// tablesPath is the config path of the tables setting.
const tablesPath = "tables"

// publicationCoverageQuery reports, for each configured table ($2; $3 is
// the same name as the connector quotes it), whether it exists and whether publication $1
// publishes its changes:
//
//   - it, or a partition ancestor of it, is listed in pg_publication_tables
//     (which resolves FOR ALL TABLES, FOR TABLES IN SCHEMA and
//     publish_via_partition_root, and leaves out what cannot be published,
//     such as unlogged tables);
//   - it, or a partition ancestor, is a member of the publication
//     (pg_publication_rel): a partitioned table with no partitions yet is
//     listed nowhere but is published;
//   - it is partitioned and every one of its leaf partitions is listed (a
//     publication without publish_via_partition_root lists the leaves).
const publicationCoverageQuery = `
WITH listed AS (
	SELECT to_regclass(format('%I.%I', schemaname, tablename))::oid AS relid
	FROM pg_catalog.pg_publication_tables WHERE pubname = $1
), pub AS (
	SELECT oid FROM pg_catalog.pg_publication WHERE pubname = $1
)
SELECT t.name, c.oid IS NOT NULL,
	coalesce(
		EXISTS (SELECT 1 FROM listed l WHERE l.relid = ANY (anc.ids))
		OR EXISTS (SELECT 1 FROM pg_catalog.pg_publication_rel pr JOIN pub ON pr.prpubid = pub.oid
			WHERE pr.prrelid = ANY (anc.ids))
		OR (EXISTS (SELECT 1 FROM pg_partition_tree(c.oid) x WHERE x.isleaf)
			AND NOT EXISTS (SELECT 1 FROM pg_partition_tree(c.oid) x
				WHERE x.isleaf AND NOT EXISTS (SELECT 1 FROM listed l WHERE l.relid = x.relid))),
		false)
FROM unnest($2::text[], $3::text[]) WITH ORDINALITY AS t(name, quoted, n)
LEFT JOIN pg_catalog.pg_class c ON c.oid = to_regclass(t.quoted)
-- pg_partition_ancestors returns no rows for a table that is not a partition.
CROSS JOIN LATERAL (SELECT array_agg(relid) AS ids FROM (
	SELECT c.oid AS relid UNION SELECT relid FROM pg_partition_ancestors(c.oid)) s) anc
ORDER BY t.n`

// checkPublicationCoverage refuses a publication that does not publish every
// change of the configured tables. A publication that does not exist is not
// refused here: the stream fails on it.
func checkPublicationCoverage(ctx context.Context, pool *pgxpool.Pool, c CDCConfig) error {
	var insert, update, del bool
	err := pool.QueryRow(ctx, "SELECT pubinsert, pubupdate, pubdelete FROM pg_catalog.pg_publication WHERE pubname = $1",
		c.PublicationName).Scan(&insert, &update, &del)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		// Fail closed: the check could not say what the publication streams.
		return fmt.Errorf("could not read what publication %q publishes: %w", c.PublicationName, err)
	}
	var skipped []string
	for _, op := range []struct {
		name      string
		published bool
	}{{"INSERT", insert}, {"UPDATE", update}, {"DELETE", del}} {
		if !op.published {
			skipped = append(skipped, op.name)
		}
	}
	// Invariant 3 (#511): Postgres drops an operation the publication does
	// not publish before the source sees it.
	// guard: logrepl-publication-skips-operation-refused tests=^TestPublicationCoverage_SkipsDelete_Refused$
	if len(skipped) > 0 {
		return &SlotError{
			Code: CodePublicationMismatch,
			Path: publicationNamePath,
			Message: fmt.Sprintf("publication %q does not publish %s, so Postgres drops those changes of its tables before "+
				"the source sees them, with no error", c.PublicationName, strings.Join(skipped, ", ")),
			Fix: fmt.Sprintf("Make it publish every operation: `ALTER PUBLICATION %s SET (publish = 'insert, update, delete, truncate')`, "+
				"then start the source again. %s", pgx.Identifier{c.PublicationName}.Sanitize(), firstStartRefusalNote),
		}
	}

	missing, err := uncoveredTables(ctx, pool, c.PublicationName, c.Tables)
	if err != nil {
		return err
	}
	// Invariant 3 (#511): a configured table the publication does not cover
	// streams nothing, and the source would run as if it had no changes.
	// guard: logrepl-publication-coverage-refused tests=^TestPublicationCoverage_MissingTable_Refused$|^TestPublicationCoverage_RecreatedOnOtherTable_Refused$ pkgs=./
	if len(missing) > 0 {
		return newPublicationMismatchError(c, missing)
	}
	return nil
}

// uncoveredTables returns the configured tables publication does not
// publish, each with " (does not exist)" when there is no such table.
func uncoveredTables(ctx context.Context, pool *pgxpool.Pool, publication string, tables []string) ([]string, error) {
	quoted := make([]string, len(tables))
	for i, t := range tables {
		quoted[i] = internal.WrapSQLIdent(t)
	}
	rows, err := pool.Query(ctx, publicationCoverageQuery, publication, tables, quoted)
	if err != nil {
		return nil, fmt.Errorf("could not read which tables publication %q publishes: %w", publication, err)
	}
	defer rows.Close()
	var missing []string
	for rows.Next() {
		var name string
		var exists, covered bool
		if err := rows.Scan(&name, &exists, &covered); err != nil {
			return nil, fmt.Errorf("could not read which tables publication %q publishes: %w", publication, err)
		}
		switch {
		case !exists:
			missing = append(missing, name+" (does not exist)")
		case !covered:
			missing = append(missing, name)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("could not read which tables publication %q publishes: %w", publication, err)
	}
	return missing, nil
}

func newPublicationMismatchError(c CDCConfig, missing []string) *SlotError {
	return &SlotError{
		Code: CodePublicationMismatch,
		Path: publicationNamePath,
		Message: fmt.Sprintf("publication %q already exists and does not publish the configured tables %s (%s): Postgres "+
			"streams nothing of them, so the source would see none of their changes, with no error. The connector creates "+
			"a publication only when none of that name exists; this one was left by a deleted source, belongs to another "+
			"source, or was made by hand", c.PublicationName, strings.Join(missing, ", "), tablesPath),
		Fix: fmt.Sprintf("Either add the tables to it: `ALTER PUBLICATION %s ADD TABLE ...` (changes made to them before "+
			"that are not streamed; re-snapshot if the destination needs them). Or, for a source that has not saved a "+
			"position yet, set `%s` to a name no other source uses, and the connector creates a publication for exactly "+
			"its tables. If nothing else uses this publication, you can also drop it (DROP PUBLICATION %s) and start "+
			"again. %s", pgx.Identifier{c.PublicationName}.Sanitize(), publicationNamePath, pgx.Identifier{c.PublicationName}.Sanitize(), firstStartRefusalNote),
	}
}
