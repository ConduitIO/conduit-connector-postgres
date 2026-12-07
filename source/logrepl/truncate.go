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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TRUNCATE (#344, docs/design-documents/20261206-truncate-fail-closed.md).

// CodePublicationSkipsTruncate: the publication does not publish TRUNCATE
// (publish without "truncate"), so Postgres drops every TRUNCATE of its tables
// before the source can see it, and logrepl.allowTruncateSkip is not set.
const CodePublicationSkipsTruncate Code = "postgres.source.publication_skips_truncate"

// checkPublicationTruncate refuses a publication that does not publish
// TRUNCATE unless logrepl.allowTruncateSkip. The connector creates its
// publications publishing everything; a publication someone else created, or
// altered, may not. A publication that does not exist is not refused here:
// the stream fails on it.
func checkPublicationTruncate(ctx context.Context, pool *pgxpool.Pool, c CDCConfig) error {
	if c.AllowTruncateSkip {
		return nil
	}
	var publishes bool
	err := pool.QueryRow(ctx, "SELECT pubtruncate FROM pg_catalog.pg_publication WHERE pubname = $1",
		c.PublicationName).Scan(&publishes)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		// Fail closed: the check could not say whether TRUNCATEs reach the
		// source.
		return fmt.Errorf("could not read whether publication %q publishes TRUNCATE: %w", c.PublicationName, err)
	}
	// Invariant 3 (#344): a publication without "truncate" drops TRUNCATEs
	// silently on the server, and the destination keeps the removed rows.
	// guard: logrepl-publication-skips-truncate-refused tests=^TestSource_Truncate_PublicationWithoutTruncateRefused$ pkgs=./
	if !publishes {
		return &SlotError{
			Code: CodePublicationSkipsTruncate,
			Path: allowTruncateSkipPath,
			Message: fmt.Sprintf("publication %q does not publish TRUNCATE, so Postgres drops every TRUNCATE of its tables "+
				"before the source sees it, and the removed rows would stay in the destination", c.PublicationName),
			Fix: fmt.Sprintf("Make it publish TRUNCATE: `ALTER PUBLICATION %s SET (publish = 'insert, update, delete, truncate')`. "+
				"The source then stops at a TRUNCATE with postgres.source.truncate_refused, so it can be repaired. Or accept "+
				"the loss with `logrepl.allowTruncateSkip: true`", pgx.Identifier{c.PublicationName}.Sanitize()),
		}
	}
	return nil
}
