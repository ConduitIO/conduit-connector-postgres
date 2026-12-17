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

package internal

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrNoPrimaryKey is returned by PrimaryKeyColumns for a table without a
// primary key.
var ErrNoPrimaryKey = errors.New("no table keys found")

// Queryer is the subset of pgx PrimaryKeyColumns needs. *pgxpool.Pool,
// *pgx.Conn and pgx.Tx satisfy it.
type Queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// primaryKeyQuery returns the key columns of a primary key in key order
// (pg_index.indkey order, not attnum order) and the OID of its constraint.
// Only key columns count: the INCLUDE columns of a primary key are in indkey
// but are not part of the key, and Postgres does not send them in the old
// tuple of a delete (indnkeyatts). indnkeyatts is read through to_jsonb
// because it exists from Postgres 11; a direct reference would fail for every
// table on Postgres 10, where every column is a key column (indnatts).
//
// The constraint OID changes when the primary key is dropped and added again,
// even with the same columns, and stays when its index is rebuilt (REINDEX
// CONCURRENTLY changes the index OID, not the constraint's): it tells a
// primary key that was changed and changed back from the one a run started
// with (design document 20261216-composite-primary-keys.md, section 7).
const primaryKeyQuery = `SELECT a.attname, c.oid, c.condeferrable FROM pg_index i
	JOIN pg_constraint c ON c.conrelid = i.indrelid AND c.contype = 'p'
	CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
	JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
	WHERE i.indrelid = $1::regclass AND i.indisprimary
	AND k.ord <= COALESCE((to_jsonb(i)->>'indnkeyatts')::int, i.indnatts)
	ORDER BY k.ord`

// PrimaryKey is a table's primary key.
type PrimaryKey struct {
	// Columns are the key columns, in key order.
	Columns []string
	// ConstraintOID is the OID of the primary key constraint (pg_constraint).
	ConstraintOID uint32
	// Deferrable is pg_constraint.condeferrable. The rows of a statement are
	// only unique at its end then, so a key shifted in place (UPDATE t SET id =
	// id + 1) passes through keys that are still taken.
	Deferrable bool
}

// ReadPrimaryKey returns the primary key of the relation named by regclass (a
// quoted name, or the decimal text of an OID). It wraps ErrNoPrimaryKey when
// there is none.
func ReadPrimaryKey(ctx context.Context, q Queryer, regclass string) (PrimaryKey, error) {
	rows, err := q.Query(ctx, primaryKeyQuery, regclass)
	if err != nil {
		return PrimaryKey{}, fmt.Errorf("failed to query table keys: %w", err)
	}
	defer rows.Close()

	var pk PrimaryKey
	for rows.Next() {
		var col string
		if err := rows.Scan(&col, &pk.ConstraintOID, &pk.Deferrable); err != nil {
			return PrimaryKey{}, fmt.Errorf("failed to scan row: %w", err)
		}
		pk.Columns = append(pk.Columns, col)
	}
	if err := rows.Err(); err != nil {
		return PrimaryKey{}, fmt.Errorf("query failed: %w", err)
	}
	if len(pk.Columns) == 0 {
		return PrimaryKey{}, fmt.Errorf("%w: %w", ErrNoPrimaryKey, pgx.ErrNoRows)
	}
	return pk, nil
}

// PrimaryKeyColumns returns the key columns of ReadPrimaryKey.
func PrimaryKeyColumns(ctx context.Context, q Queryer, regclass string) ([]string, error) {
	pk, err := ReadPrimaryKey(ctx, q, regclass)
	return pk.Columns, err
}
