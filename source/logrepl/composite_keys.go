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
	"fmt"
	"slices"

	"github.com/conduitio/conduit-connector-postgres/internal"
	"github.com/conduitio/conduit-connector-postgres/source/debezium"
	"github.com/conduitio/conduit-connector-postgres/source/position"
)

// ErrorCodePrimaryKeyChanged prefixes the error returned when the primary key
// of a table is not the one its saved position was written with, at Open
// (ReconcileKeys) or while the pipeline runs (CDCHandler, from the
// key flags of a RelationMessage). Continuing would read the position's key
// values as the values of other columns, or emit records whose key is not
// the table's key, so the source stops (docs/design-documents/
// 20261216-composite-primary-keys.md, sections 6 and 7).
const ErrorCodePrimaryKeyChanged = "postgres.source.primary_key_changed"

// ReconcileKeys compares the key columns the catalog reports with what pos
// says about each captured table and, when they agree, stamps pos with the key
// columns of this run (pos.KeyColumns), dropping the entries of tables that
// are no longer captured.
//
// tableKeys holds the single-column tables and composite the others; a table
// is in one of them. The cases, for a captured table:
//
//   - pos holds a stamp for it that differs from the catalog's columns (a
//     column added, dropped or reordered, or single to composite or back):
//     refused. The order is the pagination order.
//   - pos holds a primary key constraint OID for a table that
//     differs from the catalog's (pkOIDs): refused. The key was dropped and
//     added again, or changed and changed back, since the position was
//     written, which the columns cannot show.
//   - pos holds no stamp, the table is composite, and pos is a non-empty
//     position with no stamp at all (written before this was recorded, or
//     rewritten by an older build): refused. The position cannot say whether
//     the table was single-column when it was written, and the older build
//     refused a composite table, so it either was (a key change) or is new.
//   - pos holds a legacy Snapshots entry for a composite table: refused,
//     every such entry was written for a single-column key.
//   - pos holds a composite snapshot entry of the wrong arity: refused.
//   - anything else: adopted (a new table, a single-column table of an
//     unstamped position, as the older build did).
//
// There is no opt-in: re-snapshotting (a new pipeline or a reset position), or
// removing the table for one start, is the remedy. The error names the table
// and the columns, never a key value.
func ReconcileKeys(pos *position.Position, tables []string, tableKeys map[string]string, composite map[string][]string, pkOIDs map[string]uint32) error {
	next := make(map[string][]string, len(tables))
	var nextOIDs map[string]uint32
	var nextSnap position.CompositeSnapshotPositions
	unstamped := len(pos.KeyColumns) == 0 && pos.ImpliesSlot()

	for _, t := range tables {
		cols := keyColumnsOf(t, tableKeys, composite)
		if cols == nil {
			continue
		}
		_, isComposite := composite[t]

		// Invariant 3: the same columns, but not the same key: it was
		// dropped and added again (or changed and reverted) meanwhile.
		// guard: pk-constraint-changed-at-open tests=^TestReconcileKeys$
		if prev, ok := pos.PKConstraints[t]; ok && prev != pkOIDs[t] {
			return fmt.Errorf("%s: the primary key constraint of table %q (columns %q) is not the one the saved position was written with: "+
				"it was dropped and added again, or changed and changed back, since. Rows written meanwhile may have collided on the old key. "+
				"Fix: re-snapshot the table (a new pipeline, or reset the position); the destination upserts, so re-delivery is idempotent",
				ErrorCodePrimaryKeyChanged, t, cols)
		}

		// Invariant 3: the saved key values are those of other columns.
		// guard: pk-changed-at-open tests=^TestReconcileKeys$
		if prev, ok := pos.KeyColumns[t]; ok && !slices.Equal(prev, cols) {
			return primaryKeyChanged(t, prev, cols)
		}
		if isComposite {
			// Invariant 3: a table that may have been single-column is not
			// resumed as a composite one.
			// guard: unstamped-composite-table tests=^TestReconcileKeys$
			if _, stamped := pos.KeyColumns[t]; !stamped && unstamped {
				return fmt.Errorf("%s: table %q has the composite primary key %q, and the saved position carries no key columns "+
					"(it was written before they were recorded, or by an older build), so it cannot say whether this table was "+
					"captured with a single-column key. "+
					"Fix: re-snapshot (a new pipeline, or reset the position); or, if the table is new to this pipeline or its destination "+
					"was rebuilt for the composite key, remove it from `tables` for one start and add it back. "+
					"That second way does NOT re-snapshot the table on a CDC position, and its records change key shape from then on",
					ErrorCodePrimaryKeyChanged, t, cols)
			}
			// Invariant 3: a legacy entry is one integer; it cannot say where a
			// composite scan stopped.
			// guard: legacy-entry-for-composite-table tests=^TestReconcileKeys$
			if _, ok := pos.Snapshots[t]; ok {
				return fmt.Errorf("%s: table %q now has the composite primary key %q, and the saved position holds a "+
					"snapshot entry of a single-column key for it. "+
					"Fix: re-snapshot the table (a new pipeline, or reset the position); the destination upserts, so "+
					"re-delivery is idempotent",
					ErrorCodePrimaryKeyChanged, t, cols)
			}
			if e, ok := pos.CompositeSnapshots[t]; ok {
				// guard: composite-entry-arity tests=^TestReconcileKeys$
				if err := e.Validate(len(cols)); err != nil {
					return fmt.Errorf("%s: table %q: %w. Fix: re-snapshot the table (a new pipeline, or reset the position)",
						ErrorCodePrimaryKeyChanged, t, err)
				}
				if nextSnap == nil {
					nextSnap = make(position.CompositeSnapshotPositions)
				}
				nextSnap[t] = e
			}
		} else {
			// Invariant 3: a composite snapshot entry is not read for a single-column table.
			// guard: composite-snapshot-for-single-table tests=^TestReconcileKeys$
			if _, ok := pos.CompositeSnapshots[t]; ok {
				return primaryKeyChanged(t, nil, cols)
			}
		}
		next[t] = slices.Clone(cols)
		if oid, ok := pkOIDs[t]; ok {
			if nextOIDs == nil {
				nextOIDs = make(map[string]uint32)
			}
			nextOIDs[t] = oid
		}
	}

	pos.PKConstraints = nextOIDs
	pos.KeyColumns = next
	pos.CompositeSnapshots = nextSnap
	return nil
}

func primaryKeyChanged(table string, was, now []string) error {
	wasText := fmt.Sprintf("%q", was)
	if was == nil {
		wasText = "a composite key"
	}
	return fmt.Errorf("%s: the primary key of table %q is %q, and the saved position was written with %s. "+
		"The saved key values would be read as the values of other columns. "+
		"Fix: restore the primary key, or re-snapshot the table (a new pipeline, or reset the position); "+
		"the destination upserts, so re-delivery is idempotent",
		ErrorCodePrimaryKeyChanged, table, now, wasText)
}

// keyColumnsOf returns the key columns of table in key order: the composite
// key, or the single key column, or nil when the table has none.
func keyColumnsOf(table string, tableKeys map[string]string, composite map[string][]string) []string {
	if cols, ok := composite[table]; ok {
		return cols
	}
	if k := tableKeys[table]; k != "" {
		return []string{k}
	}
	return nil
}

// compositeRowRef names a row by its key columns and a salted hash, never by a value.
func compositeRowRef(cols []string, values map[string]any) string {
	m := make(map[string]any, len(cols))
	for _, c := range cols {
		m[c] = values[c]
	}
	return internal.RowRef(m)
}

// DefaultSessionParams are the run-time parameters of the default mode's
// replication connection: the text forms pgx decodes (ISO dates, postgres
// intervals), exact floats and hex bytea. They are the Debezium mode's
// settings (debezium.ReplicationSessionParams) except TimeZone and
// lc_monetary, which would change what existing pipelines emit.
func DefaultSessionParams() map[string]string {
	all := debezium.ReplicationSessionParams()
	out := make(map[string]string, 4)
	for _, k := range []string{"DateStyle", "IntervalStyle", "extra_float_digits", "bytea_output"} {
		out[k] = all[k]
	}
	return out
}
