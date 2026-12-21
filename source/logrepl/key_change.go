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
	"slices"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pglogrepl"
)

// ErrorCodeKeyChangeResumeMismatch prefixes the error returned when the source
// starts from the position of a key change's delete (#553) and the first
// change the replication slot delivers is not that key change. The create of
// the key change is still owed, and the stream that should carry it is not the
// one the position was taken from, so the source stops instead of guessing.
const ErrorCodeKeyChangeResumeMismatch = "postgres.source.key_change_resume_mismatch"

// keyChangeValues is what handleUpdate decoded from a key-changing UPDATE.
type keyChangeValues struct {
	oldValues     map[string]any
	oldErr        error // the error of decoding the old tuple, if any
	rawJSONBefore []string
	newValues     map[string]any
	rawJSON       []string
}

// emitKeyChange emits a key-changing UPDATE as two records (#553): a delete of
// the old key, as a DELETE of that row would be emitted (Before is the old row
// under REPLICA IDENTITY FULL, none otherwise), then a create of the new key
// with the new row. Every destination that applies records by key then ends
// with the source's rows; a single update keyed by the new key left the old row
// in all of them but the Postgres destination.
//
// The create has the change's own position, the one the update had. The
// delete's position carries the key just below the change's and
// KeyChangeDelete (buildKeyChangeDeletePosition), so an ack of the delete alone
// resumes with the create.
//
// createOnly is true when the source resumed from this change's delete: only
// the create is emitted.
//
// Both records are built before either is queued, so no error can leave the
// delete delivered without its create.
func (h *CDCHandler) emitKeyChange(ctx context.Context, rel *pglogrepl.RelationMessage, msg *pglogrepl.UpdateMessage, lsn pglogrepl.LSN, v keyChangeValues, createOnly bool) error {
	table := h.tableName(rel)
	// Invariant 3: the delete needs the old key; a key change whose old tuple
	// could not be decoded is not emitted as a create alone.
	// guard: key-change-old-tuple-undecodable tests=^TestCDCHandler_KeyChangeSplit$
	if v.oldErr != nil {
		return fmt.Errorf("failed to decode the old key of an update on table %q that changed its primary key: %w", table, v.oldErr)
	}

	// The delete's postgres.json.raw_bytes covers its key, which comes from the
	// old row, as for a DELETE (handleDelete).
	var deleteRawJSON []string
	for _, c := range h.keyColumnsOf(table) {
		if slices.Contains(v.rawJSONBefore, c) {
			deleteRawJSON = append(deleteRawJSON, c)
		}
	}
	before := h.buildRecordBefore(msg.OldTupleType, v.oldValues)
	rawJSONBefore := v.rawJSONBefore
	if before == nil {
		rawJSONBefore = nil // no Before, nothing in it to name
	}
	h.warnRawJSON(ctx, rel, v.newValues, append(slices.Clone(v.rawJSON), rawJSONBefore...))

	oldKey := h.buildRecordKey(v.oldValues, table)
	// Invariant 3: a delete whose key is missing or NULL matches no row at the
	// destination, and the old row would survive. oldKeyOf already requires a
	// text value for every key column, so this only fires if that changes.
	if err := h.requireDeleteKey(oldKey, table, lsn); err != nil {
		return err
	}

	del := sdk.Util.Source.NewRecordDelete(
		h.buildKeyChangeDeletePosition(lsn),
		h.buildRecordMetadata(rel, deleteRawJSON, rawJSONBefore),
		oldKey,
		before,
	)
	h.attachSchemas(del, table)
	create := sdk.Util.Source.NewRecordCreate(
		h.buildPosition(lsn),
		h.buildRecordMetadata(rel, v.rawJSON, nil),
		h.buildRecordKey(v.newValues, table),
		h.buildRecordPayload(v.newValues),
	)
	h.attachSchemas(create, table)

	if !createOnly {
		h.addToBatch(ctx, del)
	}
	h.addToBatch(ctx, create)
	return nil
}

// keyColumnsOf returns the key columns of table: its composite key columns,
// or its single key column, or none.
func (h *CDCHandler) keyColumnsOf(table string) []string {
	if cols, ok := h.compositeKeys[table]; ok {
		return cols
	}
	if k := h.tableKeys[table]; k != "" {
		return []string{k}
	}
	return nil
}

// buildKeyChangeDeletePosition is the position of the delete of a key change
// (#553): the change key just below the change's own
// (internal.ChangeKey.Predecessor), and KeyChangeDelete.
//
// Invariant 2: the delete's position sits between the record before it and the
// create after it. Its key is at or above the previous record's key (the same
// key when the change is not the first of its transaction, the field then
// tells them apart) and below the create's. Invariant 3: a restart from it
// skips every change before this one and not this one, so the create is
// delivered; a build that does not know the field delivers the whole change
// again.
func (h *CDCHandler) buildKeyChangeDeletePosition(lsn pglogrepl.LSN) opencdc.Position {
	p := h.positionAt(lsn, h.currentChangeKey().Predecessor())
	p.KeyChangeDelete = true
	return p.ToSDKPosition()
}

// takeKeyChangeResume runs for every message the handler is given, before it
// is handled, and acts on the first change (insert, update, delete,
// truncate). After a start from the position of a key change's delete, the first
// change must be that key change: an UPDATE whose key is the successor of the
// position's key. It arms handleUpdate to emit only the create
// (createOnlyAfter). Any other first change stops the source with
// ErrorCodeKeyChangeResumeMismatch. It is a no-op once the first change has
// been seen, and for a start from any other position.
func (h *CDCHandler) takeKeyChangeResume(m pglogrepl.Message, lsn pglogrepl.LSN) error {
	resume := h.resumeKeyChangeDelete
	if !resume.Known() || !isChange(m) {
		return nil
	}
	h.resumeKeyChangeDelete = internal.ChangeKey{}
	cur := h.currentChangeKey()
	// Invariant 3 (#553): the create owed by the position is emitted for
	// exactly the change it belongs to, never for another one.
	// guard: key-change-resume-mismatch tests=^TestCDCHandler_KeyChangeResume$
	if _, update := m.(*pglogrepl.UpdateMessage); !update || cur != resume.Successor() {
		why := fmt.Sprintf("the first change delivered is a %s with change key (%s, %d)", m.Type(), cur.CommitLSN, cur.Seq)
		return keyChangeResumeMismatch(resume, cur, lsn, why)
	}
	h.createOnlyAfter = resume
	return nil
}

// isChange reports whether m is a change, a message the subscription numbers
// in the change key (internal.Subscription).
func isChange(m pglogrepl.Message) bool {
	switch m.(type) {
	case *pglogrepl.InsertMessage, *pglogrepl.UpdateMessage, *pglogrepl.DeleteMessage, *pglogrepl.TruncateMessage:
		return true
	}
	return false
}

// keyChangeResumeMismatch is the ErrorCodeKeyChangeResumeMismatch error.
func keyChangeResumeMismatch(resume, cur internal.ChangeKey, lsn pglogrepl.LSN, why string) error {
	want := resume.Successor()
	return fmt.Errorf("%s: the source resumed from the delete of a key change (an UPDATE that changed a primary key, change key (%s, %d)), "+
		"whose create is still owed, but %s (WAL LSN %s, change key (%s, %d)). "+
		"The replication slot does not deliver the stream the position was taken from. "+
		"Fix: check that the pipeline reads the database and the slot it was started on; "+
		"if the slot was replaced, re-snapshot the table (a new pipeline, or reset the position)",
		ErrorCodeKeyChangeResumeMismatch, want.CommitLSN, want.Seq, why, lsn, cur.CommitLSN, cur.Seq)
}
