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
	"math"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/conduitio/conduit-connector-postgres/source/schema"
	"github.com/conduitio/conduit-connector-postgres/source/types"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/matryer/is"
	"pgregory.net/rapid"
)

// newKeyChangeTestHandler is newBeforeTestHandler with room for the two
// records of a key change in its output channel, and a change key.
func newKeyChangeTestHandler(ctx context.Context, t *testing.T, withAvro bool, key internal.ChangeKey) (*CDCHandler, chan []opencdc.Record) {
	t.Helper()
	name := fmt.Sprintf("key_change_test_%d", beforeTestRelationSeq.Add(1))
	rs := internal.NewRelationSet()
	rs.Add(&pglogrepl.RelationMessage{
		RelationID:   1,
		RelationName: name,
		ColumnNum:    3,
		Columns: []*pglogrepl.RelationMessageColumn{
			{Name: "id", DataType: pgtype.Int8OID, Flags: 1},
			{Name: "i", DataType: pgtype.Int4OID},
			{Name: "t", DataType: pgtype.TextOID},
		},
	})
	ch := make(chan []opencdc.Record, 4)
	h := NewCDCHandler(ctx, rs, map[string]string{name: "id"}, ch, withAvro, 1, time.Hour, position.Position{}, SchemaDriftPolicyHalt)
	h.loadNotNull = func(context.Context, uint32) (schema.NotNull, error) {
		return schema.NotNull{"id": true, "i": false, "t": false}, nil
	}
	h.changeKey = func() internal.ChangeKey { return key }
	return h, ch
}

// drainKeyChange returns every record the handler queued, in order.
func drainKeyChange(ch chan []opencdc.Record) []opencdc.Record {
	var out []opencdc.Record
	for {
		select {
		case recs := <-ch:
			out = append(out, recs...)
		default:
			return out
		}
	}
}

func parsePos(t *testing.T, p opencdc.Position) position.Position {
	t.Helper()
	pp, err := position.ParseSDKPosition(p)
	if err != nil {
		t.Fatal(err)
	}
	return pp
}

// TestCDCHandler_KeyChangeSplit (#553): an UPDATE that changes the primary key
// is emitted as a delete of the old key and then a create of the new key, under
// DEFAULT ('K' old tuple) and FULL ('O'), with and without Avro, and both
// records pass the SDK's encoding middleware. Neither carries the old key in
// metadata: the delete is the old key. The create has the change's position,
// the delete the key just below it with KeyChangeDelete.
func TestCDCHandler_KeyChangeSplit(t *testing.T) {
	keyOnly := tuple(txt("1"), null(), null())
	full := tuple(txt("1"), txt("10"), txt("a"))
	newRow := tuple(txt("2"), txt("11"), txt("b"))

	for _, tc := range []struct {
		name       string
		typ        uint8
		old        *pglogrepl.TupleData
		wantBefore opencdc.Data
	}{
		{"default", pglogrepl.UpdateMessageTupleTypeKey, keyOnly, nil},
		{"full", pglogrepl.UpdateMessageTupleTypeOld, full, opencdc.StructuredData{"id": int64(1), "i": int32(10), "t": "a"}},
	} {
		for _, seq := range []uint64{1, 3} {
			for _, withAvro := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/seq=%d/avro=%v", tc.name, seq, withAvro), func(t *testing.T) {
					ctx := context.Background()
					is := is.New(t)
					key := internal.ChangeKey{CommitLSN: 0x5000, Seq: seq}
					h, ch := newKeyChangeTestHandler(ctx, t, withAvro, key)

					_, err := h.Handle(ctx, &pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: tc.typ, OldTuple: tc.old, NewTuple: newRow}, 0x4f00)
					is.NoErr(err)
					recs := drainKeyChange(ch)
					is.Equal(len(recs), 2)
					del, create := recs[0], recs[1]

					is.Equal(del.Operation, opencdc.OperationDelete)
					is.Equal(del.Key, opencdc.Data(opencdc.StructuredData{"id": int64(1)}))
					is.Equal(del.Payload.Before, tc.wantBefore)
					is.Equal(del.Payload.After, nil)
					is.Equal(create.Operation, opencdc.OperationCreate)
					is.Equal(create.Key, opencdc.Data(opencdc.StructuredData{"id": int64(2)}))
					is.Equal(create.Payload.After, opencdc.Data(opencdc.StructuredData{"id": int64(2), "i": int32(11), "t": "b"}))
					is.Equal(create.Payload.Before, nil)
					for _, r := range recs {
						_, hasOld := r.Metadata[types.MetadataOldKey]
						_, hasCheck := r.Metadata[types.MetadataKeyCheck]
						is.True(!hasOld && !hasCheck)
					}

					dp, cp := parsePos(t, del.Position), parsePos(t, create.Position)
					is.True(dp.KeyChangeDelete)
					is.True(!cp.KeyChangeDelete)
					is.Equal(cp.TxSeq, seq)
					want := key.Predecessor()
					is.Equal(dp.TxSeq, want.Seq)
					is.Equal(dp.TxCommitLSN, formatLSN(want.CommitLSN))
					is.Equal(dp.LastLSN, cp.LastLSN)
					is.True(!bytes.Equal(del.Position, create.Position))

					_, err = sdk.SourceWithEncoding{}.Wrap(&staticSource{recs: recs}).ReadN(ctx, 2)
					is.NoErr(err)
				})
			}
		}
	}

	t.Run("an old tuple that cannot be decoded stops the source", func(t *testing.T) {
		ctx := context.Background()
		is := is.New(t)
		h, ch := newKeyChangeTestHandler(ctx, t, false, internal.ChangeKey{CommitLSN: 0x5000, Seq: 1})
		// The key text is sent, so the change is seen, but it is no int8.
		_, err := h.Handle(ctx, &pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: pglogrepl.UpdateMessageTupleTypeKey,
			OldTuple: tuple(txt("one"), null(), null()), NewTuple: newRow}, 0x4f00)
		is.True(err != nil)
		is.True(strings.Contains(err.Error(), "failed to decode the old key"))
		is.Equal(len(drainKeyChange(ch)), 0) // not a create alone
	})

	t.Run("an update that keeps the key is one update", func(t *testing.T) {
		ctx := context.Background()
		is := is.New(t)
		h, ch := newKeyChangeTestHandler(ctx, t, false, internal.ChangeKey{CommitLSN: 0x5000, Seq: 1})
		_, err := h.Handle(ctx, &pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: pglogrepl.UpdateMessageTupleTypeOld,
			OldTuple: full, NewTuple: tuple(txt("1"), txt("11"), txt("b"))}, 0x4f00)
		is.NoErr(err)
		recs := drainKeyChange(ch)
		is.Equal(len(recs), 1)
		is.Equal(recs[0].Operation, opencdc.OperationUpdate)
		is.True(!parsePos(t, recs[0].Position).KeyChangeDelete)
	})
}

// TestCDCHandler_KeyChangeResume (#553): after a start from the position of a
// key change's delete, the first change delivered must be that key change, and
// only its create is emitted. Any other first change stops the source with
// ErrorCodeKeyChangeResumeMismatch and emits nothing.
func TestCDCHandler_KeyChangeResume(t *testing.T) {
	keyChange := &pglogrepl.UpdateMessage{RelationID: 1, OldTupleType: pglogrepl.UpdateMessageTupleTypeKey,
		OldTuple: tuple(txt("1"), null(), null()), NewTuple: tuple(txt("2"), txt("11"), txt("b"))}
	sameKey := &pglogrepl.UpdateMessage{RelationID: 1, NewTuple: tuple(txt("2"), txt("12"), txt("c"))}
	insert := &pglogrepl.InsertMessage{RelationID: 1, Tuple: tuple(txt("3"), txt("1"), txt("x"))}

	for _, tc := range []struct {
		name    string
		resume  internal.ChangeKey
		cur     internal.ChangeKey
		msg     pglogrepl.Message
		wantErr bool
	}{
		{"the key change, mid-transaction", internal.ChangeKey{CommitLSN: 0x5000, Seq: 2}, internal.ChangeKey{CommitLSN: 0x5000, Seq: 3}, keyChange, false},
		{"the key change, first of its transaction", internal.ChangeKey{CommitLSN: 0x4fff, Seq: math.MaxUint64}, internal.ChangeKey{CommitLSN: 0x5000, Seq: 1}, keyChange, false},
		{"another change key", internal.ChangeKey{CommitLSN: 0x5000, Seq: 2}, internal.ChangeKey{CommitLSN: 0x5000, Seq: 4}, keyChange, true},
		{"a later transaction", internal.ChangeKey{CommitLSN: 0x4fff, Seq: math.MaxUint64}, internal.ChangeKey{CommitLSN: 0x6000, Seq: 1}, keyChange, true},
		{"an insert", internal.ChangeKey{CommitLSN: 0x5000, Seq: 2}, internal.ChangeKey{CommitLSN: 0x5000, Seq: 3}, insert, true},
		{"an update that keeps the key", internal.ChangeKey{CommitLSN: 0x5000, Seq: 2}, internal.ChangeKey{CommitLSN: 0x5000, Seq: 3}, sameKey, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			is := is.New(t)
			h, ch := newKeyChangeTestHandler(ctx, t, false, tc.cur)
			h.resumeKeyChangeDelete = tc.resume

			_, err := h.Handle(ctx, tc.msg, 0x4f00)
			recs := drainKeyChange(ch)
			if tc.wantErr {
				is.True(err != nil)
				is.True(strings.HasPrefix(err.Error(), "logrepl handler update: "+ErrorCodeKeyChangeResumeMismatch+": ") ||
					strings.HasPrefix(err.Error(), ErrorCodeKeyChangeResumeMismatch+": "))
				is.Equal(len(recs), 0)
				return
			}
			is.NoErr(err)
			is.Equal(len(recs), 1)
			is.Equal(recs[0].Operation, opencdc.OperationCreate)
			is.Equal(recs[0].Key, opencdc.Data(opencdc.StructuredData{"id": int64(2)}))

			// Only the first change is matched: the next key change of the
			// stream is emitted in full.
			h.changeKey = func() internal.ChangeKey { return tc.cur.Successor() }
			_, err = h.Handle(ctx, keyChange, 0x4f10)
			is.NoErr(err)
			is.Equal(len(drainKeyChange(ch)), 2)
		})
	}
}

// keyChangeRecord is one record of a drawn stream: the change it comes from,
// and whether it is the delete of a key change.
type keyChangeRecord struct {
	change int
	delete bool
	pos    opencdc.Position
}

// TestCDCPosition_PropertyKeyChangePair checks invariants 2 and 3 for streams
// in which some changes are key changes, emitted as a delete and a create
// (#553). Through the serialized positions:
//
//   - every record's position is distinct, and in stream order the change keys
//     never decrease, and increase except from a record to the delete after it
//     (same key, the delete has KeyChangeDelete);
//   - resumed by this build from any record's position, exactly the records
//     after it are emitted again: no loss, no duplicate;
//   - resumed with the field ignored, as v0.28.2 and earlier read it, the
//     same changes are delivered again, and the only one more is the change
//     whose delete the position is (that build emits it whole, as one update).
//     A duplicate, never a gap.
func TestCDCPosition_PropertyKeyChangePair(t *testing.T) { //nolint:gocyclo // one stream, three properties
	rapid.Check(t, func(t *rapid.T) {
		keys := streamKeys(t)
		// A commit LSN of 1 has no predecessor key (commit LSN 0 is unknown).
		// Real commit LSNs are far above it; a delete there would carry no
		// key and resume by the legacy rule, which delivers the whole change.
		for i := range keys {
			keys[i].CommitLSN++
		}
		isKeyChange := make([]bool, len(keys))
		for i := range keys {
			isKeyChange[i] = rapid.Bool().Draw(t, "key change")
		}

		var cur internal.ChangeKey
		h := &CDCHandler{changeKey: func() internal.ChangeKey { return cur }}
		var recs []keyChangeRecord
		for i, k := range keys {
			cur = k
			lsn := pglogrepl.LSN(rapid.Uint64Range(1, math.MaxUint64).Draw(t, "change lsn"))
			if isKeyChange[i] {
				recs = append(recs, keyChangeRecord{change: i, delete: true, pos: h.buildKeyChangeDeletePosition(lsn)})
			}
			recs = append(recs, keyChangeRecord{change: i, pos: h.buildPosition(lsn)})
		}

		parsed := make([]position.Position, len(recs))
		for i, r := range recs {
			p, err := position.ParseSDKPosition(r.pos)
			if err != nil {
				t.Fatal(err)
			}
			parsed[i] = p
			if p.KeyChangeDelete != r.delete {
				t.Fatalf("record %d: KeyChangeDelete %v, want %v", i, p.KeyChangeDelete, r.delete)
			}
			for j := range i {
				if bytes.Equal(recs[j].pos, r.pos) {
					t.Fatalf("records %d and %d share the position %s", j, i, r.pos)
				}
			}
			if i == 0 {
				continue
			}
			prev, _ := readKey(t, recs[i-1].pos)
			cur, _ := readKey(t, r.pos)
			switch {
			case prev.Before(cur):
			case prev == cur && r.delete && !recs[i-1].delete:
			default:
				t.Fatalf("record %d %v (delete %v) after %v (delete %v): not in stream order", i, cur, r.delete, prev, recs[i-1].delete)
			}
		}

		cp := rapid.IntRange(0, len(recs)-1).Draw(t, "checkpoint")
		key, lsn := readKey(t, recs[cp].pos)
		resume := internal.ResumePoint{Key: key, LSN: lsn}

		// What a build emits after resuming at the checkpoint: the subscription
		// skips the delivered changes (Delivered), the handler checks the first
		// change that follows (takeKeyChangeResume) and emits the records of
		// each change.
		replay := func(knowsField bool) ([]int, error) {
			cur = internal.ChangeKey{}
			hh := &CDCHandler{changeKey: func() internal.ChangeKey { return cur }}
			if knowsField && parsed[cp].KeyChangeDelete {
				hh.resumeKeyChangeDelete = key
			}
			var out []int
			for i, k := range keys {
				if resume.Delivered(k) {
					continue
				}
				cur = k
				var m pglogrepl.Message = &pglogrepl.InsertMessage{}
				if isKeyChange[i] {
					m = &pglogrepl.UpdateMessage{}
				}
				if err := hh.takeKeyChangeResume(m, 1); err != nil {
					return nil, err
				}
				createOnly := hh.createOnlyAfter.Known()
				hh.createOnlyAfter = internal.ChangeKey{}
				for r := range recs {
					if recs[r].change == i && (!createOnly || !recs[r].delete) {
						out = append(out, r)
					}
				}
			}
			return out, nil
		}

		got, err := replay(true)
		if err != nil {
			t.Fatalf("resume from record %d: %v", cp, err)
		}
		for n, r := range got {
			if r != cp+1+n {
				t.Fatalf("resume from record %d emitted %v, want records %d to %d", cp, got, cp+1, len(recs)-1)
			}
		}
		if len(got) != len(recs)-1-cp {
			t.Fatalf("resume from record %d emitted %v, want records %d to %d", cp, got, cp+1, len(recs)-1)
		}

		old, err := replay(false)
		if err != nil {
			t.Fatal(err)
		}
		extra := len(old) - len(got)
		if parsed[cp].KeyChangeDelete {
			if extra != 1 || old[0] != cp {
				t.Fatalf("a build without the field resumed from delete %d and emitted %v, want %d and %v", cp, old, cp, got)
			}
			old = old[1:]
		}
		if fmt.Sprint(old) != fmt.Sprint(got) {
			t.Fatalf("a build without the field resumed from record %d and emitted %v, want %v", cp, old, got)
		}
	})
}
