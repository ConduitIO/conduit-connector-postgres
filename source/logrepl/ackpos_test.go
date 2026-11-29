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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/google/go-cmp/cmp"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
	"pgregory.net/rapid"
)

// Tests for the ack-position side table (#473, ackpos.go).
//
// The risk is invariant 2: handing Ack a position other than the one its bytes
// carry would move the slot's confirmed_flush_lsn to a point the connector has
// not reached. The property test is the main instrument — it pins the memo
// against a real parse over every position the handler can write — and the
// unit tests cover the paths the property cannot reach (eviction, a pending
// marker, a re-marshalled position).

// ackPositionHandler returns a handler that emits positions carrying base's
// carry-forward fields, with the given change key.
func ackPositionHandler(ctx context.Context, t *testing.T, base position.Position, key internal.ChangeKey) *CDCHandler {
	t.Helper()
	rs := internal.NewRelationSet()
	h := NewCDCHandler(ctx, rs, nil, make(chan []opencdc.Record, 1), false, 1, time.Hour,
		base, SchemaDriftPolicyHalt)
	h.changeKey = func() internal.ChangeKey { return key }
	return h
}

// TestAckPositions_PropertyMemoMatchesParse is the property that makes the memo safe:
// for every position this handler can write, what the side table hands Ack is
// what parsing the bytes would have produced — and the bytes themselves are
// unchanged, so nothing about the serialized format moves (invariant 2, no
// migration).
//
// SchemaHistory is the one field the memo deliberately drops; the property
// asserts that it is dropped and that every other field round-trips, so a
// field added to Position later cannot quietly start differing.
func TestAckPositions_PropertyMemoMatchesParse(t *testing.T) {
	ctx := context.Background()

	rapid.Check(t, func(rt *rapid.T) {
		lsn := pglogrepl.LSN(rapid.Uint64().Draw(rt, "lsn"))
		known := rapid.Bool().Draw(rt, "key known")
		var key internal.ChangeKey
		if known {
			key = internal.ChangeKey{
				CommitLSN: pglogrepl.LSN(rapid.Uint64Min(1).Draw(rt, "commit")),
				Seq:       rapid.Uint64().Draw(rt, "seq"),
			}
		}

		base := position.Position{
			Type:                    position.TypeCDC,
			SnapshotLowWatermarkLSN: genOptLSN(rt, "low watermark"),
			SlotIdentity:            rapid.StringMatching(`([0-9a-f]{64})?`).Draw(rt, "slot identity"),
			SystemIdentifier:        rapid.StringMatching(`([0-9]{1,20})?`).Draw(rt, "system identifier"),
			Timeline:                rapid.Int32Min(0).Draw(rt, "timeline"),
			LowKeyGapChecked:        rapid.Bool().Draw(rt, "low key gap checked"),
		}
		if rapid.Bool().Draw(rt, "has schema history") {
			base.SchemaHistory = position.SchemaHistories{
				rapid.StringMatching(`[a-z_.]{1,12}`).Draw(rt, "table"): {{
					ColumnSetHash: rapid.StringMatching(`[0-9a-f]{64}`).Draw(rt, "hash"),
					FirstSeenLSN:  pglogrepl.LSN(rapid.Uint64().Draw(rt, "first seen")).String(),
				}},
			}
		}

		h := ackPositionHandler(ctx, t, base, key)

		// The bytes are the only thing the engine checkpoints. They must be
		// exactly what the pre-#473 code wrote, which is positionAt +
		// ToSDKPosition with nothing in between.
		want := h.positionAt(lsn, key).ToSDKPosition()
		got := h.buildPosition(lsn)
		if !bytes.Equal(want, got) {
			rt.Fatalf("position bytes changed:\n want %s\n  got %s", want, got)
		}

		// What Ack would have derived by parsing.
		parsed, err := position.ParseSDKPosition(got)
		if err != nil {
			rt.Fatal(err)
		}
		parsedLSN, err := parsed.LSN()
		if err != nil {
			rt.Fatal(err)
		}
		parsedCommit, err := parsed.TxCommit()
		if err != nil {
			rt.Fatal(err)
		}

		e, ok := h.ackPositions.take(got)
		if !ok {
			rt.Fatal("the position the handler just emitted is not in the side table")
		}
		if e.lsn != parsedLSN {
			rt.Fatalf("lsn: memo %s, parse %s", e.lsn, parsedLSN)
		}
		if e.commit != parsedCommit {
			rt.Fatalf("commit lsn: memo %s, parse %s", e.commit, parsedCommit)
		}

		// Every field but SchemaHistory, which the memo drops on purpose.
		if e.pos.SchemaHistory != nil {
			rt.Fatal("the memo must not carry the live SchemaHistory map")
		}
		parsed.SchemaHistory = nil
		if diff := cmp.Diff(parsed, e.pos); diff != "" {
			rt.Fatalf("position differs from the parse (-parse +memo):\n%s", diff)
		}

		// Taken once: a second ack of the same bytes parses.
		if _, again := h.ackPositions.take(got); again {
			rt.Fatal("the entry survived being taken")
		}
	})
}

// genOptLSN draws an LSN string as the connector writes it, or the empty
// string (the field absent).
func genOptLSN(rt *rapid.T, label string) string {
	if !rapid.Bool().Draw(rt, label+" set") {
		return ""
	}
	return pglogrepl.LSN(rapid.Uint64().Draw(rt, label)).String()
}

func TestCDCIterator_AckPositionMemo(t *testing.T) {
	ctx := context.Background()
	key := internal.ChangeKey{CommitLSN: 0x16B3A10, Seq: 3}

	t.Run("a hit and a parse agree on what is acked", func(t *testing.T) {
		is := is.New(t)
		h := ackPositionHandler(ctx, t, position.Position{}, key)
		sdkPos := h.buildPosition(0x16B3A00)

		iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}
		pos, memoized, lsn, commit, err := iter.ackPosition(sdkPos)
		is.NoErr(err)
		is.True(memoized)
		is.Equal(lsn, pglogrepl.LSN(0x16B3A00))
		is.Equal(commit, key.CommitLSN)
		is.Equal(pos.TxSeq, key.Seq)
		is.Equal(pos.Type, position.TypeCDC)

		// The same bytes again: the entry is gone, so this is the parse path,
		// and it must agree with the hit.
		pos2, memoized2, _, _, err := iter.ackPosition(sdkPos)
		is.NoErr(err)
		is.True(!memoized2)
		lsn2, err := pos2.LSN()
		is.NoErr(err)
		commit2, err := pos2.TxCommit()
		is.NoErr(err)
		is.Equal(lsn2, lsn)
		is.Equal(commit2, commit)
		is.Equal(pos2.TxSeq, pos.TxSeq)
	})

	t.Run("a re-marshalled position misses and parses", func(t *testing.T) {
		is := is.New(t)
		h := ackPositionHandler(ctx, t, position.Position{}, key)
		sdkPos := h.buildPosition(0x16B3A00)

		// What an engine or middleware that re-marshals a position hands back:
		// the same position, different bytes.
		parsed, err := position.ParseSDKPosition(sdkPos)
		is.NoErr(err)
		remarshalled := append(parsed.ToSDKPosition(), ' ')

		iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}
		pos, memoized, _, _, err := iter.ackPosition(remarshalled)
		is.NoErr(err)
		is.True(!memoized)
		lsn, err := pos.LSN()
		is.NoErr(err)
		is.Equal(lsn, pglogrepl.LSN(0x16B3A00))
		// The emitted position is still waiting, untouched.
		is.Equal(h.ackPositions.len(), 1)
	})

	t.Run("a pending drift marker takes the parse path", func(t *testing.T) {
		is := is.New(t)
		h := ackPositionHandler(ctx, t, position.Position{}, key)
		sdkPos := h.buildPosition(0x16B3A00)
		is.Equal(h.ackPositions.len(), 1)

		h.driftMarkerLSN.Store(0x16B3A08)
		is.True(h.driftMarkerPending())

		iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}
		_, memoized, _, _, err := iter.ackPosition(sdkPos)
		is.NoErr(err)
		is.True(!memoized)
		is.Equal(h.ackPositions.len(), 1) // nothing was taken
	})

	t.Run("an unknown position parses and errors as before", func(t *testing.T) {
		is := is.New(t)
		h := ackPositionHandler(ctx, t, position.Position{}, key)
		iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}

		_, _, _, _, err := iter.ackPosition(opencdc.Position("not json"))
		is.True(err != nil)

		// A snapshot position was never emitted by this handler, so it misses
		// and Ack refuses it with the same error as before #473.
		snap := position.Position{Type: position.TypeSnapshot}.ToSDKPosition()
		err = iter.Ack(ctx, snap)
		is.True(err != nil)
		is.Equal(err.Error(), `invalid type "Snapshot" for CDC position`)
	})

	t.Run("a zero position is still refused", func(t *testing.T) {
		is := is.New(t)
		h := ackPositionHandler(ctx, t, position.Position{}, internal.ChangeKey{})
		iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}

		err := iter.Ack(ctx, h.buildPosition(0))
		is.True(err != nil)
		is.Equal(err.Error(), "cannot ack zero position")
	})

	t.Run("the side table is bounded", func(t *testing.T) {
		is := is.New(t)
		h := ackPositionHandler(ctx, t, position.Position{}, key)

		// Emit more positions than the table holds without acking any, as a
		// pipeline whose acks never arrive would.
		first := h.buildPosition(1)
		for lsn := 2; lsn <= ackPositionCacheEntries+100; lsn++ {
			h.buildPosition(pglogrepl.LSN(lsn))
		}
		is.True(h.ackPositions.len() <= ackPositionCacheEntries)
		is.True(len(h.ackPositions.order) <= ackPositionCacheEntries)

		// The oldest were dropped, so their acks parse — never fail.
		_, ok := h.ackPositions.take(first)
		is.True(!ok)
		iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}
		is.NoErr(iter.Ack(ctx, first))

		// A recent one is still memoized.
		recent := h.buildPosition(pglogrepl.LSN(ackPositionCacheEntries + 101))
		_, ok = h.ackPositions.take(recent)
		is.True(ok)
	})

	t.Run("a nil side table degrades to parsing", func(t *testing.T) {
		is := is.New(t)
		h := ackPositionHandler(ctx, t, position.Position{}, key)
		sdkPos := h.buildPosition(0x16B3A00)
		h.ackPositions = nil

		iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}
		pos, memoized, _, _, err := iter.ackPosition(sdkPos)
		is.NoErr(err)
		is.True(!memoized)
		is.Equal(pos.Type, position.TypeCDC)
		is.NoErr(iter.Ack(ctx, sdkPos))
	})
}
