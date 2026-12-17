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
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

// Tests for #482 (docs/design-documents/20261130-compact-schema-history.md):
// position version 6 keeps one short hash per table and no first_seen_lsn, and
// a version 6 build resumes from every older position.
//
// The version 5 positions are the ones the v0.23.1 release wrote
// (../position/testdata/v0.23.1-*.json, produced by running that tag's
// handler), not ones this build wrote.

var (
	ordersID     = uint32(1)
	usersID      = uint32(2)
	ordersShape  = []*pglogrepl.RelationMessageColumn{relCol("id", 23, -1), relCol("customer", 25, -1), relCol("total", 1700, 655366)}
	ordersShapeB = []*pglogrepl.RelationMessageColumn{relCol("id", 23, -1), relCol("customer", 25, -1), relCol("total", 1700, 655367)}
	ordersShapeC = []*pglogrepl.RelationMessageColumn{relCol("id", 23, -1), relCol("customer", 25, -1), relCol("total", 1700, 655368)}
	usersShape   = []*pglogrepl.RelationMessageColumn{relCol("id", 23, -1), relCol("email", 25, -1)}
)

func ordersRel(cols []*pglogrepl.RelationMessageColumn) *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{RelationID: ordersID, Namespace: "public", RelationName: "orders", Columns: cols}
}

func usersRel(cols []*pglogrepl.RelationMessageColumn) *pglogrepl.RelationMessage {
	return &pglogrepl.RelationMessage{RelationID: usersID, Namespace: "public", RelationName: "users", Columns: cols}
}

func goldenPosition(t *testing.T, name string) position.Position {
	t.Helper()
	raw, err := os.ReadFile("../position/testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	p, err := position.ParseSDKPosition(raw)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// newTwoTableHandler is a handler over public.orders and public.users with a
// buffered output, resumed from p.
func newTwoTableHandler(t *testing.T, p position.Position, policy SchemaDriftPolicy) (*CDCHandler, chan []opencdc.Record) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	out := make(chan []opencdc.Record, 64)
	return NewCDCHandler(ctx, internal.NewRelationSet(), map[string]string{"orders": "id", "users": "id"},
		out, false, 1, time.Hour, p, policy), out
}

func orderRow() *pglogrepl.InsertMessage {
	return &pglogrepl.InsertMessage{RelationID: ordersID, Tuple: tuple(txt("1"), txt("c"), txt("12.50"))}
}

func userRow() *pglogrepl.InsertMessage {
	return &pglogrepl.InsertMessage{RelationID: usersID, Tuple: tuple(txt("7"), txt("a@example.com"))}
}

func parsed(t *testing.T, raw opencdc.Position) position.Position {
	t.Helper()
	p, err := position.ParseSDKPosition(raw)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// assertCompact fails unless every table in p has exactly one entry with no
// first_seen_lsn, and the position is version 6.
func assertCompact(t *testing.T, raw opencdc.Position, short ...string) {
	t.Helper()
	if strings.Contains(string(raw), "first_seen_lsn") {
		t.Fatalf("position carries first_seen_lsn: %s", raw)
	}
	p := parsed(t, raw)
	if p.Version != position.CurrentPositionVersion {
		t.Fatalf("position version %d, want %d: %s", p.Version, position.CurrentPositionVersion, raw)
	}
	for table, versions := range p.SchemaHistory {
		if len(versions) != 1 {
			t.Fatalf("table %s keeps %d entries, want 1: %s", table, len(versions), raw)
		}
	}
	for _, table := range short {
		if v, ok := p.LastSchemaVersion(table); !ok || !v.IsShort() {
			t.Fatalf("table %s is not stored in the short form: %+v", table, v)
		}
	}
}

// Test_CompactHistory_NoFirstSeenLSNAfterDML: a handler resumed from a version
// 6 position, and one resumed from a version 5 position, fed a Relation message
// and inserts, updates and deletes on each table, writes positions with no
// first_seen_lsn. The removed backfill wrote it back on the first change of
// every table (an empty LSN is what it treated as "needs a value").
func Test_CompactHistory_NoFirstSeenLSNAfterDML(t *testing.T) {
	v6 := func(t *testing.T) position.Position {
		// What a version 6 run checkpoints after seeing both tables.
		h, _ := newTwoTableHandler(t, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyHalt)
		relate(context.Background(), t, h, ordersRel(ordersShape), 100)
		relate(context.Background(), t, h, usersRel(usersShape), 110)
		return parsed(t, h.buildPosition(150))
	}
	for name, start := range map[string]func(*testing.T) position.Position{
		"resumed from version 6": v6,
		"resumed from version 5": func(t *testing.T) position.Position {
			return goldenPosition(t, "v0.23.1-cdc-two-tables.json")
		},
		"version 5 with a 0/0 placeholder": func(t *testing.T) position.Position {
			p := goldenPosition(t, "v0.23.1-cdc-two-tables.json")
			for _, vs := range p.SchemaHistory {
				vs[len(vs)-1].FirstSeenLSN = "0/0"
			}
			return p
		},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			h, out := newTwoTableHandler(t, start(t), SchemaDriftPolicyHalt)

			lsn := pglogrepl.LSN(1000)
			next := func() pglogrepl.LSN { lsn += 10; return lsn }
			for _, rel := range []*pglogrepl.RelationMessage{ordersRel(ordersShape), usersRel(usersShape)} {
				_, err := h.Handle(ctx, rel, 0)
				is.NoErr(err)
			}
			for _, m := range []pglogrepl.Message{
				orderRow(), userRow(),
				&pglogrepl.UpdateMessage{RelationID: ordersID, NewTuple: tuple(txt("1"), txt("d"), txt("13.00"))},
				&pglogrepl.UpdateMessage{RelationID: usersID, NewTuple: tuple(txt("7"), txt("b@example.com"))},
				&pglogrepl.DeleteMessage{RelationID: ordersID, OldTupleType: pglogrepl.DeleteMessageTupleTypeKey, OldTuple: tuple(txt("1"), null(), null())},
				&pglogrepl.DeleteMessage{RelationID: usersID, OldTupleType: pglogrepl.DeleteMessageTupleTypeKey, OldTuple: tuple(txt("7"), null())},
			} {
				_, err := h.Handle(ctx, m, next())
				is.NoErr(err)
			}

			recs := drainBatches(out)
			is.Equal(len(recs), 6)
			for _, r := range recs {
				assertCompact(t, r.Position)
			}
			assertCompact(t, h.buildPosition(lsn+1), "public.orders", "public.users") // both tables decided by now
		})
	}
}

// Test_CompactHistory_NormalizesOnResume: a version 5 position with several
// shapes per table, resumed, writes one entry per table in its very first
// position, that entry is the last one, none keeps a first_seen_lsn (including a
// table that gets no change in the run), and the caller's StartPosition is not
// modified.
func Test_CompactHistory_NormalizesOnResume(t *testing.T) {
	is := is.New(t)
	start := goldenPosition(t, "v0.23.1-cdc-three-shapes.json")
	is.Equal(len(start.SchemaHistory["public.orders"]), 3)
	before := fmt.Sprint(start.SchemaHistory)
	lastOrders := start.SchemaHistory["public.orders"][2].ColumnSetHash
	lastUsers := start.SchemaHistory["public.users"][0].ColumnSetHash

	h, _ := newTwoTableHandler(t, start, SchemaDriftPolicyHalt)

	// Before any record is built: no Relation message, no decision, no change.
	raw := h.buildPosition(2000)
	assertCompact(t, raw)
	got := parsed(t, raw)
	is.Equal(got.SchemaHistory["public.orders"], []position.SchemaVersion{{ColumnSetHash: lastOrders}}) // the LAST entry
	is.Equal(got.SchemaHistory["public.users"], []position.SchemaVersion{{ColumnSetHash: lastUsers}})   // an idle table too

	// The first-seen LSNs are in memory, for the halt message.
	is.Equal(h.firstSeenLSN["public.orders"], "0/1A2B3E40")
	is.Equal(h.firstSeenLSN["public.users"], "0/1A2B3C80")

	// start.SchemaHistory is shared with the caller's CDCConfig.StartPosition.
	is.Equal(fmt.Sprint(start.SchemaHistory), before)
	is.Equal(len(start.SchemaHistory["public.orders"]), 3)
}

// Test_CompactHistory_OneHashForm: the handler uses the short hash at every
// site. If seenShapes were keyed by the long hash, the lookup in classifyDrift
// would always miss and an in-process change would read as driftAcrossRestart:
// no column diff in the halt or the marker, and evolve would halt on an
// additive change.
func Test_CompactHistory_OneHashForm(t *testing.T) {
	added := []*pglogrepl.RelationMessageColumn{relCol("id", 23, -1), relCol("email", 25, -1), relCol("age", 23, -1)}

	t.Run("evolve accepts an additive change seen in process", func(t *testing.T) {
		is := is.New(t)
		ctx := context.Background()
		h, _ := newTwoTableHandler(t, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyEvolve)
		kind, marker := relate(ctx, t, h, usersRel(usersShape), 100)
		is.Equal(kind, driftInitial)
		is.True(!marker)

		kind, marker = relate(ctx, t, h, usersRel(added), 200)
		is.Equal(kind, driftInProcess) // not driftAcrossRestart
		is.True(!marker)               // additive: accepted
		v, ok := h.basePosition.LastSchemaVersion("public.users")
		is.True(ok)
		is.Equal(v.ColumnSetHash, position.ShortHashColumnSet(identities(added)))
	})

	t.Run("halt carries the column diff in the marker", func(t *testing.T) {
		is := is.New(t)
		ctx := context.Background()
		h, out := newTwoTableHandler(t, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyHalt)
		_, err := h.Handle(ctx, usersRel(usersShape), 0)
		is.NoErr(err)
		_, err = h.Handle(ctx, userRow(), 100)
		is.NoErr(err)
		_, err = h.Handle(ctx, usersRel(added), 0)
		is.NoErr(err)
		_, err = h.Handle(ctx, &pglogrepl.InsertMessage{RelationID: usersID, Tuple: tuple(txt("7"), txt("a"), txt("3"))}, 200)
		is.NoErr(err)

		markers := markersIn(drainBatches(out))
		is.Equal(len(markers), 1)
		is.True(strings.Contains(markers[0].Metadata[MetadataSchemaDriftDiff], "age"))
		is.Equal(markers[0].Metadata[MetadataSchemaDriftNarrowing], "false")
	})
}

// Test_CompactHistory_OneHashForm_Replayed is the other half of the one-hash
// rule: the previous shape reaches the handler only as a replayed Relation
// message after a resume from a version 6 position, so the exact diff comes from
// the seenShapes entry that handleRelation keyed. If that key were the long hash
// while the stored one is short, the lookup would miss and the change would read
// as driftAcrossRestart (no diff; evolve would halt on an additive change).
func Test_CompactHistory_OneHashForm_Replayed(t *testing.T) {
	added := []*pglogrepl.RelationMessageColumn{relCol("id", 23, -1), relCol("email", 25, -1), relCol("age", 23, -1)}
	h1, _ := newTwoTableHandler(t, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyHalt)
	relate(context.Background(), t, h1, usersRel(usersShape), 100)
	start := parsed(t, h1.buildPosition(150)) // version 6: one short hash

	for _, tt := range []struct {
		policy     SchemaDriftPolicy
		wantMarker bool
	}{{SchemaDriftPolicyEvolve, false}, {SchemaDriftPolicyHalt, true}} {
		t.Run(string(tt.policy), func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			h, out := newTwoTableHandler(t, start, tt.policy)

			_, err := h.Handle(ctx, usersRel(usersShape), 0) // replayed: its changes are skipped
			is.NoErr(err)
			_, err = h.Handle(ctx, usersRel(added), 0)
			is.NoErr(err)
			_, err = h.Handle(ctx, &pglogrepl.InsertMessage{RelationID: usersID, Tuple: tuple(txt("7"), txt("a"), txt("3"))}, 200)
			is.NoErr(err)

			markers := markersIn(drainBatches(out))
			if !tt.wantMarker {
				is.Equal(len(markers), 0) // additive, with the diff known: accepted
				return
			}
			is.Equal(len(markers), 1)
			is.True(strings.Contains(markers[0].Metadata[MetadataSchemaDriftDiff], "age")) // a diff, not driftAcrossRestart
		})
	}
}

// Test_SeenShape_LongStoredHash: the first run after an upgrade holds the long
// hash of a version 5 position. The resumed stream sends Relation(A), then
// Relation(A plus a column), before the table's first change. seenShape must
// find A by matching the long hash against the shapes seen, so evolve gets the
// exact diff and accepts the additive change. If the long-hash match is removed
// the lookup misses and the change reads as driftAcrossRestart, which halts.
func Test_SeenShape_LongStoredHash(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	h, out := newTwoTableHandler(t, goldenPosition(t, "v0.23.1-cdc-two-tables.json"), SchemaDriftPolicyEvolve)

	_, err := h.Handle(ctx, ordersRel(ordersShape), 0)
	is.NoErr(err)
	added := append(slices.Clone(ordersShape), relCol("note", 25, -1))
	_, err = h.Handle(ctx, ordersRel(added), 0)
	is.NoErr(err)
	_, err = h.Handle(ctx, &pglogrepl.InsertMessage{RelationID: ordersID, Tuple: tuple(txt("1"), txt("c"), txt("12.50"), txt("n"))}, 6000)
	is.NoErr(err)

	is.Equal(len(markersIn(drainBatches(out))), 0)
	is.True(!h.driftMarkerPending())
}

// Test_Upgrade_V0231 resumes the positions the v0.23.1 release wrote. Every
// case runs under halt and evolve: a drift across a restart halts under both.
func Test_Upgrade_V0231(t *testing.T) {
	for _, policy := range []SchemaDriftPolicy{SchemaDriftPolicyHalt, SchemaDriftPolicyEvolve} {
		t.Run("no DDL while down/"+string(policy), func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			h, out := newTwoTableHandler(t, goldenPosition(t, "v0.23.1-cdc-two-tables.json"), policy)

			for _, m := range []pglogrepl.Message{ordersRel(ordersShape), orderRow(), usersRel(usersShape), userRow()} {
				_, err := h.Handle(ctx, m, 5000)
				is.NoErr(err)
			}
			recs := drainBatches(out)
			is.Equal(len(recs), 2)
			is.Equal(len(markersIn(recs)), 0) // no drift
			for _, r := range recs {
				assertCompact(t, r.Position) // the next position is version 6
			}
			assertCompact(t, h.buildPosition(5001), "public.orders", "public.users") // both rewritten short
			// The shape did not change, so its first-seen LSN is still the
			// version 5 one.
			is.Equal(h.firstSeenLSN["public.orders"], "0/1A2B3C40")
		})

		t.Run("DDL while down/"+string(policy), func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			h, out := newTwoTableHandler(t, goldenPosition(t, "v0.23.1-cdc-two-tables.json"), policy)

			_, err := h.Handle(ctx, ordersRel(ordersShapeB), 0) // total's typmod changed while down
			is.NoErr(err)
			_, err = h.Handle(ctx, &pglogrepl.InsertMessage{RelationID: ordersID, Tuple: tuple(txt("1"), txt("c"), txt("12.50"))}, 6000)
			is.NoErr(err)

			is.Equal(len(markersIn(drainBatches(out))), 1)
			is.True(h.driftMarkerPending())
			msg := h.driftHaltErr.Error()
			is.True(strings.Contains(msg, ErrorCodeSchemaDriftHalt))
			// The PREVIOUS shape's exact first-seen LSN, from the version 5
			// position, not the new shape's (0/1770, the deciding change's).
			is.True(strings.Contains(msg, "last durable shape first seen at LSN 0/1A2B3C40"))
			is.True(!strings.Contains(msg, "first seen at LSN 0/1770"))
			is.Equal(h.firstSeenLSN["public.orders"], pglogrepl.LSN(6000).String()) // and then it moves to the new shape
		})

		t.Run("shape reverted to an older entry while down/"+string(policy), func(t *testing.T) {
			// Stored [A, B, C] (the three-shape golden), live shape A. Version
			// 5 halts: it compares against the last entry, C. Normalization
			// must keep C, not A, or the revert reads as no change.
			is := is.New(t)
			ctx := context.Background()
			h, out := newTwoTableHandler(t, goldenPosition(t, "v0.23.1-cdc-three-shapes.json"), policy)

			_, err := h.Handle(ctx, ordersRel(ordersShape), 0) // shape A
			is.NoErr(err)
			_, err = h.Handle(ctx, orderRow(), 6000)
			is.NoErr(err)

			is.Equal(len(markersIn(drainBatches(out))), 1)
			is.True(h.driftMarkerPending())
		})

		t.Run("last shape unchanged after several/"+string(policy), func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			h, out := newTwoTableHandler(t, goldenPosition(t, "v0.23.1-cdc-three-shapes.json"), policy)
			_, err := h.Handle(ctx, ordersRel(ordersShapeC), 0) // shape C, the last
			is.NoErr(err)
			_, err = h.Handle(ctx, &pglogrepl.InsertMessage{RelationID: ordersID, Tuple: tuple(txt("1"), txt("c"), txt("12.50"))}, 6000)
			is.NoErr(err)
			recs := drainBatches(out)
			is.Equal(len(recs), 1)
			is.Equal(len(markersIn(recs)), 0)
			assertCompact(t, recs[0].Position, "public.orders")
		})

		t.Run("pre-#408 legacy hash/"+string(policy), func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			start := position.Position{
				Type: position.TypeCDC, Version: 3, LastLSN: "0/100",
				SchemaHistory: position.SchemaHistories{"public.users": {{ColumnSetHash: legacyHash(usersShape...), FirstSeenLSN: "0/50"}}},
			}
			h, out := newTwoTableHandler(t, start, policy)
			_, err := h.Handle(ctx, usersRel(usersShape), 0)
			is.NoErr(err)
			_, err = h.Handle(ctx, userRow(), 6000)
			is.NoErr(err)
			recs := drainBatches(out)
			is.Equal(len(recs), 1)
			is.Equal(len(markersIn(recs)), 0) // no false drift
			assertCompact(t, recs[0].Position, "public.users")
		})
	}
}

// Test_Upgrade_V0231_ZeroLSN: a position from before #335 can hold "0/0" as a
// shape's first-seen LSN. The removed backfill repaired it; now it is no LSN at
// all, and no message says "first seen at LSN 0/0" (the text #335 removed).
func Test_Upgrade_V0231_ZeroLSN(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	start := goldenPosition(t, "v0.23.1-cdc-two-tables.json")
	start.SchemaHistory["public.orders"][0].FirstSeenLSN = "0/0"

	h, _ := newTwoTableHandler(t, start, SchemaDriftPolicyHalt)
	_, err := h.Handle(ctx, ordersRel(ordersShapeB), 0)
	is.NoErr(err)
	_, err = h.Handle(ctx, orderRow(), 6000)
	is.NoErr(err)

	msg := h.driftHaltErr.Error()
	is.True(strings.Contains(msg, "changed while the connector was not running"))
	is.True(!strings.Contains(msg, "first seen at LSN")) // the clause is omitted
	is.True(!strings.Contains(msg, "0/0"))
}

// Test_HaltMessage_AfterVersion6Resume: after a restart from a version 6
// position the first-seen LSN is unknown, and the message omits the clause
// instead of printing it empty.
func Test_HaltMessage_AfterVersion6Resume(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	h1, _ := newTwoTableHandler(t, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyHalt)
	relate(ctx, t, h1, ordersRel(ordersShape), 100)
	start := parsed(t, h1.buildPosition(150))

	h2, _ := newTwoTableHandler(t, start, SchemaDriftPolicyHalt)
	_, err := h2.Handle(ctx, ordersRel(ordersShapeB), 0)
	is.NoErr(err)
	_, err = h2.Handle(ctx, orderRow(), 6000)
	is.NoErr(err)

	msg := h2.driftHaltErr.Error()
	is.True(strings.Contains(msg, ErrorCodeSchemaDriftHalt))
	is.True(!strings.Contains(msg, "first seen at LSN"))
	is.True(!strings.Contains(msg, "LSN )"))
	is.True(strings.Contains(msg, position.ShortHashColumnSet(identities(ordersShape))+" -> "+position.ShortHashColumnSet(identities(ordersShapeB))))
}

// Test_Marker_AfterLongToShortRewrite: a drift decided right after a table's
// long hash was rewritten short still emits a marker whose ack arms the halt.
// The marker's position is a parsed copy and nothing is decided after it, so
// its ack carries the same history (samePosition compares it with DeepEqual).
func Test_Marker_AfterLongToShortRewrite(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	h, out := newTwoTableHandler(t, goldenPosition(t, "v0.23.1-cdc-two-tables.json"), SchemaDriftPolicyHalt)
	iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}
	cur := internal.ChangeKey{CommitLSN: 0x500, Seq: 1}
	h.changeKey = func() internal.ChangeKey { return cur }

	// users decides first: its long hash is proven and rewritten short.
	_, err := h.Handle(ctx, usersRel(usersShape), 0)
	is.NoErr(err)
	_, err = h.Handle(ctx, userRow(), 200)
	is.NoErr(err)
	prev := drainBatches(out)[0].Position

	// Then orders drifts (a long hash that no longer matches).
	cur = internal.ChangeKey{CommitLSN: 0x500, Seq: 2}
	_, err = h.Handle(ctx, ordersRel(ordersShapeB), 0)
	is.NoErr(err)
	_, err = h.Handle(ctx, orderRow(), 210)
	is.NoErr(err)
	marker := drainBatches(out)[0].Position
	is.True(h.driftMarkerPending())

	is.NoErr(iter.Ack(ctx, prev))
	is.True(!h.driftHaltArmed.Load()) // the record before the marker must not arm it
	is.NoErr(iter.Ack(ctx, marker))
	is.True(h.driftHaltArmed.Load())
	is.True(h.driftHaltError() != nil)
}

// Test_Marker_PositionDoesNotChangeAfterRewrite: the marker's serialized
// position keeps its history when a table's entry is rewritten after it was
// built, so the ack of the marker compares equal to what was emitted.
func Test_Marker_PositionDoesNotChangeAfterRewrite(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	h, out := newTwoTableHandler(t, goldenPosition(t, "v0.23.1-cdc-two-tables.json"), SchemaDriftPolicyHalt)

	_, err := h.Handle(ctx, ordersRel(ordersShapeB), 0)
	is.NoErr(err)
	_, err = h.Handle(ctx, orderRow(), 210)
	is.NoErr(err)
	marker := drainBatches(out)[0].Position
	before := string(marker)

	// users (idle until now) is rewritten short in the live history.
	h.basePosition.RecordSchemaVersion("public.users", position.ShortHashColumnSet(identities(usersShape)))

	is.Equal(string(marker), before)
	is.True(samePosition(parsed(t, marker), h.driftMarkerPos))
}

// Test_Golden_V6TwoTables pins the exact bytes a version 6 build writes for the
// same two tables as testdata/v0.23.1-cdc-two-tables.json, and keeps the file
// the downgrade check feeds to v0.23.1 (test/downgrade/run.sh) from rotting:
// if the writer changes, this fails until the file is regenerated with
// UPDATE_GOLDEN=1 and the downgrade check is rerun.
func Test_Golden_V6TwoTables(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	h, _ := newTwoTableHandler(t, position.Position{Type: position.TypeCDC, SlotIdentity: "conduitslot0231:7000000000000000001:1"}, SchemaDriftPolicyHalt)
	relate(ctx, t, h, ordersRel(ordersShape), 0x1A2B3C40)
	relate(ctx, t, h, usersRel(usersShape), 0x1A2B3C80)
	// The schema history is the version 6 format; the number is now 7 (key
	// columns, docs/design-documents/20261216-composite-primary-keys.md), and the
	// fixture is the position the v0.23.1 downgrade test reads, which is a version 6
	// one, so the number is normalised here.
	written := h.buildPositionAt(0x1A2B3CC0, internal.ChangeKey{CommitLSN: 0x1A2B3D00, Seq: 2})
	got := bytes.Replace(written, []byte(`"version":7`), []byte(`"version":6`), 1)

	const path = "../../test/downgrade/v6-two-tables.json"
	if os.Getenv("UPDATE_GOLDEN") != "" {
		is.NoErr(os.WriteFile(path, got, 0o600))
	}
	want, err := os.ReadFile(path)
	is.NoErr(err)
	is.Equal(string(got), string(want))
	assertCompact(t, written, "public.orders", "public.users")
}
