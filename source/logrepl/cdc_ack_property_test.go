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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/jackc/pglogrepl"
	"pgregory.net/rapid"
)

// TestCDCIterator_PropertyAckIsTheParse pins what CDCIterator.Ack hands the
// subscription: for any sequence of positions the handler emits, acked in any
// order, any number of times, and sometimes re-marshalled, every Ack must
// leave the subscription holding exactly the LSN and change key that parsing
// the acked bytes yields, and must succeed or fail exactly as parsing says.
//
// The subscription's (walFlushed, acked) pair is the whole of Ack's upstream
// effect, so this compares everything Ack does upstream. It is written against
// the bytes alone and never against how Ack derives its answer, which is what
// let it run unchanged on both sides of deleting the ack-position memo
// (ConduitIO/conduit docs/design-documents/
// 20261130-cdc-position-encoding-and-the-ack-path.md, item 3): with the memo it
// exercised the hit path against the parse, and without it, the parse path
// alone. Out-of-order and repeated acks are drawn on purpose — the monotonic
// quantity is ChangeKey{TxCommitLSN, Seq}, not emission order (#338,
// interleaved_tx_test.go), and Ack must not assume either.
func TestCDCIterator_PropertyAckIsTheParse(t *testing.T) {
	ctx := context.Background()

	rapid.Check(t, func(rt *rapid.T) {
		n := rapid.IntRange(1, 40).Draw(rt, "emitted")
		keys := make([]internal.ChangeKey, n)
		lsns := make([]pglogrepl.LSN, n)
		for i := range n {
			// 0 is drawn deliberately: Ack refuses a zero LSN, and the refusal
			// must be the same whichever way the position is derived.
			lsns[i] = pglogrepl.LSN(rapid.Uint64Range(0, 1<<40).Draw(rt, "lsn"))
			if rapid.Bool().Draw(rt, "key known") {
				keys[i] = internal.ChangeKey{
					CommitLSN: pglogrepl.LSN(rapid.Uint64Range(1, 1<<40).Draw(rt, "commit")),
					Seq:       rapid.Uint64Range(0, 1<<20).Draw(rt, "seq"),
				}
			}
		}

		base := position.Position{Type: position.TypeCDC, SchemaHistory: drawSchemaHistory(rt)}

		rs := internal.NewRelationSet()
		h := NewCDCHandler(ctx, rs, nil, make(chan []opencdc.Record, 1), false, 1, time.Hour,
			base, SchemaDriftPolicyHalt)
		next := 0
		h.changeKey = func() internal.ChangeKey { return keys[next] }

		emitted := make([]opencdc.Position, n)
		for i := range n {
			next = i
			emitted[i] = h.buildPosition(lsns[i])
		}

		sub := &internal.Subscription{}
		iter := &CDCIterator{handler: h, sub: sub}

		acks := rapid.SliceOfN(rapid.IntRange(0, n-1), 1, 3*n).Draw(rt, "ack order")
		for _, idx := range acks {
			sdkPos := emitted[idx]
			if rapid.Bool().Draw(rt, "re-marshal") {
				// What an engine or middleware that re-marshals a position
				// hands back: the same position in different bytes.
				p, err := position.ParseSDKPosition(sdkPos)
				if err != nil {
					rt.Fatal(err)
				}
				sdkPos = append(p.ToSDKPosition(), ' ')
			}

			beforeLSN, beforeKey := sub.AckedState()
			err := iter.Ack(ctx, sdkPos)
			gotLSN, gotKey := sub.AckedState()

			p, perr := position.ParseSDKPosition(sdkPos)
			if perr != nil {
				rt.Fatal(perr)
			}
			wantLSN, lerr := p.LSN()
			if lerr != nil {
				rt.Fatal(lerr)
			}
			wantCommit, cerr := p.TxCommit()
			if cerr != nil {
				rt.Fatal(cerr)
			}

			if wantLSN == 0 {
				if err == nil || err.Error() != "cannot ack zero position" {
					rt.Fatalf("ack %d: a zero LSN must be refused with %q, got %v", idx, "cannot ack zero position", err)
				}
				if gotLSN != beforeLSN || gotKey != beforeKey {
					rt.Fatalf("ack %d: a refused ack moved the subscription from (%s, %+v) to (%s, %+v)",
						idx, beforeLSN, beforeKey, gotLSN, gotKey)
				}
				continue
			}
			if err != nil {
				rt.Fatalf("ack %d: %v", idx, err)
			}
			wantKey := internal.ChangeKey{CommitLSN: wantCommit, Seq: p.TxSeq}
			if gotLSN != wantLSN || gotKey != wantKey {
				rt.Fatalf("ack %d: subscription holds (%s, %+v), parsing the acked bytes says (%s, %+v)",
					idx, gotLSN, gotKey, wantLSN, wantKey)
			}
		}
	})
}

// drawSchemaHistory draws the SchemaHistory a pipeline over several tables
// carries in every position (#482). Ack must not look at it, so drawing one,
// with versions, empty entries and awkward table names, checks that leaving it
// out of the parse changes nothing Ack hands the subscription. Zero tables is
// drawn too: the history is optional.
func drawSchemaHistory(rt *rapid.T) position.SchemaHistories {
	var h position.SchemaHistories
	for _, table := range rapid.SliceOfNDistinct(rapid.StringN(1, 20, -1), 0, 8, rapid.ID[string]).Draw(rt, "history tables") {
		if h == nil {
			h = position.SchemaHistories{}
		}
		if rapid.Bool().Draw(rt, "version 6 form") {
			// Version 6: one short entry, no first_seen_lsn.
			h[table] = []position.SchemaVersion{{ColumnSetHash: rapid.StringMatching(`[0-9a-f]{16}`).Draw(rt, "short hash")}}
			continue
		}
		for range rapid.IntRange(0, 10).Draw(rt, "versions") {
			h[table] = append(h[table], position.SchemaVersion{
				ColumnSetHash: rapid.StringMatching(`[0-9a-f]{64}`).Draw(rt, "hash"),
				FirstSeenLSN:  formatLSN(pglogrepl.LSN(rapid.Uint64Range(0, 1<<40).Draw(rt, "first seen"))),
			})
		}
	}
	return h
}
