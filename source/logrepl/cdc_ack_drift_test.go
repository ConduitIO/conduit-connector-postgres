// Copyright © 2024 Meroxa, Inc.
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

	"github.com/conduitio/conduit-connector-postgres/source/logrepl/internal"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

// TestCDCIterator_AckDriftHalt_ThroughAck drives the drift halt through
// CDCIterator.Ack itself, with the marker pending, which is where the ack
// path skips the schema history when no marker is pending (#482).
//
// Two acks must come out differently, and only the history tells them apart
// (#338): the record delivered just before the marker, which has the marker's
// change key and the old history, must not arm the halt, and the marker, which
// has the new history, must. An Ack that handed maybeArmDriftHalt a position
// without its history would arm on the first of them.
func TestCDCIterator_AckDriftHalt_ThroughAck(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	h, out := newHandlerWithOut(t, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyHalt)
	iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}

	cur := internal.ChangeKey{CommitLSN: 0x500, Seq: 1}
	h.changeKey = func() internal.ChangeKey { return cur }

	_, _ = relate(ctx, t, h, relMsg(shapeV1...), 100)
	_, err := h.Handle(ctx, usersRow(2), 200) // delivered record
	is.NoErr(err)
	prev := (<-out)[0].Position

	// No marker is pending: the ack must not arm anything, and succeeds
	// without reading the history.
	is.True(!h.driftMarkerPending())
	is.NoErr(iter.Ack(ctx, prev))
	is.True(!h.driftHaltArmed.Load())

	cur = internal.ChangeKey{CommitLSN: 0x500, Seq: 2}
	_, _ = h.Handle(ctx, relMsg(shapeV2...), 0)
	is.NoErr(h.handleInsert(ctx, &pglogrepl.InsertMessage{RelationID: 1}, 200))
	marker := (<-out)[0].Position
	is.True(h.driftMarkerPending())

	// The previous record shares the marker's change key but not its history.
	is.NoErr(iter.Ack(ctx, prev))
	is.True(!h.driftHaltArmed.Load()) // the halt must wait for the marker's own ack

	is.NoErr(iter.Ack(ctx, marker))
	is.True(h.driftHaltArmed.Load())
	is.True(h.driftHaltError() != nil)
}

// TestCDCIterator_AckDriftHalt_ReformattedMarker: the marker's ack arms the
// halt when the engine hands the position back in other bytes (#338), which
// only a full parse of the history can match.
func TestCDCIterator_AckDriftHalt_ReformattedMarker(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	h, out := newHandlerWithOut(t, position.Position{Type: position.TypeCDC}, SchemaDriftPolicyHalt)
	iter := &CDCIterator{handler: h, sub: &internal.Subscription{}}

	cur := internal.ChangeKey{CommitLSN: 0x500, Seq: 1}
	h.changeKey = func() internal.ChangeKey { return cur }
	_, _ = relate(ctx, t, h, relMsg(shapeV1...), 100)
	_, err := h.Handle(ctx, usersRow(2), 200)
	is.NoErr(err)
	<-out

	cur = internal.ChangeKey{CommitLSN: 0x500, Seq: 2}
	_, _ = h.Handle(ctx, relMsg(shapeV2...), 0)
	is.NoErr(h.handleInsert(ctx, &pglogrepl.InsertMessage{RelationID: 1}, 200))
	marker := (<-out)[0].Position

	p, err := position.ParseSDKPosition(marker)
	is.NoErr(err)
	is.NoErr(iter.Ack(ctx, append(p.ToSDKPosition(), '\n')))
	is.True(h.driftHaltArmed.Load())
}
