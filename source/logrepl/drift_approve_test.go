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
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-postgres/source/position"
	"github.com/jackc/pglogrepl"
	"github.com/matryer/is"
)

// usersWithAge is usersShape plus a column, and usersNoEmail drops one: an
// additive and a narrowing change of public.users.
var (
	usersWithAge = append(append([]*pglogrepl.RelationMessageColumn{}, usersShape...), relCol("age", 23, -1))
	usersNoEmail = []*pglogrepl.RelationMessageColumn{relCol("id", 23, -1)}
)

// TestDriftHalt_UnapprovedHaltsWithoutMarker is the #524 regression test. A
// halting drift used to emit a marker record (no key, no payload) that every
// destination other than this connector's writes as data, and the restart
// that followed the halt approved the change, including Conduit's own
// automatic recovery restart a few seconds later. Now the change that
// decides the drift returns postgres.schema_drift.halt, nothing is emitted for
// it, the durable history keeps the old shape, and a restart halts again until
// logrepl.schemaDrift.approve names the new shape.
func TestDriftHalt_UnapprovedHaltsWithoutMarker(t *testing.T) {
	for _, tc := range []struct {
		name   string
		policy SchemaDriftPolicy
		newCol []*pglogrepl.RelationMessageColumn
		row    *pglogrepl.InsertMessage
	}{
		{"halt, additive", SchemaDriftPolicyHalt, usersWithAge,
			&pglogrepl.InsertMessage{RelationID: usersID, Tuple: tuple(txt("8"), txt("b@example.com"), txt("3"))}},
		{"evolve, narrowing", SchemaDriftPolicyEvolve, usersNoEmail,
			&pglogrepl.InsertMessage{RelationID: usersID, Tuple: tuple(txt("8"))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			ctx := context.Background()
			oldHash := position.ShortHashColumnSet(identities(usersShape))
			newHash := position.ShortHashColumnSet(identities(tc.newCol))
			approval := "public.users@" + newHash

			// Run 1: the old shape is accepted and a row delivered; then the DDL.
			h, out := newTwoTableHandler(t, position.Position{Type: position.TypeCDC}, tc.policy)
			_, err := h.Handle(ctx, usersRel(usersShape), 0)
			is.NoErr(err)
			_, err = h.Handle(ctx, userRow(), 100)
			is.NoErr(err)
			delivered := drainBatches(out)
			is.Equal(len(delivered), 1)
			checkpoint := parsed(t, delivered[0].Position) // the last position a destination acked

			_, err = h.Handle(ctx, usersRel(tc.newCol), 0)
			is.NoErr(err)
			_, err = h.Handle(ctx, tc.row, 200)
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), ErrorCodeSchemaDriftHalt))
			is.True(strings.Contains(err.Error(), approval))                      // what to set, verbatim
			is.True(strings.Contains(err.Error(), "logrepl.schemaDrift.approve")) // and where
			is.Equal(len(drainBatches(out)), 0)                                   // no marker, no row
			is.True(!h.driftMarkerPending())
			v, ok := h.basePosition.LastSchemaVersion("public.users")
			is.True(ok)
			is.Equal(v.ColumnSetHash, oldHash) // the new shape is not committed

			// Run 2: the restart (an operator's or Conduit's recovery) resumes
			// from the last acked position and halts again on the same change.
			h2, out2 := newTwoTableHandler(t, checkpoint, tc.policy)
			_, err = h2.Handle(ctx, usersRel(tc.newCol), 0)
			is.NoErr(err)
			_, err = h2.Handle(ctx, tc.row, 200)
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), approval))
			is.Equal(len(drainBatches(out2)), 0)

			// An approval for another shape of the table does not accept this one.
			h3, out3 := newTwoTableHandler(t, checkpoint, tc.policy)
			h3.driftApprovals = map[string]string{"public.users": oldHash}
			_, err = h3.Handle(ctx, usersRel(tc.newCol), 0)
			is.NoErr(err)
			_, err = h3.Handle(ctx, tc.row, 200)
			is.True(err != nil)
			is.Equal(len(drainBatches(out3)), 0)

			// Run 3: with the shape approved, the same change is delivered as a
			// row, through the new shape, and the history records it.
			approvals, err := ParseSchemaDriftApprovals([]string{approval})
			is.NoErr(err)
			h4, out4 := newTwoTableHandler(t, checkpoint, tc.policy)
			h4.driftApprovals = approvals
			_, err = h4.Handle(ctx, usersRel(tc.newCol), 0)
			is.NoErr(err)
			_, err = h4.Handle(ctx, tc.row, 200)
			is.NoErr(err)
			recs := drainBatches(out4)
			is.Equal(len(recs), 1)
			is.Equal(recs[0].Operation, opencdc.OperationCreate)
			is.Equal(recs[0].Metadata[MetadataSchemaDrift], "")
			is.True(recs[0].Key != nil)
			is.Equal(parsed(t, recs[0].Position).SchemaHistory["public.users"][0].ColumnSetHash, newHash)
		})
	}
}

func TestParseSchemaDriftApprovals(t *testing.T) {
	is := is.New(t)
	got, err := ParseSchemaDriftApprovals([]string{" public.users@0123456789abcdef ", "", "s.a@b@fedcba9876543210"})
	is.NoErr(err)
	is.Equal(got, map[string]string{"public.users": "0123456789abcdef", "s.a@b": "fedcba9876543210"})

	for _, bad := range [][]string{
		{"public.users"},
		{"@0123456789abcdef"},
		{"public.users@"},
		{"public.users@0123456789abcdef", "public.users@fedcba9876543210"},
	} {
		_, err := ParseSchemaDriftApprovals(bad)
		is.True(err != nil)
		is.True(strings.HasPrefix(err.Error(), ErrorCodeSchemaDriftApproveInvalid))
	}
}
